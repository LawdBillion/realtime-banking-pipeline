"""Delta Lake access (delta-rs) for every layer.

Scans are single-threaded by default (set RT_ARROW_THREADS=1 to change) and filters are applied in pandas, because
pushed-down predicates can fail on files rewritten by MERGE (string vs string_view).
Money columns are DECIMAL(18,2) in Delta and plain floats (rounded to 2dp) in pandas.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from rtpipeline.tables import TableSpec

log = logging.getLogger(__name__)
ARROW_THREADS = os.environ.get("RT_ARROW_THREADS", "0") == "1"


def _to_decimal(x) -> Decimal | None:
    if x is None or (isinstance(x, float) and x != x) or x is pd.NA:
        return None
    return Decimal(f"{round(float(x), 2):.2f}")


def to_arrow(df: pd.DataFrame, spec: TableSpec) -> pa.Table:
    """Cast a pandas frame to the table's exact Arrow schema (missing nullable columns become null)."""
    arrays = []
    for f in spec.schema:
        if f.name not in df.columns:
            arrays.append(pa.nulls(len(df), type=f.type))
            continue
        s = df[f.name]
        if pa.types.is_decimal(f.type):
            arrays.append(pa.array([_to_decimal(x) for x in s], type=f.type))
        elif pa.types.is_timestamp(f.type):
            ts = pd.to_datetime(s, utc=True)
            arrays.append(pa.array(ts, from_pandas=True).cast(f.type, safe=False))
        elif pa.types.is_date(f.type):
            arrays.append(pa.array([None if (v is None or v is pd.NaT) else
                                    (v.date() if isinstance(v, (pd.Timestamp, datetime)) else v) for v in s], type=f.type))
        elif pa.types.is_string(f.type):
            arrays.append(pa.array([None if (v is None or v is pd.NA or (isinstance(v, float) and v != v)) else str(v)
                                    for v in s], type=f.type))
        else:
            arrays.append(pa.array(s, type=f.type, from_pandas=True))
    return pa.Table.from_arrays(arrays, schema=spec.schema)


def _from_arrow(table: pa.Table) -> pd.DataFrame:
    decimals = [f.name for f in table.schema if pa.types.is_decimal(f.type)]
    df = table.to_pandas(use_threads=ARROW_THREADS)
    for c in decimals:
        df[c] = df[c].astype("float64")
    return df


class DeltaStore:
    def __init__(self, root: Path):
        self.root = Path(root)

    def uri(self, spec: TableSpec) -> str:
        return str(self.root / spec.layer / spec.name)

    def exists(self, spec: TableSpec) -> bool:
        return DeltaTable.is_deltatable(self.uri(spec))

    def version(self, spec: TableSpec) -> int | None:
        return DeltaTable(self.uri(spec)).version() if self.exists(spec) else None

    # ------------------------------------------------------------------ reads
    def read(self, spec: TableSpec, columns: list[str] | None = None,
             where: list[tuple[str, str, object]] | None = None) -> pd.DataFrame:
        """`where` = [(col, "isin"|"eq"|"ne"|"ge"|"lt", value), ...] (AND), applied in pandas batch by batch."""
        names = columns or spec.columns
        if not self.exists(spec):
            return pd.DataFrame({n: pd.Series(dtype="object") for n in names})
        where = where or []
        read_cols = list(dict.fromkeys([*names, *[w[0] for w in where]]))
        def keep(df: pd.DataFrame) -> pd.DataFrame:
            for col, op, value in where:
                if op == "isin":
                    df = df[df[col].isin(value)]
                elif op == "eq":
                    df = df[df[col] == value]
                elif op == "ne":
                    df = df[df[col] != value]
                elif op == "ge":
                    df = df[df[col] >= value]
                elif op == "lt":
                    df = df[df[col] < value]
                else:
                    raise ValueError(f"unsupported filter op {op!r}")
            return df[names]

        dataset = DeltaTable(self.uri(spec)).to_pyarrow_dataset()
        # filter one record batch at a time, so memory grows with the matching rows rather than the table
        batches = dataset.to_batches(columns=read_cols, use_threads=ARROW_THREADS)
        parts = [keep(_from_arrow(pa.Table.from_batches([b]))) for b in batches if b.num_rows]
        parts = [p for p in parts if not p.empty]
        if not parts:
            parts = [keep(_from_arrow(dataset.schema.empty_table().select(read_cols)))]
        return pd.concat(parts, ignore_index=True)

    def count(self, spec: TableSpec) -> int:
        return len(self.read(spec, columns=[spec.columns[0]])) if self.exists(spec) else 0

    # ------------------------------------------------------------------ writes
    def append(self, spec: TableSpec, df: pd.DataFrame) -> int:
        if df.empty:
            return 0
        write_deltalake(self.uri(spec), to_arrow(df, spec), mode="append")
        return len(df)

    def overwrite(self, spec: TableSpec, df: pd.DataFrame) -> int:
        write_deltalake(self.uri(spec), to_arrow(df, spec), mode="overwrite", schema_mode="overwrite")
        return len(df)

    def replace_where(self, spec: TableSpec, df: pd.DataFrame, predicate: str) -> int:
        """Atomically replace the rows matching `predicate` with `df` (Delta replaceWhere): re-processing a batch or
        recomputing a customer replaces rows instead of duplicating them. The predicate is built from code constants
        and from ids that already passed format validation - never from raw external input."""
        if not self.exists(spec):
            return self.append(spec, df)
        if df.empty:
            DeltaTable(self.uri(spec)).delete(predicate)
            return 0
        write_deltalake(self.uri(spec), to_arrow(df, spec), mode="overwrite", predicate=predicate)
        return len(df)

    def upsert(self, spec: TableSpec, df: pd.DataFrame) -> int:
        """MERGE on the spec key (update all / insert all)."""
        if df.empty:
            return 0
        if df.duplicated(list(spec.key)).any():
            raise ValueError(f"{spec.full_name}: duplicate keys in upsert batch")
        if not self.exists(spec):
            return self.append(spec, df)
        pred = " AND ".join(f"t.{k} = s.{k}" for k in spec.key)
        (DeltaTable(self.uri(spec)).merge(source=to_arrow(df, spec), predicate=pred, source_alias="s", target_alias="t")
         .when_matched_update_all().when_not_matched_insert_all().execute())
        return len(df)

    # ------------------------------------------------------------------ ops
    def optimize(self, spec: TableSpec) -> None:
        if self.exists(spec):
            DeltaTable(self.uri(spec)).optimize.compact()

    def history(self, spec: TableSpec, limit: int = 10) -> list[dict]:
        return DeltaTable(self.uri(spec)).history(limit) if self.exists(spec) else []


def sql_in(values) -> str:
    """Render a SQL IN list. Callers only pass ids that matched the id regexes in validation; quotes are still
    escaped as defence in depth."""
    return "(" + ", ".join("'" + str(v).replace("'", "''") + "'" for v in values) + ")"


__all__ = ["DeltaStore", "sql_in", "to_arrow", "date"]
