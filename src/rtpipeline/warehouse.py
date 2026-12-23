"""Serving layer: Delta -> relational database (PostgreSQL in Docker, SQLite for local runs / tests).

Unlike the batch projects (full-replace loads), a streaming pipeline syncs INCREMENTALLY, per micro-batch, with
idempotent upserts keyed on each table's business key (`INSERT ... ON CONFLICT`), so replaying a batch after a crash
converges to the same rows. The SQL schema is generated from the same TableSpec contracts as the lake.
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Index,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    create_engine,
    func,
    select,
    text,
)
from sqlalchemy.engine import Engine

from rtpipeline import tables as T
from rtpipeline.delta_store import DeltaStore

log = logging.getLogger(__name__)
metadata = MetaData()
INDEXES = {"validated.transactions": ["account_id", "event_time", "customer_id"], "dlq.failed_events": ["status", "error_class"],
           "ops.batch_metrics": ["processed_at"]}
SQL_NAMES = {"ref.accounts": "accounts", "validated.transactions": "transactions", "dlq.failed_events": "failed_events",
             "ops.batch_metrics": "batch_metrics", "stream.minute_volume": "minute_volume"}


def _sa_type(t: pa.DataType):
    if pa.types.is_string(t):
        return Text
    if pa.types.is_boolean(t):
        return Boolean
    if pa.types.is_date(t):
        return Date
    if pa.types.is_timestamp(t):
        return DateTime(timezone=True)
    if pa.types.is_decimal(t):
        return Numeric(18, 2, asdecimal=False)
    if pa.types.is_int64(t):
        return BigInteger
    if pa.types.is_floating(t):
        return Float
    raise TypeError(f"unsupported arrow type {t}")


def _build() -> dict[str, Table]:
    out = {}
    for spec in T.SERVED:
        # keys are String(64) not Text: PostgreSQL/SQLite both index them, and MySQL-style engines need a length
        cols = [Column(f.name, String(128) if f.name in spec.key and pa.types.is_string(f.type) else _sa_type(f.type),
                       primary_key=f.name in spec.key, nullable=f.name not in spec.key,
                       autoincrement=False if f.name in spec.key else None) for f in spec.schema]
        t = Table(SQL_NAMES[spec.full_name], metadata, *cols)
        for c in INDEXES.get(spec.full_name, []):
            Index(f"ix_{t.name}_{c}", t.c[c])
        out[spec.full_name] = t
    return out


TABLES = _build()


def make_engine(url: str) -> Engine:
    kwargs: dict = {"future": True}
    if url.startswith("sqlite"):
        kwargs["connect_args"] = {"check_same_thread": False, "timeout": 30}
        path = url.split("sqlite:///", 1)[-1]
        if path and path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
    else:
        kwargs["pool_pre_ping"] = True
    return create_engine(url, **kwargs)


def _py(v):
    if v is None or v is pd.NaT or v is pd.NA:
        return None
    if isinstance(v, float) and v != v:
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, str):
        # PostgreSQL text cannot hold NUL (0x00); poison payloads can. The warehouse copy shows it escaped, the lake
        # (and raw zone) keeps the exact bytes, which is what replay uses.
        return v.replace("\x00", "\\x00") if "\x00" in v else v
    if isinstance(v, (Decimal, date, datetime, int, float, bool)):
        return v
    return v.item() if hasattr(v, "item") else v


class Warehouse:
    def __init__(self, engine: Engine):
        self.engine = engine
        metadata.create_all(engine)

    @classmethod
    def from_url(cls, url: str) -> Warehouse:
        return cls(make_engine(url))

    def upsert(self, spec: T.TableSpec, df: pd.DataFrame, chunk: int = 2000) -> int:
        """INSERT .. ON CONFLICT (key) DO UPDATE - works on PostgreSQL and SQLite (same SQL dialect feature)."""
        if df.empty:
            return 0
        t = TABLES[spec.full_name]
        cols = [c.name for c in t.columns]
        if self.engine.dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import insert
        else:
            from sqlalchemy.dialects.sqlite import insert
        df = df.drop_duplicates(list(spec.key), keep="last")
        with self.engine.begin() as conn:
            for i in range(0, len(df), chunk):
                rows = [{c: _py(v) for c, v in zip(cols, r, strict=True)} for r in df.iloc[i:i + chunk][cols].itertuples(index=False)]
                stmt = insert(t)
                upd = {c: stmt.excluded[c] for c in cols if c not in spec.key}
                conn.execute(stmt.on_conflict_do_update(index_elements=list(spec.key), set_=upd) if upd
                             else stmt.on_conflict_do_nothing(index_elements=list(spec.key)), rows)
        return len(df)

    def sync_all(self, store: DeltaStore) -> dict[str, int]:
        """Backfill: upsert every served table from the lake (used after a warehouse outage, and by tests)."""
        return {s.full_name: self.upsert(s, store.read(s)) for s in T.SERVED}

    def counts(self) -> dict[str, int]:
        with self.engine.connect() as conn:
            return {n: conn.execute(select(func.count()).select_from(t)).scalar_one() for n, t in TABLES.items()}

    def run_sql_file(self, path: Path) -> list[tuple[str, pd.DataFrame]]:
        """Run a file of `-- name: <label>` separated SELECTs."""
        blocks, label, buf = [], None, []
        for line in Path(path).read_text().splitlines():
            if line.startswith("-- name:"):
                if label and "".join(buf).strip():
                    blocks.append((label, "\n".join(buf)))
                label, buf = line.split(":", 1)[1].strip(), []
            elif label:
                buf.append(line)
        if label and "".join(buf).strip():
            blocks.append((label, "\n".join(buf)))
        out = []
        with self.engine.connect() as conn:
            for name, q in blocks:
                out.append((name, pd.read_sql_query(text(q.strip().rstrip(";")), conn)))
        return out
