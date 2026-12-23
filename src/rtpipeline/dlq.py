"""Failed-event management on top of the `dlq.failed_events` table.

Life cycle of a failed event
  new failure --RETRYABLE--> PENDING --retry succeeds--> RESOLVED (note: retried_ok | duplicate_of_existing)
                                      \\-retry fails again--> PENDING (attempts+1) ... --attempts exhausted--> PARKED
  new failure --PERMANENT--> PARKED  --operator--> DISCARDED (with a note)     or     --replay after a fix--> RESOLVED
Nothing is deleted: every failed event keeps its raw payload, reasons, attempts and its resolution for audit.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from rtpipeline import tables as T
from rtpipeline.engine import OPEN_STATUSES, BatchStats, Engine


def load(engine: Engine, statuses: tuple[str, ...] | None = None) -> pd.DataFrame:
    df = engine.store.read(T.FAILED)
    return df if statuses is None else df[df["status"].isin(statuses)].reset_index(drop=True)


def summary(engine: Engine) -> pd.DataFrame:
    """Open + closed failed events by status, class and reason."""
    df = load(engine)
    if df.empty:
        return pd.DataFrame(columns=["status", "error_class", "reasons", "events"])
    return (df.groupby(["status", "error_class", "reasons"]).size().rename("events").reset_index()
            .sort_values(["status", "events"], ascending=[True, False]).reset_index(drop=True))


def retry(engine: Engine, include_permanent: bool = False, reasons: str | None = None, limit: int | None = None) -> BatchStats | None:
    """Re-validate failed events against the CURRENT reference data and rules, through the normal engine path.

    Default: PENDING (retryable) events only. `include_permanent=True` also replays PARKED events - the 'we fixed the
    validation rule / producer, replay what we parked' path. `reasons` filters by a reason code substring.
    """
    df = load(engine, ("PENDING", "PARKED") if include_permanent else ("PENDING",))
    if reasons:
        df = df[df["reasons"].str.contains(reasons, regex=False)]
    if limit:
        df = df.head(limit)
    if df.empty:
        return None
    key = f"retry:{datetime.now(UTC):%Y%m%dT%H%M%S%f}"
    return engine.process_batch(df[["payload"]].reset_index(drop=True), key, retry_of=df.reset_index(drop=True))


def discard(engine: Engine, dlq_ids: list[str] | None = None, reasons: str | None = None, note: str = "discarded by operator") -> int:
    """Close open events without reprocessing (e.g. confirmed-garbage test traffic). Requires ids or a reason filter."""
    if not dlq_ids and not reasons:
        raise ValueError("discard needs explicit dlq ids or a reasons filter - refusing to discard everything")
    df = load(engine, OPEN_STATUSES)
    if dlq_ids:
        df = df[df["dlq_id"].isin(dlq_ids)]
    if reasons:
        df = df[df["reasons"].str.contains(reasons, regex=False)]
    if df.empty:
        return 0
    now = pd.Timestamp(datetime.now(UTC))
    df = df.assign(status="DISCARDED", resolved_at=now, resolution_note=note)
    engine.store.upsert(T.FAILED, df)
    if engine.warehouse is not None:
        engine.warehouse.upsert(T.FAILED, df)
    return len(df)


def export(engine: Engine, path: Path, statuses: tuple[str, ...] = OPEN_STATUSES) -> int:
    """Write open failed events as JSONL (e.g. for a producer team to inspect or for replay into a topic)."""
    df = load(engine, statuses)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        for r in df.itertuples():
            f.write(json.dumps({"dlq_id": r.dlq_id, "reasons": r.reasons, "error_class": r.error_class, "status": r.status,
                                "attempts": int(r.attempts), "payload": r.payload}) + "\n")
    return len(df)
