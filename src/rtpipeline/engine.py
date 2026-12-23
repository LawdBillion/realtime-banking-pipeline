"""Micro-batch engine: everything that happens to one batch of raw events.

Spark Structured Streaming (spark_stream.py) hands each micro-batch to `Engine.process_batch` from `foreachBatch`; the
direct `replay` command and the failed-event retry call the same method, so there is ONE code path for validation,
deduplication and persistence.

Order of effects (each idempotent per batch_key, so a batch Spark re-delivers after a crash converges to the same state):
  raw (replace by batch) -> validate against reference data -> dedupe -> late-flag -> validated + failed-event store
  (replace by batch) -> warehouse sync (best effort, flagged in metrics) -> metrics -> state

Delivery semantics: Kafka + Spark checkpoints give AT-LEAST-ONCE delivery to this function; idempotent writes plus
`transaction_id` de-duplication turn that into effectively-once results. Nothing is ever dropped silently:
in = valid + failed + duplicate (asserted on every batch), duplicates stay in the raw zone, failures keep their payload.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd

from rtpipeline import tables as T
from rtpipeline.config import Settings
from rtpipeline.delta_store import DeltaStore
from rtpipeline.validation import validate_record

log = logging.getLogger(__name__)
OPEN_STATUSES = ("PENDING", "PARKED")


@dataclass
class BatchStats:
    batch_key: str
    source: str = "files"
    is_retry: bool = False
    rows_in: int = 0
    rows_valid: int = 0
    rows_failed: int = 0
    rows_retryable: int = 0
    rows_duplicate: int = 0
    rows_late: int = 0
    seconds: float = 0.0
    warehouse_ok: bool = True

    def check(self) -> None:
        assert self.rows_in == self.rows_valid + self.rows_failed + self.rows_duplicate, f"row accounting broke: {self}"


class JsonState:
    """Single-writer JSON state file (event-time high-water mark). A database table would replace it for concurrent runners."""

    def __init__(self, path: Path):
        self.path = Path(path)

    def load(self) -> dict:
        if not self.path.exists():
            return {}
        try:
            return json.loads(self.path.read_text())
        except ValueError as e:      # refuse to continue: silently resetting the watermark would mislabel lateness
            raise RuntimeError(f"corrupt state file {self.path}") from e

    def save(self, d: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(d))
        tmp.replace(self.path)


def dlq_id(batch_key: str, pos: int, payload: str) -> str:
    return hashlib.sha1(f"{batch_key}|{pos}|{payload}".encode(errors="replace")).hexdigest()[:20]


def _sql_str(v: str) -> str:
    return "'" + v.replace("'", "''") + "'"


class Engine:
    def __init__(self, settings: Settings, store: DeltaStore | None = None, warehouse=None, dlq_sink=None, now_fn=None):
        self.cfg = settings
        self.store = store or DeltaStore(settings.lake)
        self.warehouse = warehouse
        self.dlq_sink = dlq_sink
        self.state = JsonState(settings.state / "stream_state.json")
        self._now = now_fn or (lambda: datetime.now(UTC))

    def accounts(self) -> dict[str, str]:
        df = self.store.read(T.ACCOUNTS, ["account_id", "customer_id"])
        return dict(zip(df["account_id"], df["customer_id"], strict=True))

    # ------------------------------------------------------------------ one batch
    def process_batch(self, raw: pd.DataFrame, batch_key: str, source: str = "files",
                      retry_of: pd.DataFrame | None = None) -> BatchStats:
        """`raw` has a `payload` column. `retry_of` (failed-event rows, same order as `raw`) switches to retry mode."""
        t0 = time.perf_counter()
        is_retry = retry_of is not None
        stats = BatchStats(batch_key, source="dlq-retry" if is_retry else source, is_retry=is_retry, rows_in=len(raw))
        if raw.empty:
            return stats
        now = pd.Timestamp(self._now())
        payloads = raw["payload"].astype(str).tolist()
        batch_filter = f"batch_key = {_sql_str(batch_key)}"

        if not is_retry:   # raw zone: exactly what arrived (a retry re-reads payloads that are already in the raw zone)
            self.store.replace_where(T.RAW, pd.DataFrame({"batch_key": batch_key, "pos": range(len(payloads)), "ingest_ts": now,
                                                          "source": source, "payload": payloads}), batch_filter)

        accounts = self.accounts()   # read once per batch, not once per event
        results = [validate_record(p, now.to_pydatetime(), accounts) for p in payloads]
        outcomes = self._classify(results, batch_key)
        self._count_outcomes(stats, results, outcomes)

        hwm_before = self._lateness_reference(batch_key, is_retry)
        valid = self._build_validated(results, outcomes, hwm_before, now, batch_key)
        stats.rows_late = int(valid["is_late"].sum()) if not valid.empty else 0
        self.store.replace_where(T.VALIDATED, valid, batch_filter)

        failed = self._store_failed(results, outcomes, payloads, batch_key, now, retry_of, batch_filter)
        if self.dlq_sink is not None and not is_retry and not failed.empty:
            self._publish_to_dlq(failed)

        # warehouse sync: best effort. The lake is the source of truth; `rtp sync` backfills after an outage.
        stats.warehouse_ok = self._sync(valid, failed)
        stats.seconds = round(time.perf_counter() - t0, 4)
        self._record_metrics(stats, results, valid, now)

        if not is_retry and not valid.empty:
            self._advance_watermark(valid["event_time"].max(), hwm_before, batch_key)
        return stats

    # ------------------------------------------------------------------ steps of process_batch
    def _classify(self, results, batch_key: str) -> list[str]:
        """'valid' | 'duplicate' | 'failed' per record. A transaction_id is a duplicate if this batch already
        contained it earlier (first delivery wins) or a DIFFERENT batch validated it."""
        ids = {r.transaction_id for r in results if r.ok}  # only look up the IDs in this batch
        seen = set(self.store.read(T.VALIDATED, ["transaction_id"], [("batch_key", "ne", batch_key), ("transaction_id", "isin", ids)])["transaction_id"])
        outcomes = []
        for r in results:
            if not r.ok:
                outcomes.append("failed")
            elif r.transaction_id in seen:
                outcomes.append("duplicate")
            else:
                seen.add(r.transaction_id)
                outcomes.append("valid")
        return outcomes

    @staticmethod
    def _count_outcomes(stats: BatchStats, results, outcomes: list[str]) -> None:
        stats.rows_valid = outcomes.count("valid")
        stats.rows_duplicate = outcomes.count("duplicate")
        stats.rows_failed = outcomes.count("failed")
        stats.rows_retryable = sum(1 for r, o in zip(results, outcomes, strict=True) if o == "failed" and r.error_class == "RETRYABLE")
        stats.check()

    def _lateness_reference(self, batch_key: str, is_retry: bool) -> pd.Timestamp | None:
        """Event-time high-water mark that 'late' is measured against: the mark from BEFORE this batch.
        When Spark re-delivers the batch we saved last, the saved mark already includes this batch's own events, so the
        mark from before it (`hwm_before_last`) is used instead; otherwise a re-delivery would flag itself as on time."""
        state = self.state.load()
        if not state.get("hwm"):
            return None
        redelivered = not is_retry and state.get("last_batch_key") == batch_key and state.get("hwm_before_last")
        return pd.Timestamp(state["hwm_before_last"] if redelivered else state["hwm"])

    def _build_validated(self, results, outcomes: list[str], hwm_before, now, batch_key: str) -> pd.DataFrame:
        valid = pd.DataFrame([r.clean for r, o in zip(results, outcomes, strict=True) if o == "valid"])
        if valid.empty:
            return valid
        valid["event_time"] = pd.to_datetime(valid["event_time"], utc=True)
        valid["produced_at"] = pd.to_datetime(valid["produced_at"], utc=True)
        if hwm_before is None:
            valid["is_late"], valid["late_by_minutes"] = False, 0
        else:
            late_by = (hwm_before - valid["event_time"]).dt.total_seconds() / 60
            valid["is_late"] = late_by > self.cfg.allowed_lateness_min
            valid["late_by_minutes"] = late_by.where(valid["is_late"], 0).round().astype("int64")
        valid["event_date"] = valid["event_time"].dt.date
        valid["ingest_ts"], valid["batch_key"] = now, batch_key
        return valid

    def _store_failed(self, results, outcomes, payloads, batch_key, now, retry_of, batch_filter) -> pd.DataFrame:
        """Write failed events. A normal batch REPLACES its own rows (idempotent re-delivery); a retry UPSERTS the updated
        rows of the failed events it re-processed. Returns exactly the rows written, which in retry mode includes the
        now-RESOLVED ones: the warehouse sync needs them to see the status change."""
        if retry_of is None:
            failed = self._new_failed_rows(results, outcomes, payloads, batch_key, now)
            self.store.replace_where(T.FAILED, failed, batch_filter)
            return failed
        failed = self._retry_failed_rows(results, outcomes, retry_of, now)
        resolved = self._retry_resolved_rows(results, outcomes, retry_of, now)
        written = pd.concat([failed, resolved], ignore_index=True)
        self.store.upsert(T.FAILED, written)
        return written

    def _publish_to_dlq(self, failed: pd.DataFrame) -> None:
        for r in failed.itertuples():
            self.dlq_sink.send(r.dlq_id, json.dumps({"dlq_id": r.dlq_id, "error_class": r.error_class,
                                                             "reasons": r.reasons, "payload": r.payload}))
        self.dlq_sink.end_batch(0)

    def _record_metrics(self, stats: BatchStats, results, valid: pd.DataFrame, now) -> None:
        latencies = np.array([max((now - pd.Timestamp(r.produced_at)).total_seconds(), 0.0) for r in results if r.produced_at], dtype=float)

        def percentile(q: float) -> float | None:
            return round(float(np.percentile(latencies, q)), 3) if latencies.size else None

        metrics = pd.DataFrame([{
            "batch_key": stats.batch_key, "source": stats.source, "processed_at": now, "rows_in": stats.rows_in,
            "rows_valid": stats.rows_valid, "rows_failed": stats.rows_failed, "rows_retryable": stats.rows_retryable,
            "rows_duplicate": stats.rows_duplicate, "rows_late": stats.rows_late,
            "error_rate": round(stats.rows_failed / stats.rows_in, 6), "seconds": stats.seconds,
            "throughput_eps": round(stats.rows_in / max(stats.seconds, 1e-6), 1),
            "latency_p50_s": percentile(50), "latency_p95_s": percentile(95),
            "latency_max_s": round(float(latencies.max()), 3) if latencies.size else None,
            "max_event_time": valid["event_time"].max() if not valid.empty else None,
            "warehouse_ok": stats.warehouse_ok, "is_retry": stats.is_retry}])
        self.store.upsert(T.BATCH_METRICS, metrics)
        if self.warehouse is not None and stats.warehouse_ok:
            try:
                self.warehouse.upsert(T.BATCH_METRICS, metrics)
            except Exception:   # noqa: BLE001 - metrics are secondary; the lake copy above is already written
                log.exception("warehouse metrics sync failed")

    def _advance_watermark(self, batch_max_event_time, hwm_before, batch_key: str) -> None:
        new_hwm = batch_max_event_time if hwm_before is None else max(batch_max_event_time, hwm_before)
        self.state.save({"hwm": new_hwm.isoformat(), "hwm_before_last": hwm_before.isoformat() if hwm_before is not None else None,
                         "last_batch_key": batch_key})

    # ------------------------------------------------------------------ helpers
    def _sync(self, valid: pd.DataFrame, failed: pd.DataFrame) -> bool:
        if self.warehouse is None:
            return True
        try:
            self.warehouse.upsert(T.VALIDATED, valid)
            self.warehouse.upsert(T.FAILED, failed)
            return True
        except Exception:   # noqa: BLE001 - never fail the stream because the serving DB is down
            log.exception("warehouse sync failed (lake is intact; run `rtp sync` to backfill)")
            return False

    @staticmethod
    def _new_failed_rows(results, outcomes, payloads, batch_key, now) -> pd.DataFrame:
        rows = []
        for i, r in enumerate(results):
            if outcomes[i] != "failed":
                continue
            rows.append({"dlq_id": dlq_id(batch_key, i, payloads[i]), "batch_key": batch_key, "failed_at": now,
                         "transaction_id": r.transaction_id, "error_class": r.error_class, "reasons": ",".join(r.reasons),
                         "payload": payloads[i], "status": "PENDING" if r.error_class == "RETRYABLE" else "PARKED",
                         "attempts": 0, "last_attempt_at": None, "resolved_at": None,
                         "resolution_note": None if r.error_class == "RETRYABLE" else "permanent failure: needs a producer fix or discard"})
        return pd.DataFrame(rows, columns=T.FAILED.columns)

    def _retry_failed_rows(self, results, outcomes, retry_of: pd.DataFrame, now) -> pd.DataFrame:
        rows = []
        for i, r in enumerate(results):
            if outcomes[i] != "failed":
                continue
            old = retry_of.iloc[i].to_dict()
            attempts = int(old["attempts"]) + 1
            exhausted = attempts >= self.cfg.max_retry_attempts
            retryable = r.error_class == "RETRYABLE" and not exhausted
            old.update({"attempts": attempts, "last_attempt_at": now, "reasons": ",".join(r.reasons), "error_class": r.error_class,
                        "transaction_id": r.transaction_id or old.get("transaction_id"),
                        "status": "PENDING" if retryable else "PARKED",
                        "resolution_note": None if retryable else ("retries exhausted" if exhausted and r.error_class == "RETRYABLE"
                                                                   else "permanent failure on retry")})
            rows.append(old)
        return pd.DataFrame(rows, columns=T.FAILED.columns)

    @staticmethod
    def _retry_resolved_rows(results, outcomes, retry_of: pd.DataFrame, now) -> pd.DataFrame:
        rows = []
        for i, outcome in enumerate(outcomes):
            if outcome == "failed":
                continue
            old = retry_of.iloc[i].to_dict()
            old.update({"attempts": int(old["attempts"]) + 1, "last_attempt_at": now, "status": "RESOLVED", "resolved_at": now,
                        "resolution_note": "retried_ok" if outcome == "valid" else "duplicate_of_existing",
                        "transaction_id": results[i].transaction_id or old.get("transaction_id")})
            rows.append(old)
        return pd.DataFrame(rows, columns=T.FAILED.columns)
