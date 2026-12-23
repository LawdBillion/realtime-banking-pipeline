"""Table contracts. Delta schemas and the PostgreSQL schema are both generated from these."""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

TS = pa.timestamp("us", tz="UTC")
MONEY = pa.decimal128(18, 2)
S, I64, F64, B = pa.string(), pa.int64(), pa.float64(), pa.bool_()


@dataclass(frozen=True)
class TableSpec:
    layer: str
    name: str
    schema: pa.Schema
    key: tuple[str, ...] = ()

    @property
    def full_name(self) -> str:
        return f"{self.layer}.{self.name}"

    @property
    def columns(self) -> list[str]:
        return self.schema.names


def _s(*fields: tuple[str, pa.DataType]) -> pa.Schema:
    return pa.schema([pa.field(n, t) for n, t in fields])


# reference data (stream-static join): the account master
ACCOUNTS = TableSpec("ref", "accounts", _s(("account_id", S), ("customer_id", S), ("opened_at", TS)), key=("account_id",))

# raw zone: exactly what arrived (+ where it came from), nothing interpreted
RAW = TableSpec("raw", "events", _s(("batch_key", S), ("pos", I64), ("ingest_ts", TS), ("source", S), ("payload", S)))

VALIDATED = TableSpec("validated", "transactions", _s(
    ("transaction_id", S), ("account_id", S), ("customer_id", S), ("amount", MONEY), ("currency", S),
    ("transaction_type", S), ("channel", S), ("merchant", S), ("event_time", TS), ("event_date", pa.date32()),
    ("produced_at", TS), ("ingest_ts", TS), ("schema_version", I64), ("is_late", B), ("late_by_minutes", I64),
    ("batch_key", S)), key=("transaction_id",))

# failed-event store (dead-letter queue as a table): every failed event, why, and what happened to it
FAILED = TableSpec("dlq", "failed_events", _s(
    ("dlq_id", S), ("batch_key", S), ("failed_at", TS), ("transaction_id", S), ("error_class", S), ("reasons", S),
    ("payload", S), ("status", S), ("attempts", I64), ("last_attempt_at", TS), ("resolved_at", TS),
    ("resolution_note", S)), key=("dlq_id",))

BATCH_METRICS = TableSpec("ops", "batch_metrics", _s(
    ("batch_key", S), ("source", S), ("processed_at", TS), ("rows_in", I64), ("rows_valid", I64),
    ("rows_failed", I64), ("rows_retryable", I64), ("rows_duplicate", I64), ("rows_late", I64),
    ("error_rate", F64), ("seconds", F64), ("throughput_eps", F64), ("latency_p50_s", F64), ("latency_p95_s", F64),
    ("latency_max_s", F64), ("max_event_time", TS), ("warehouse_ok", B), ("is_retry", B)), key=("batch_key",))

# Spark Structured Streaming Query B: stateful windowed aggregation (an OPERATIONAL view, see spark_stream.py)
MINUTE_VOLUME = TableSpec("stream", "minute_volume", _s(
    ("window_start", TS), ("window_end", TS), ("txn_count", I64), ("total_amount", F64)), key=("window_start",))

ALL_TABLES: dict[str, TableSpec] = {t.full_name: t for t in
                                    [ACCOUNTS, RAW, VALIDATED, FAILED, BATCH_METRICS, MINUTE_VOLUME]}
SERVED = [ACCOUNTS, VALIDATED, FAILED, BATCH_METRICS, MINUTE_VOLUME]   # synced to the warehouse (raw stays in the lake)
