"""Environment-driven settings plus health-check thresholds (illustrative values, tune per environment)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class Thresholds:
    error_warn: float = 0.05          # failed / rows_in over the recent window
    error_crit: float = 0.20
    stale_warn_s: float = 120.0       # seconds since the last processed batch (only meaningful while a stream should be running)
    stale_crit_s: float = 600.0
    dlq_warn: int = 100               # PENDING failed events
    dlq_crit: int = 1000
    latency_warn_s: float = 30.0      # p95 produced_at -> processed_at, latest batch
    latency_crit_s: float = 120.0
    window_batches: int = 10          # "recent" = the last N batches


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(default_factory=lambda: Path(os.environ.get("RT_DATA_DIR", "data")))
    kafka_bootstrap: str = field(default_factory=lambda: os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    kafka_topic: str = field(default_factory=lambda: os.environ.get("KAFKA_TOPIC", "banking.transactions.v1"))
    kafka_dlq_topic: str = field(default_factory=lambda: os.environ.get("KAFKA_DLQ_TOPIC", "banking.transactions.dlq"))
    warehouse_url_override: str | None = field(default_factory=lambda: os.environ.get("WAREHOUSE_URL"))
    allowed_lateness_min: int = field(default_factory=lambda: int(os.environ.get("ALLOWED_LATENESS_MIN", "15")))
    max_retry_attempts: int = field(default_factory=lambda: int(os.environ.get("MAX_RETRY_ATTEMPTS", "3")))
    thresholds: Thresholds = field(default_factory=Thresholds)

    @property
    def warehouse_url(self) -> str:
        return self.warehouse_url_override or f"sqlite:///{self.data_dir / 'warehouse.db'}"

    @property
    def lake(self) -> Path: return self.data_dir / "lake"
    @property
    def landing(self) -> Path: return self.data_dir / "landing"
    @property
    def state(self) -> Path: return self.data_dir / "state"
    @property
    def checkpoints(self) -> Path: return self.data_dir / "checkpoints"
    @property
    def ref_dir(self) -> Path: return self.data_dir / "ref"
    @property
    def sim_dir(self) -> Path: return self.data_dir / "sim"
    @property
    def exports(self) -> Path: return self.data_dir / "exports"
