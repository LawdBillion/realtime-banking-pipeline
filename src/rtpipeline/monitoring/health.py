"""Pipeline health checks: turn the metrics tables into OK / WARN / CRITICAL with a reason, so a person or a scheduler
(`rtp health` exits 0 / 1 / 2) can act. Thresholds live in config.Thresholds and are illustrative, not tuned to any real SLA.

Checks
  row_accounting   every batch must satisfy in = valid + failed + duplicate          (any violation: CRITICAL)
  error_rate       failed / rows_in over the last N ordinary batches (retries excluded)
  dlq_backlog      open failed events (PENDING + PARKED)
  latency_p95      produced_at -> processed_at, latest ordinary batch (a backlog drain legitimately shows high latency)
  freshness        seconds since the last processed batch - only judged with expect_running=True (a stopped demo is not "down")
  warehouse_sync   recent batches whose serving-database sync failed             (WARN; the lake is intact, `rtp sync` backfills)
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime

import pandas as pd

from rtpipeline import tables as T
from rtpipeline.config import Settings
from rtpipeline.delta_store import DeltaStore

ORDER = {"OK": 0, "WARN": 1, "CRITICAL": 2}


@dataclass
class Check:
    name: str
    status: str
    value: str
    detail: str


def _level(v: float, warn: float, crit: float) -> str:
    return "CRITICAL" if v >= crit else "WARN" if v >= warn else "OK"


def run_checks(store: DeltaStore, settings: Settings, now: datetime | None = None, expect_running: bool = False) -> list[Check]:
    th, now = settings.thresholds, pd.Timestamp(now or datetime.now(UTC))
    m = store.read(T.BATCH_METRICS).sort_values("processed_at")
    failed = store.read(T.FAILED, ["status"])
    if m.empty:
        return [Check("pipeline", "WARN", "no batches", "nothing has been processed yet")]
    ordinary = m[~m["is_retry"].astype(bool)]
    recent = ordinary.tail(th.window_batches)
    out: list[Check] = []

    bad = m[m["rows_in"] != m["rows_valid"] + m["rows_failed"] + m["rows_duplicate"]]
    out.append(Check("row_accounting", "CRITICAL" if len(bad) else "OK", f"{len(bad)} violating batches",
                     "in = valid + failed + duplicate must hold for every batch"))

    if len(recent) and recent["rows_in"].sum():
        er = recent["rows_failed"].sum() / recent["rows_in"].sum()
        out.append(Check("error_rate", _level(er, th.error_warn, th.error_crit), f"{er:.2%}",
                         f"last {len(recent)} batches; warn >= {th.error_warn:.0%}, critical >= {th.error_crit:.0%}"))
    open_n = int(failed["status"].isin(["PENDING", "PARKED"]).sum())
    out.append(Check("dlq_backlog", _level(open_n, th.dlq_warn, th.dlq_crit), f"{open_n} open",
                     f"warn >= {th.dlq_warn}, critical >= {th.dlq_crit} (PENDING + PARKED)"))

    lat = ordinary["latency_p95_s"].dropna()
    if len(lat):
        v = float(lat.iloc[-1])
        out.append(Check("latency_p95", _level(v, th.latency_warn_s, th.latency_crit_s), f"{v:.1f}s",
                         "latest batch, produced_at -> processed_at"))

    age = (now - m["processed_at"].max()).total_seconds()
    if expect_running:
        out.append(Check("freshness", _level(age, th.stale_warn_s, th.stale_crit_s), f"{age:.0f}s since last batch",
                         f"warn >= {th.stale_warn_s:.0f}s, critical >= {th.stale_crit_s:.0f}s"))
    else:
        out.append(Check("freshness", "OK", f"{age:.0f}s since last batch", "not judged (run with --expect-running for a live stream)"))

    wh_bad = int((~recent["warehouse_ok"].astype(bool)).sum()) if len(recent) else 0
    out.append(Check("warehouse_sync", "WARN" if wh_bad else "OK", f"{wh_bad} failed syncs", "serving DB sync of recent batches"))
    return out


def overall(checks: list[Check]) -> str:
    return max((c.status for c in checks), key=lambda s: ORDER[s], default="OK")


def as_dicts(checks: list[Check]) -> list[dict]:
    return [asdict(c) for c in checks]
