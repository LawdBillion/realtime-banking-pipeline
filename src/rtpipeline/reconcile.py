"""Batch-vs-streaming reconciliation.

The raw zone keeps every event exactly as it arrived. This module re-derives the validated set the BATCH way - one pass
over all of raw, with the current reference data and rules, no micro-batches, no state - and compares it with what the
streaming path produced. With every retryable failure retried they must agree exactly; before that, the differences are
precisely the events still waiting in the failed-event store. It is both a correctness check and the reprocessing story
for "we changed a rule / fixed reference data": recompute from raw, compare, replay.
"""

from __future__ import annotations

from datetime import UTC, datetime

from rtpipeline import tables as T
from rtpipeline.engine import Engine
from rtpipeline.validation import validate_record


def reconcile(engine: Engine, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    raw = engine.store.read(T.RAW, ["payload"])
    accounts = engine.accounts()
    batch_valid, batch_reasons = set(), {}
    for p in raw["payload"]:
        r = validate_record(p, now, accounts)
        if r.ok:
            batch_valid.add(r.transaction_id)
        else:
            k = ",".join(r.reasons)
            batch_reasons[k] = batch_reasons.get(k, 0) + 1
    stream_valid = set(engine.store.read(T.VALIDATED, ["transaction_id"])["transaction_id"])
    failed = engine.store.read(T.FAILED)
    open_ = failed[failed["status"].isin(["PENDING", "PARKED"])]
    only_batch, only_stream = batch_valid - stream_valid, stream_valid - batch_valid
    # events the batch view would accept but streaming has not: they must all be sitting in the failed-event store
    waiting = {t for t in open_["transaction_id"].dropna()}
    explained = len(only_batch & waiting)
    return {"raw_events": len(raw), "batch_valid_ids": len(batch_valid), "stream_valid_ids": len(stream_valid),
            "only_in_batch": len(only_batch), "only_in_stream": len(only_stream),
            "only_in_batch_but_waiting_in_dlq": explained, "unexplained_differences": len(only_batch) - explained + len(only_stream),
            "batch_failure_reasons": dict(sorted(batch_reasons.items(), key=lambda kv: -kv[1])),
            "agree": not only_batch and not only_stream}
