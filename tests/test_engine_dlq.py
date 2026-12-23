import json

import pandas as pd
import pytest

from helpers import make_env, make_events, run_batches
from rtpipeline import dlq as D
from rtpipeline import tables as T
from rtpipeline.engine import dlq_id
from rtpipeline.generator import label_counts
from rtpipeline.producer import MemorySink


def expected(ev):
    c = label_counts(ev)
    valid = c.get("valid", 0) + c.get("valid_v2", 0) + c.get("valid_late", 0)
    perm = {k: v for k, v in c.items() if k not in ("valid", "valid_v2", "valid_late", "duplicate", "unknown_account")}
    return valid, c.get("duplicate", 0), c.get("unknown_account", 0), perm


def test_counts_equal_injected_ground_truth(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    ev = make_events(initial, late, 3000)
    stats = run_batches(eng, ev)
    valid, dup, unknown, perm = expected(ev)
    assert sum(x.rows_valid for x in stats) == valid and eng.store.count(T.VALIDATED) == valid
    assert sum(x.rows_duplicate for x in stats) == dup
    f = eng.store.read(T.FAILED)
    assert (f["reasons"] == "unknown_account").sum() == unknown
    for reason, n in perm.items():
        assert (f["reasons"] == reason).sum() == n
    for x in stats:
        x.check()
        assert x.rows_in == x.rows_valid + x.rows_failed + x.rows_duplicate


def test_every_failed_event_keeps_its_payload_and_class(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 1500))
    f = eng.store.read(T.FAILED)
    assert f["payload"].notna().all() and f["reasons"].str.len().gt(0).all()
    assert set(f[f.reasons == "unknown_account"]["status"]) == {"PENDING"}
    assert set(f[f.reasons != "unknown_account"]["status"]) == {"PARKED"}
    assert f["dlq_id"].is_unique


def test_replaying_a_batch_is_idempotent(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    ev = make_events(initial, late, 1000)
    df = pd.DataFrame({"payload": [e.payload for e in ev]})
    eng.process_batch(df, "same")
    first = (eng.store.count(T.VALIDATED), eng.store.count(T.FAILED), eng.store.count(T.RAW))
    st = eng.process_batch(df, "same")                 # Spark re-delivers the batch after a crash
    assert (eng.store.count(T.VALIDATED), eng.store.count(T.FAILED), eng.store.count(T.RAW)) == first
    assert st.rows_duplicate == len([e for e in ev if e.label == "duplicate"])   # its own earlier rows are not "duplicates"
    assert len(eng.store.read(T.BATCH_METRICS)) == 1


def test_duplicates_across_batches_are_dropped_not_stored_twice(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    ev = make_events(initial, late, 800)
    df = pd.DataFrame({"payload": [e.payload for e in ev]})
    eng.process_batch(df, "one")
    st = eng.process_batch(df, "two")                  # the whole feed delivered again
    assert st.rows_valid == 0 and st.rows_duplicate == len([e for e in ev if e.label in ("valid", "valid_v2", "valid_late", "duplicate")])
    assert eng.store.read(T.VALIDATED)["transaction_id"].is_unique


def test_late_events_are_flagged_not_dropped(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    ev = make_events(initial, late, 2000)
    run_batches(eng, ev, size=500)
    v = eng.store.read(T.VALIDATED)
    assert v["is_late"].sum() > 0 and (v.loc[v.is_late, "late_by_minutes"] > s.allowed_lateness_min).all()
    n_late_labelled = len([e for e in ev if e.label == "valid_late"])
    assert len(v) >= n_late_labelled and v["is_late"].sum() <= n_late_labelled


def test_customer_enrichment_and_schema_versions(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 1500))
    v = eng.store.read(T.VALIDATED)
    owner = dict(zip(initial.account_id, initial.customer_id, strict=True))
    assert (v["customer_id"] == v["account_id"].map(owner)).all()
    assert set(v["schema_version"]) == {1, 2}


def test_retry_resolves_after_reference_data_arrives(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    ev = make_events(initial, late, 2000)
    run_batches(eng, ev)
    _, _, unknown, _ = expected(ev)
    assert unknown > 0 and D.retry(eng).rows_in == unknown and D.summary(eng).query("status=='PENDING'").empty is False
    still = eng.store.read(T.FAILED)
    assert (still[still.reasons == "unknown_account"]["attempts"] == 1).all()          # no master yet -> still failing, attempts+1
    eng.store.upsert(T.ACCOUNTS, late.assign(opened_at=pd.Timestamp("2025-01-01", tz="UTC")))
    st = D.retry(eng)
    assert st.rows_valid == unknown and st.rows_failed == 0
    f = eng.store.read(T.FAILED)
    r = f[f.reasons == "unknown_account"]
    assert set(r.status) == {"RESOLVED"} and set(r.resolution_note) == {"retried_ok"} and r.resolved_at.notna().all()
    assert D.retry(eng) is None                                                         # nothing left to retry
    assert eng.store.read(T.VALIDATED)["transaction_id"].is_unique


def test_retry_exhaustion_parks_the_event(tmp_path):
    s, eng, initial, late = make_env(tmp_path, max_retry_attempts=2)
    run_batches(eng, make_events(initial, late, 1500))
    D.retry(eng)
    D.retry(eng)
    f = eng.store.read(T.FAILED)
    r = f[f.reasons == "unknown_account"]
    assert set(r.status) == {"PARKED"} and set(r.resolution_note) == {"retries exhausted"} and (r.attempts == 2).all()
    assert D.retry(eng) is None                                      # parked events are not auto-retried
    assert D.retry(eng, include_permanent=True) is not None          # ... but an operator can replay them


def test_replay_of_permanent_failures_after_a_fix(tmp_path, monkeypatch):
    """'We fixed the validator / the producer' path: parked events are replayed and now pass."""
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 1500))
    before = D.load(eng, ("PARKED",))
    assert (before.reasons == "unsupported_currency").sum() > 0
    import rtpipeline.validation as V
    monkeypatch.setattr(V, "CURRENCIES", (*V.CURRENCIES, "XYZ", "ZAR!", "RAND", ""))
    monkeypatch.setattr("rtpipeline.validation.CURRENCIES", (*V.CURRENCIES, "XYZ", "ZAR!", "RAND", ""))
    st = D.retry(eng, include_permanent=True, reasons="unsupported_currency")
    assert st.rows_valid > 0 and st.rows_failed == 0
    after = D.load(eng)
    assert (after[after.reasons == "unsupported_currency"].status == "RESOLVED").all()


def test_discard_needs_a_filter_and_keeps_an_audit_trail(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 1500))
    with pytest.raises(ValueError):
        D.discard(eng)
    n = D.discard(eng, reasons="malformed_json", note="confirmed junk")
    f = eng.store.read(T.FAILED)
    d = f[f.status == "DISCARDED"]
    assert len(d) == n > 0 and set(d.resolution_note) == {"confirmed junk"} and d.resolved_at.notna().all() and set(d.reasons) == {"malformed_json"}
    assert D.discard(eng, reasons="malformed_json") == 0           # already closed


def test_export_open_events(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 800))
    n = D.export(eng, tmp_path / "x" / "open.jsonl")
    rows = [json.loads(line) for line in (tmp_path / "x" / "open.jsonl").read_text().splitlines()]
    assert len(rows) == n > 0 and all({"dlq_id", "reasons", "payload"} <= set(r) for r in rows)


def test_dlq_topic_publisher_receives_failed_events(tmp_path):
    sink = MemorySink()
    s, eng, initial, late = make_env(tmp_path, dlq_sink=sink)
    run_batches(eng, make_events(initial, late, 800), size=400)
    n = len(eng.store.read(T.FAILED))
    assert len(sink.messages) == n and json.loads(sink.messages[0][1]).keys() >= {"dlq_id", "reasons", "payload"}
    assert all(key == json.loads(body)["dlq_id"] for key, body in sink.messages)


def test_dlq_id_is_stable_and_position_sensitive():
    assert dlq_id("b", 1, "x") == dlq_id("b", 1, "x") != dlq_id("b", 2, "x")


def test_empty_and_all_garbage_batches(tmp_path):
    s, eng, *_ = make_env(tmp_path)
    assert eng.process_batch(pd.DataFrame({"payload": []}), "e").rows_in == 0
    st = eng.process_batch(pd.DataFrame({"payload": ["", "{", "null", "\x00\x01", "😀"]}), "g")
    assert st.rows_failed == 5 and st.rows_valid == 0 and eng.store.count(T.VALIDATED) == 0


def test_metrics_row_is_written(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 1000), size=500)
    m = eng.store.read(T.BATCH_METRICS)
    assert len(m) == 2 and (m.error_rate == m.rows_failed / m.rows_in).all() and (m.throughput_eps > 0).all()
    assert (m.latency_p50_s <= m.latency_p95_s).all() and (m.latency_p95_s <= m.latency_max_s).all()
