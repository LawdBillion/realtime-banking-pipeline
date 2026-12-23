import json
import threading
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta

import pandas as pd

from helpers import make_env, make_events, run_batches
from rtpipeline import tables as T
from rtpipeline.config import Settings, Thresholds
from rtpipeline.monitoring import dashboard as DASH
from rtpipeline.monitoring import health as H
from rtpipeline.reconcile import reconcile


def metric(i, rows_in=100, failed=0, dup=0, valid=None, retry=False, p95=1.0, when=None, wh=True):
    valid = rows_in - failed - dup if valid is None else valid
    return {"batch_key": f"m{i}", "source": "files", "processed_at": pd.Timestamp(when or datetime.now(UTC)), "rows_in": rows_in,
            "rows_valid": valid, "rows_failed": failed, "rows_retryable": 0, "rows_duplicate": dup, "rows_late": 0,
            "error_rate": failed / rows_in, "seconds": 1.0, "throughput_eps": 100.0, "latency_p50_s": 0.5, "latency_p95_s": p95,
            "latency_max_s": p95, "max_event_time": None, "warehouse_ok": wh, "is_retry": retry}


def put(eng, rows):
    eng.store.upsert(T.BATCH_METRICS, pd.DataFrame(rows))


def status(checks, name):
    return next(c.status for c in checks if c.name == name)


def test_no_batches_is_a_warning(tmp_path):
    s, eng, *_ = make_env(tmp_path)
    assert H.overall(H.run_checks(eng.store, s)) == "WARN"


def test_healthy_pipeline_is_ok(tmp_path):
    s, eng, *_ = make_env(tmp_path)
    put(eng, [metric(i, failed=1) for i in range(5)])
    c = H.run_checks(eng.store, s)
    assert H.overall(c) == "OK"


def test_error_rate_thresholds_and_retry_batches_are_excluded(tmp_path):
    s, eng, *_ = make_env(tmp_path)
    put(eng, [metric(0, failed=10), metric(1, failed=10)])
    assert status(H.run_checks(eng.store, s), "error_rate") == "WARN"
    put(eng, [metric(2, failed=60), metric(3, failed=60)])
    assert status(H.run_checks(eng.store, s), "error_rate") == "CRITICAL"
    put(eng, [metric(9, rows_in=10_000, failed=0, retry=True)])               # retry batches must not dilute the rate
    assert status(H.run_checks(eng.store, s), "error_rate") == "CRITICAL"


def test_row_accounting_violation_is_critical(tmp_path):
    s, eng, *_ = make_env(tmp_path)
    put(eng, [metric(0, valid=50)])                                              # 50 + 0 + 0 != 100
    c = H.run_checks(eng.store, s)
    assert status(c, "row_accounting") == "CRITICAL" and H.overall(c) == "CRITICAL"


def test_freshness_only_judged_when_a_stream_is_expected(tmp_path):
    s, eng, *_ = make_env(tmp_path)
    put(eng, [metric(0, when=datetime.now(UTC) - timedelta(hours=2))])
    assert status(H.run_checks(eng.store, s), "freshness") == "OK"
    assert status(H.run_checks(eng.store, s, expect_running=True), "freshness") == "CRITICAL"


def test_dlq_backlog_latency_and_warehouse_flags(tmp_path):
    s, eng, initial, late = make_env(tmp_path, thresholds=Thresholds(dlq_warn=5, dlq_crit=50))
    run_batches(eng, make_events(initial, late, 1000))
    assert status(H.run_checks(eng.store, s), "dlq_backlog") in ("WARN", "CRITICAL")
    put(eng, [metric(50, p95=500.0, wh=False, when=datetime.now(UTC) + timedelta(minutes=1))])
    c = H.run_checks(eng.store, s)
    assert status(c, "latency_p95") == "CRITICAL" and status(c, "warehouse_sync") == "WARN"


def test_dashboard_html_reflects_data_and_escapes(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 1000))
    html = DASH.render_html(eng.store, s)
    assert "Overall status" in html and "unparseable_amount" in html or "malformed_json" in html
    assert "<script" not in html and "http://" not in html.replace("http://www.w3.org", "")   # self-contained, no external calls
    empty = DASH.render_html(make_env(tmp_path / "e")[1].store, Settings(data_dir=tmp_path / "e"))
    assert "Overall status" in empty


def test_http_server_endpoints(tmp_path):
    # the simulated feed starts 30 minutes in the past, which the latency check rightly flags; relax it for this test
    s, eng, initial, late = make_env(tmp_path, thresholds=Thresholds(latency_warn_s=1e9, latency_crit_s=1e9))
    run_batches(eng, make_events(initial, late, 800))
    srv = DASH.serve(eng.store, s, "127.0.0.1", 0, expect_running=False)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{port}"
        assert b"Real-Time Banking Pipeline" in urllib.request.urlopen(base + "/").read()
        h = json.load(urllib.request.urlopen(base + "/api/health"))
        assert h["overall"] in ("OK", "WARN", "CRITICAL") and h["checks"]
        m = json.load(urllib.request.urlopen(base + "/api/metrics"))
        assert m["totals"]["batches"] == 2 and m["totals"]["valid"] > 0
        assert urllib.request.urlopen(base + "/healthz").status == 200
        try:
            urllib.request.urlopen(base + "/nope")
            raise AssertionError("expected 404")
        except urllib.error.HTTPError as e:
            assert e.code == 404
        put(eng, [metric(99, valid=1, when=datetime.now(UTC) + timedelta(seconds=5))])   # break accounting -> /healthz 503
        try:
            urllib.request.urlopen(base + "/healthz")
            raise AssertionError("expected 503")
        except urllib.error.HTTPError as e:
            assert e.code == 503
    finally:
        srv.shutdown()


def test_reconcile_agrees_after_retry_and_explains_differences_before(tmp_path):
    from rtpipeline import dlq as D
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 2500))
    eng.store.upsert(T.ACCOUNTS, late.assign(opened_at=pd.Timestamp("2025-01-01", tz="UTC")))     # master catches up, retry not yet run
    r = reconcile(eng)
    assert r["only_in_batch"] > 0 and r["unexplained_differences"] == 0 and not r["agree"]        # all of them are waiting in the DLQ
    D.retry(eng)
    r = reconcile(eng)
    assert r["agree"] and r["only_in_batch"] == 0 and r["only_in_stream"] == 0


def test_reconcile_detects_a_genuine_discrepancy(tmp_path):
    s, eng, initial, late = make_env(tmp_path)
    run_batches(eng, make_events(initial, late, 800))
    v = eng.store.read(T.VALIDATED)
    eng.store.replace_where(T.VALIDATED, v.iloc[5:], "transaction_id IS NOT NULL")                 # silently lose 5 rows
    assert reconcile(eng)["unexplained_differences"] == 5
