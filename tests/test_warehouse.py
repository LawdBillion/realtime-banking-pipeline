import os

import pandas as pd
import pytest
from sqlalchemy import text

from helpers import make_env, make_events, run_batches
from rtpipeline import tables as T
from rtpipeline.warehouse import Warehouse


def counts_match(eng, wh):
    c = wh.counts()
    return (c["validated.transactions"] == eng.store.count(T.VALIDATED) and c["dlq.failed_events"] == eng.store.count(T.FAILED)
            and c["ops.batch_metrics"] == eng.store.count(T.BATCH_METRICS))


def test_incremental_sync_matches_the_lake_sqlite(tmp_path):
    wh = Warehouse.from_url(f"sqlite:///{tmp_path}/w.db")
    s, eng, initial, late = make_env(tmp_path, warehouse=wh)
    run_batches(eng, make_events(initial, late, 2000))
    assert counts_match(eng, wh)
    with wh.engine.connect() as c:
        lake = eng.store.read(T.VALIDATED)["amount"].sum()
        assert abs(float(c.execute(text("SELECT SUM(amount) FROM transactions")).scalar_one()) - lake) < 0.01


def test_sync_is_idempotent_and_dlq_status_changes_propagate(tmp_path):
    from rtpipeline import dlq as D
    wh = Warehouse.from_url(f"sqlite:///{tmp_path}/w.db")
    s, eng, initial, late = make_env(tmp_path, warehouse=wh)
    run_batches(eng, make_events(initial, late, 1500))
    wh.sync_all(eng.store)
    wh.sync_all(eng.store)
    assert counts_match(eng, wh)
    eng.store.upsert(T.ACCOUNTS, late.assign(opened_at=pd.Timestamp("2025-01-01", tz="UTC")))
    D.retry(eng)
    D.discard(eng, reasons="malformed_json")
    with wh.engine.connect() as c:
        st = dict(c.execute(text("SELECT status, COUNT(*) FROM failed_events GROUP BY status")).all())
    lake = eng.store.read(T.FAILED).groupby("status").size().to_dict()
    assert st == lake and "RESOLVED" in st and "DISCARDED" in st


class BrokenWarehouse:
    def upsert(self, *a, **k):
        raise ConnectionError("serving DB is down")


def test_warehouse_outage_does_not_stop_the_stream_and_backfill_recovers(tmp_path):
    s, eng, initial, late = make_env(tmp_path, warehouse=BrokenWarehouse())
    stats = run_batches(eng, make_events(initial, late, 1000))
    assert all(not x.warehouse_ok for x in stats) and eng.store.count(T.VALIDATED) > 0         # lake is intact
    assert not eng.store.read(T.BATCH_METRICS)["warehouse_ok"].any()                            # ... and the outage is visible in metrics
    wh = Warehouse.from_url(f"sqlite:///{tmp_path}/late.db")
    wh.sync_all(eng.store)
    assert counts_match(eng, wh)


def test_sql_file_runs_on_the_serving_db(tmp_path):
    from pathlib import Path
    wh = Warehouse.from_url(f"sqlite:///{tmp_path}/w.db")
    s, eng, initial, late = make_env(tmp_path, warehouse=wh)
    run_batches(eng, make_events(initial, late, 1000))
    out = dict(wh.run_sql_file(Path(__file__).parents[1] / "sql" / "monitoring.sql"))
    assert int(out["pipeline totals"]["validated"][0]) == eng.store.count(T.VALIDATED) and len(out) >= 5


@pytest.mark.skipif(not os.environ.get("TEST_POSTGRES_URL"), reason="set TEST_POSTGRES_URL to run against a real PostgreSQL")
def test_real_postgresql_roundtrip(tmp_path):
    url = os.environ["TEST_POSTGRES_URL"]
    wh = Warehouse.from_url(url)
    with wh.engine.begin() as c:
        for t in ("transactions", "failed_events", "batch_metrics", "accounts", "minute_volume"):
            c.execute(text(f"DELETE FROM {t}"))
    s, eng, initial, late = make_env(tmp_path, warehouse=wh)
    run_batches(eng, make_events(initial, late, 2000))
    wh.sync_all(eng.store)
    assert counts_match(eng, wh) and wh.engine.dialect.name == "postgresql"
    from pathlib import Path
    out = dict(wh.run_sql_file(Path(__file__).parents[1] / "sql" / "monitoring.sql"))
    assert int(out["pipeline totals"]["validated"][0]) == eng.store.count(T.VALIDATED)


def test_nul_bytes_in_poison_payloads_are_escaped_for_the_serving_db_but_kept_in_the_lake(tmp_path):
    wh = Warehouse.from_url(f"sqlite:///{tmp_path}/w.db")
    s, eng, *_ = make_env(tmp_path, warehouse=wh)
    st = eng.process_batch(pd.DataFrame({"payload": ["ab\x00cd", "{bad"]}), "nul")
    assert st.warehouse_ok
    lake = eng.store.read(T.FAILED)
    assert "ab\x00cd" in set(lake["payload"])                                   # exact bytes survive in the lake
    with wh.engine.connect() as c:
        stored = {r[0] for r in c.execute(text("SELECT payload FROM failed_events")).all()}
    assert "ab\\x00cd" in stored and not any("\x00" in x for x in stored)
