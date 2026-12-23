import pandas as pd
import pytest

pytest.importorskip("pyspark")

from helpers import make_env, make_events  # noqa: E402
from rtpipeline import tables as T  # noqa: E402
from rtpipeline.generator import label_counts  # noqa: E402
from rtpipeline.producer import FileSink, produce  # noqa: E402
from rtpipeline.spark_stream import run_stream  # noqa: E402

pytestmark = pytest.mark.spark


def test_spark_file_stream_end_to_end_checkpoint_resume_and_parity_with_direct_engine(tmp_path):
    s, eng, initial, late = make_env(tmp_path / "spark")
    ev = make_events(initial, late, 2400)
    produce(ev[:1600], FileSink(s.landing, "a"), batch_size=800)
    res = run_stream(s, "files", once=True, engine=eng)
    assert len(res["batches"]) == 2 and sum(b.rows_in for b in res["batches"]) == 1600
    assert res["windows_written"] > 0

    # restart with new data: the checkpoint means ONLY the new file is processed (no reprocessing of the old ones)
    produce(ev[1600:], FileSink(s.landing, "b"), batch_size=800)
    res2 = run_stream(s, "files", once=True, engine=eng)
    assert sum(b.rows_in for b in res2["batches"]) == 800
    assert eng.store.count(T.RAW) == 2400

    # same events through the direct (no-Spark) engine give identical tables
    s2, eng2, *_ = make_env(tmp_path / "direct")
    eng2.store.overwrite(T.ACCOUNTS, initial)
    for i in range(0, 2400, 800):
        eng2.process_batch(pd.DataFrame({"payload": [e.payload for e in ev[i:i + 800]]}), f"d{i}")
    a = eng.store.read(T.VALIDATED).sort_values("transaction_id").reset_index(drop=True)
    b = eng2.store.read(T.VALIDATED).sort_values("transaction_id").reset_index(drop=True)
    cols = ["transaction_id", "account_id", "customer_id", "amount", "currency", "event_time", "schema_version"]
    pd.testing.assert_frame_equal(a[cols], b[cols])
    fa, fb = eng.store.read(T.FAILED), eng2.store.read(T.FAILED)
    assert sorted(fa.reasons) == sorted(fb.reasons)
    c = label_counts(ev)
    assert len(a) == c["valid"] + c["valid_v2"] + c["valid_late"]

    # Query B is an operational view: syntactic checks only, so it can include events the authoritative path rejects
    # (unknown_account) but never fewer than the validated set, and never more than the rows received
    vol = eng.store.read(T.MINUTE_VOLUME)["txn_count"].sum()
    assert len(a) <= vol <= 2400


def test_spark_survives_poison_messages_without_crashing(tmp_path):
    """Spark 4 runs in ANSI mode: a plain cast of 'R 1,250.50' kills the query. try_cast must keep the stream alive."""
    s, eng, initial, late = make_env(tmp_path)
    s.landing.mkdir(parents=True)
    (s.landing / "poison.jsonl").write_text("\n".join(
        ['{"transaction_id":"T000000001","account_id":"A1000001","amount":"R 1,250.50","currency":"ZAR","transaction_type":"PURCHASE","channel":"POS","event_time":"nope"}',
         "{{{{", "null", '{"amount":{"nested":1}}', '{"schema_version":99}', "\x01\x02"]) + "\n")
    res = run_stream(s, "files", once=True, engine=eng)
    assert res["batches"][0].rows_in == 6 and res["batches"][0].rows_failed == 6 and eng.store.count(T.VALIDATED) == 0
    assert eng.store.count(T.FAILED) == 6
