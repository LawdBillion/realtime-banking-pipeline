import json

import pytest

from rtpipeline import tables as T
from rtpipeline.cli import main
from rtpipeline.config import Settings
from rtpipeline.engine import Engine


def run(tmp_path, *args):
    main(["--data-dir", str(tmp_path), *args])


def test_cli_flow_without_spark(tmp_path, capsys):
    run(tmp_path, "init-ref", "--accounts", "400")
    run(tmp_path, "produce", "--count", "2000", "--batch-size", "500")
    run(tmp_path, "replay")
    run(tmp_path, "replay")                                   # second replay: nothing new, nothing reprocessed
    s = Settings(data_dir=tmp_path)
    eng = Engine(s)
    assert eng.store.count(T.RAW) == 2000
    exp = json.loads((tmp_path / "sim" / "expected_counts.json").read_text())
    assert eng.store.count(T.VALIDATED) == exp["valid"] + exp["valid_v2"] + exp["valid_late"]
    with pytest.raises(SystemExit) as e:
        run(tmp_path, "reconcile")                            # unknown_account events still waiting -> but explained
    assert e.value.code == 0
    run(tmp_path, "refdata", "load", str(tmp_path / "ref" / "accounts_late.csv"))
    run(tmp_path, "dlq", "retry")
    capsys.readouterr()
    run(tmp_path, "dlq", "summary")
    assert "RESOLVED" in capsys.readouterr().out
    with pytest.raises(SystemExit) as e:
        run(tmp_path, "health")
    assert e.value.code in (0, 1)
    run(tmp_path, "dashboard")
    assert (tmp_path / "exports" / "dashboard.html").exists()
    run(tmp_path, "sync")
    run(tmp_path, "sql")
    run(tmp_path, "status")
    run(tmp_path, "dlq", "export", "--out", str(tmp_path / "o.jsonl"))


def test_two_producer_runs_never_collide_on_transaction_ids(tmp_path):
    run(tmp_path, "init-ref", "--accounts", "300")
    run(tmp_path, "produce", "--count", "1500", "--batch-size", "500")
    run(tmp_path, "produce", "--count", "1500", "--batch-size", "500")
    run(tmp_path, "replay")
    exp = json.loads((tmp_path / "sim" / "expected_counts.json").read_text())
    eng = Engine(Settings(data_dir=tmp_path))
    assert eng.store.count(T.VALIDATED) == exp["valid"] + exp["valid_v2"] + exp["valid_late"]


def test_produce_without_account_master_fails_clearly(tmp_path):
    with pytest.raises(SystemExit, match="init-ref"):
        run(tmp_path, "produce", "--count", "10")
