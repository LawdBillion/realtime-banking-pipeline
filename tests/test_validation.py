import json
from datetime import UTC, datetime, timedelta

import pytest

from rtpipeline.generator import Generator, SimClock, make_accounts
from rtpipeline.validation import validate_record

NOW = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)
ACC = {"A1000001": "C100000"}


def ev(**over):
    d = {"schema_version": 1, "transaction_id": "T0000000001", "account_id": "A1000001", "amount": 100.0, "currency": "ZAR",
         "transaction_type": "PURCHASE", "channel": "POS", "merchant": "pick n pay", "event_time": (NOW - timedelta(seconds=5)).isoformat(),
         "produced_at": NOW.isoformat()}
    d.update(over)
    return {k: v for k, v in d.items() if v is not None or k in over and over[k] is None and False}


def run(**over):
    return validate_record(json.dumps(ev(**over)), NOW, ACC)


def test_valid_and_standardised():
    r = run(currency=" zar ", merchant="pick n pay")
    assert r.ok and r.clean["currency"] == "ZAR" and r.clean["merchant"] == "Pick N Pay" and r.clean["customer_id"] == "C100000"


@pytest.mark.parametrize("over,reason", [
    ({"amount": "R 1,250.50"}, "unparseable_amount"), ({"amount": "NaN"}, "unparseable_amount"), ({"amount": -5}, "non_positive_amount"),
    ({"amount": 0}, "non_positive_amount"), ({"amount": 5_000_000}, "amount_out_of_range"), ({"currency": "XYZ"}, "unsupported_currency"),
    ({"transaction_type": "SWAP"}, "unknown_transaction_type"), ({"channel": "FAX"}, "unknown_channel"),
    ({"account_id": "bad"}, "invalid_account_id"), ({"transaction_id": "x"}, "invalid_transaction_id"),
    ({"event_time": "yesterday"}, "invalid_event_time"), ({"event_time": (NOW + timedelta(days=1)).isoformat()}, "event_time_in_future"),
    ({"event_time": (NOW - timedelta(days=30)).isoformat()}, "event_time_too_old"), ({"schema_version": 3}, "unsupported_schema_version"),
    ({"schema_version": "x"}, "unsupported_schema_version"), ({"account_id": "A9999999"}, "unknown_account"),
])
def test_reasons(over, reason):
    r = run(**over)
    assert not r.ok and reason in r.reasons


def test_error_classes():
    assert run(account_id="A9999999").error_class == "RETRYABLE"
    assert run(amount=-1).error_class == "PERMANENT"
    assert run(account_id="A9999999", amount=-1).error_class == "PERMANENT"      # a retryable reason mixed with a permanent one is permanent
    assert run().error_class is None


def test_unparseable_inputs():
    assert validate_record("{not json", NOW, ACC).reasons == ["malformed_json"]
    assert validate_record("null", NOW, ACC).reasons == ["payload_not_an_object"]
    assert validate_record("[1]", NOW, ACC).reasons == ["payload_not_an_object"]
    assert validate_record(None, NOW, ACC).reasons == ["malformed_json"]


def test_schema_v2_amount_minor():
    d = ev(schema_version=2)
    d.pop("amount")
    d["amount_minor"] = 125050
    r = validate_record(json.dumps(d), NOW, ACC)
    assert r.ok and r.clean["amount"] == 1250.50 and r.clean["schema_version"] == 2
    d["amount_minor"] = 12.5     # floats are not valid minor units
    assert "unparseable_amount" in validate_record(json.dumps(d), NOW, ACC).reasons or "missing_amount" in validate_record(json.dumps(d), NOW, ACC).reasons


def test_missing_schema_version_is_v1():
    d = ev()
    d.pop("schema_version")
    assert validate_record(json.dumps(d), NOW, ACC).ok


def test_money_rounds_half_up_not_bankers():
    assert run(amount="0.125").clean["amount"] == 0.13 and run(amount="0.135").clean["amount"] == 0.14 and run(amount="2.675").clean["amount"] == 2.68


def test_reference_check_can_be_skipped():
    assert validate_record(json.dumps(ev(account_id="A9999999")), NOW, None).ok


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_every_generator_label_matches_validator_exactly(seed):
    initial, late = make_accounts(200, seed, 0.05)
    acc = dict(zip(initial.account_id, initial.customer_id, strict=True))
    g = Generator(initial, late, seed=seed, clock=SimClock(NOW - timedelta(minutes=30), 20))
    for e in g.stream(4000):
        r = validate_record(e.payload, NOW, acc)
        got = "valid" if r.ok else ",".join(r.reasons)
        want = "valid" if e.label in ("valid_v2", "valid_late", "duplicate") else e.label
        assert got == want, (e.label, got, e.payload[:100])
