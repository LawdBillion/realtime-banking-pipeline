import json
from datetime import UTC, datetime

import pytest

from helpers import make_events
from rtpipeline.generator import FaultRates, Generator, SimClock, make_accounts
from rtpipeline.producer import FileSink, KafkaSink, MemorySink, produce, write_manifest


def test_deterministic_for_a_seed(tmp_path):
    initial, late = make_accounts(100, 1, 0.05)
    a = [e.payload for e in Generator(initial, late, seed=5, clock=SimClock(datetime(2026, 1, 1, tzinfo=UTC))).stream(300)]
    b = [e.payload for e in Generator(initial, late, seed=5, clock=SimClock(datetime(2026, 1, 1, tzinfo=UTC))).stream(300)]
    assert a == b


def test_fault_rates_are_roughly_respected_and_zero_means_clean():
    initial, late = make_accounts(200, 1, 0.0)
    clean = make_events(initial, late, 2000, rates=FaultRates.none())
    assert {e.label for e in clean} <= {"valid"}
    noisy = make_events(initial, late, 6000, rates=FaultRates().scaled(2))
    share = sum(1 for e in noisy if e.label == "duplicate") / 6000
    assert 0.015 < share < 0.045


def test_unique_ids_and_duplicates_are_exact_redeliveries():
    initial, late = make_accounts(100, 1, 0.05)
    ev = make_events(initial, late, 3000)
    ids = [json.loads(e.payload)["transaction_id"] for e in ev if e.label == "valid"]
    assert len(ids) == len(set(ids))
    firsts = {e.payload for e in ev if e.label.startswith("valid")}
    assert all(e.payload in firsts for e in ev if e.label == "duplicate")


def test_file_sink_publishes_atomically(tmp_path):
    sink = FileSink(tmp_path / "land", prefix="x")
    sink.send("k", 'a\nb'); sink.send("k", "c")
    sink.end_batch(0)
    files = sorted(p.name for p in (tmp_path / "land").iterdir())
    assert files == ["x_000000.jsonl"]                                   # no .tmp left behind
    assert (tmp_path / "land" / files[0]).read_text() == "a b\nc\n"       # embedded newlines cannot split a record


class FakeProducer:
    def __init__(self, fail_buffer=0, deliver_error=False, left=0):
        self.msgs, self.fail_buffer, self.deliver_error, self.left, self.polls = [], fail_buffer, deliver_error, left, 0

    def produce(self, topic, value=None, key=None, on_delivery=None):
        if self.fail_buffer:
            self.fail_buffer -= 1
            raise BufferError("queue full")
        self.msgs.append((topic, key, value))
        self._cb = on_delivery
        on_delivery("boom" if self.deliver_error else None, None)

    def poll(self, t): self.polls += 1
    def flush(self, t): return self.left


def test_kafka_sink_keys_retries_buffer_full_and_counts():
    p = FakeProducer(fail_buffer=2)
    k = KafkaSink("x:9092", "topic", producer=p)
    k.send("A1", "v1"); k.send(None, "v2")
    k.end_batch(0)
    assert p.msgs == [("topic", b"A1", b"v1"), ("topic", None, b"v2")] and k.delivered == 2 and p.polls >= 2


def test_kafka_sink_surfaces_delivery_errors_and_undelivered():
    k = KafkaSink("x", "t", producer=FakeProducer(deliver_error=True))
    k.send("a", "v")
    with pytest.raises(RuntimeError, match="delivery errors"):
        k.end_batch(0)
    k2 = KafkaSink("x", "t", producer=FakeProducer(left=3))
    with pytest.raises(RuntimeError, match="3 messages not delivered"):
        k2.end_batch(0)


def test_kafka_ensure_topic_tolerates_exists_but_not_other_errors():
    class Fut:
        def __init__(self, exc=None): self.exc = exc
        def result(self):
            if self.exc: raise self.exc

    class Admin:
        def __init__(self, exc): self.exc = exc
        def create_topics(self, topics): return {"t": Fut(self.exc)}
    k = KafkaSink("x", "t", producer=FakeProducer())
    k.ensure_topic(Admin(None))
    k.ensure_topic(Admin(Exception("KafkaError{code=TOPIC_ALREADY_EXISTS}")))
    with pytest.raises(Exception, match="AUTH"):
        k.ensure_topic(Admin(Exception("AUTH failed")))


def test_produce_batches_and_paces_with_injected_sleep(tmp_path):
    initial, late = make_accounts(50, 1, 0)
    ev = make_events(initial, late, 250)
    sink, slept = MemorySink(), []
    res = produce(ev, sink, batch_size=100, rate=1000, sleep=slept.append)
    assert res["messages"] == 250 and res["batches"] == 3 and sink.batches == [0, 1, 2] and slept   # pacing was requested


def test_manifest_counts(tmp_path):
    initial, late = make_accounts(50, 1, 0.1)
    ev = make_events(initial, late, 500)
    counts = write_manifest(ev, tmp_path / "m" / "manifest.jsonl")
    assert sum(counts.values()) == 500
    assert json.loads((tmp_path / "m" / "manifest_counts.json").read_text()) == counts
