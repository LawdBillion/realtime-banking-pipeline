"""Event producers. One tiny Sink interface, three implementations:

  KafkaSink  - confluent-kafka producer: idempotent, acks=all, keyed by account_id (one account's events stay ordered
               within a partition). `producer`/`admin` are injectable so unit tests use fakes. The real-broker path is what
               docker-compose runs; it has not been run against a real broker.
  FileSink   - one JSONL file per micro-batch in a landing directory (atomic rename). Spark's file source reads it exactly
               like Kafka's `value` column. This is the path that was run end to end.
  MemorySink - collects messages (tests).
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Protocol

from rtpipeline.generator import Event

log = logging.getLogger(__name__)


class Sink(Protocol):
    def send(self, key: str | None, value: str) -> None: ...
    def end_batch(self, index: int) -> None: ...
    def close(self) -> None: ...


class MemorySink:
    def __init__(self):
        self.messages: list[tuple[str | None, str]] = []
        self.batches: list[int] = []

    def send(self, key, value):
        self.messages.append((key, value))

    def end_batch(self, index):
        self.batches.append(index)

    def close(self):
        pass


class FileSink:
    def __init__(self, directory: Path, prefix: str = "batch"):
        self.dir, self.prefix = Path(directory), prefix
        self.dir.mkdir(parents=True, exist_ok=True)
        self._buf: list[str] = []

    def send(self, key, value):
        self._buf.append(value.replace("\n", " ").replace("\r", " "))    # one JSON document per line

    def end_batch(self, index: int):
        if not self._buf:
            return
        tmp = self.dir / f".{self.prefix}_{index:06d}.tmp"
        tmp.write_text("\n".join(self._buf) + "\n")
        tmp.replace(self.dir / f"{self.prefix}_{index:06d}.jsonl")      # atomic publish: readers never see half a file
        self._buf = []
        time.sleep(0.01)                                                 # distinct mtimes keep batch order stable

    def close(self):
        pass


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str, producer=None, partitions: int = 6, client_id: str = "rt-sim-producer"):
        if producer is None:
            from confluent_kafka import Producer
            producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                                 "compression.type": "lz4", "linger.ms": 20, "client.id": client_id})
        self.producer, self.topic, self.bootstrap, self.partitions = producer, topic, bootstrap, partitions
        self.delivered = 0
        self.errors: list[str] = []

    def ensure_topic(self, admin=None) -> None:
        """Create the topic if missing (idempotent). `admin` injectable for tests."""
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = admin or AdminClient({"bootstrap.servers": self.bootstrap})
        for _t, fut in admin.create_topics([NewTopic(self.topic, num_partitions=self.partitions, replication_factor=1)]).items():
            try:
                fut.result()
            except Exception as e:  # noqa: BLE001 - "already exists" is fine, anything else is surfaced
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    raise

    def _cb(self, err, msg):
        if err is not None:
            self.errors.append(str(err))
        else:
            self.delivered += 1

    def send(self, key, value):
        while True:
            try:
                self.producer.produce(self.topic, value=value.encode("utf-8", "replace"),
                                      key=key.encode() if key else None, on_delivery=self._cb)
                break
            except BufferError:             # local queue full: serve delivery callbacks, then retry
                self.producer.poll(0.5)
        self.producer.poll(0)

    def end_batch(self, index: int):
        left = self.producer.flush(30)
        if left:
            raise RuntimeError(f"{left} messages not delivered after flush (batch {index})")
        if self.errors:
            raise RuntimeError(f"Kafka delivery errors: {self.errors[:3]}")

    def close(self):
        self.end_batch(-1)


def produce(events: Iterable[Event], sink: Sink, batch_size: int = 500, rate: float = 0.0,
            sleep: Callable[[float], None] = time.sleep, on_batch: Callable[[int, int], None] | None = None) -> dict:
    """Send events; flush every `batch_size`. `rate` = events/second (0 = as fast as possible)."""
    n, batch, t0 = 0, 0, time.perf_counter()
    for ev in events:
        sink.send(ev.key, ev.payload)
        n += 1
        if rate > 0:
            lag = n / rate - (time.perf_counter() - t0)
            if lag > 0:
                sleep(lag)
        if n % batch_size == 0:
            sink.end_batch(batch)
            if on_batch:
                on_batch(batch, n)
            batch += 1
    if n % batch_size:
        sink.end_batch(batch)
        batch += 1
    sink.close()
    secs = max(time.perf_counter() - t0, 1e-9)
    return {"messages": n, "batches": batch, "seconds": round(secs, 3), "achieved_eps": round(n / secs, 1)}


def write_manifest(events: list[Event], path: Path) -> dict[str, int]:
    """Ground-truth labels (synthetic-data self-check) written NEXT TO the stream, never inside it."""
    counts: dict[str, int] = {}
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        for e in events:
            counts[e.label] = counts.get(e.label, 0) + 1
            f.write(json.dumps({"seq": e.seq, "label": e.label}) + "\n")
    (path.parent / (path.stem + "_counts.json")).write_text(json.dumps(counts, indent=2, sort_keys=True))
    return counts
