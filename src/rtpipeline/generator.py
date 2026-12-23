"""Synthetic transaction generator with controllable rate and labelled fault injection.

Every generated event carries a ground-truth LABEL (`valid`, `valid_v2`, `duplicate` or the exact reason code the
validator must produce). The label is NOT part of the payload; it travels beside it so tests (and the `demo`) can prove
that the pipeline's counts equal what was injected - it is a self-check on synthetic data, not a real-world accuracy claim.

Fault injection (rates are per event, applied in this order, one fault per event so labels are exact):
  malformed_json, poison (garbage / null / [] / truncated JSON), missing_field (no account_id), bad_amount ("R 1,250.50"),
  negative_amount, bad_currency, future_timestamp, bad_schema_version (v3), duplicate (exact redelivery of an earlier valid
  event), late (event_time 30-180 min in the past: valid but late), schema_v2 (valid, different amount encoding), and
  unknown_account (accounts withheld from the master: RETRYABLE until the master is updated).
"""

from __future__ import annotations

import json
import random
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pandas as pd

from rtpipeline.constants import CHANNELS, CURRENCIES, TRANSACTION_TYPES

MERCHANTS = ["Pick n Pay", "Woolworths", "Checkers", "Takealot", "Engen", "Shell", "Uber", "Netflix", "Vida e Caffe",
             "Dis-Chem", "Clicks", "Makro", "Mr Price", "Superspar", "Telkom"]
FAULTS = ("malformed_json", "poison", "missing_field", "bad_amount", "negative_amount", "bad_currency",
          "future_timestamp", "bad_schema_version")


@dataclass
class FaultRates:
    malformed_json: float = 0.006
    poison: float = 0.004
    missing_field: float = 0.008
    bad_amount: float = 0.010
    negative_amount: float = 0.005
    bad_currency: float = 0.004
    future_timestamp: float = 0.004
    bad_schema_version: float = 0.003
    duplicate: float = 0.015
    late: float = 0.020
    schema_v2: float = 0.050

    @classmethod
    def none(cls) -> FaultRates:
        return cls(**dict.fromkeys(cls.__dataclass_fields__, 0.0))

    def scaled(self, k: float) -> FaultRates:
        return FaultRates(**{f: getattr(self, f) * k for f in self.__dataclass_fields__})


@dataclass
class Event:
    payload: str
    label: str
    key: str | None
    seq: int


class SimClock:
    """Deterministic clock: advances `step_ms` per call. Real-time mode just uses datetime.now."""

    def __init__(self, start: datetime, step_ms: float = 50.0):
        self.t, self.step = start, timedelta(milliseconds=step_ms)

    def __call__(self) -> datetime:
        self.t += self.step
        return self.t


def make_accounts(n_accounts: int, seed: int, withheld_share: float, now: datetime | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """-> (accounts in the master from the start, accounts withheld until `refdata load` of the late file)."""
    rng = random.Random(seed ^ 0xACC)
    now = now or datetime.now(UTC)
    rows = []
    for i in range(n_accounts):
        rows.append({"account_id": f"A{1000000 + i:07d}", "customer_id": f"C{100000 + i // 2:06d}",
                     "opened_at": now - timedelta(days=rng.randint(30, 3000))})
    df = pd.DataFrame(rows)
    withheld = set(rng.sample(range(n_accounts), int(n_accounts * withheld_share)))
    mask = df.index.isin(withheld)
    return df[~mask].reset_index(drop=True), df[mask].reset_index(drop=True)


@dataclass
class Generator:
    accounts_initial: pd.DataFrame
    accounts_withheld: pd.DataFrame
    seed: int = 42
    rates: FaultRates = field(default_factory=FaultRates)
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    unknown_account_rate: float = 0.03       # share of events addressed to a withheld account (if any exist)
    id_prefix: str = "T000"                  # change per run so ids never collide across producer runs

    def __post_init__(self):
        self.rng = random.Random(self.seed)
        self.known = self.accounts_initial["account_id"].tolist()
        self.unknown = self.accounts_withheld["account_id"].tolist()
        self._valid_pool: list[str] = []      # payloads of valid events, candidates for duplication
        self._n = 0
        self.counts: dict[str, int] = {}

    # ------------------------------------------------------------------ building blocks
    def _base(self, account: str) -> dict:
        r, now = self.rng, self.clock()
        ttype = r.choices(TRANSACTION_TYPES, weights=[40, 15, 10, 10, 25])[0]
        amount = round(min(r.lognormvariate(5.6, 1.0), 90_000), 2) if ttype != "DEPOSIT" else round(r.lognormvariate(6.8, 1.0), 2)
        return {"schema_version": 1, "transaction_id": f"{self.id_prefix}{self._n:09d}", "account_id": account,
                "amount": amount, "currency": r.choices(CURRENCIES, weights=[90, 5, 3, 2])[0], "transaction_type": ttype,
                "channel": r.choice(CHANNELS), "merchant": r.choice(MERCHANTS) if ttype in ("PURCHASE", "PAYMENT") else None,
                "event_time": (now - timedelta(milliseconds=r.randint(0, 1500))).isoformat(),
                "produced_at": now.isoformat()}

    def _emit(self, payload: str, label: str, key: str | None) -> Event:
        self.counts[label] = self.counts.get(label, 0) + 1
        ev = Event(payload, label, key, self._n)
        self._n += 1
        return ev

    # ------------------------------------------------------------------ one event
    def next_event(self) -> Event:
        r, R = self.rng, self.rates
        u = r.random()
        acc_unknown = bool(self.unknown) and r.random() < self.unknown_account_rate
        account = r.choice(self.known)          # faulty events always address a KNOWN account, so each carries exactly one reason
        d = self._base(account)
        cum = 0.0

        def hit(p: float) -> bool:
            nonlocal cum
            cum += p
            return u < cum

        if hit(R.malformed_json):
            return self._emit(json.dumps(d)[: r.randint(10, 60)], "malformed_json", None)          # truncated JSON
        if hit(R.poison):
            kind = r.choice(["garbage", "null", "array"])
            if kind == "garbage":
                return self._emit("".join(chr(r.randint(33, 126)) for _ in range(r.randint(8, 40))) + "\x00\x01", "malformed_json", None)
            return self._emit("null" if kind == "null" else "[1, 2, 3]", "payload_not_an_object", None)
        if hit(R.missing_field):
            del d["account_id"]
            return self._emit(json.dumps(d), "invalid_account_id", None)
        if hit(R.bad_amount):
            d["amount"] = r.choice(["R 1,250.50", "12O.00", "abc", "1.2.3", "NaN"])
            return self._emit(json.dumps(d), "unparseable_amount", account)
        if hit(R.negative_amount):
            d["amount"] = -abs(d["amount"])
            return self._emit(json.dumps(d), "non_positive_amount", account)
        if hit(R.bad_currency):
            d["currency"] = r.choice(["XYZ", "zar!", "RAND", ""])
            return self._emit(json.dumps(d), "unsupported_currency", account)
        if hit(R.future_timestamp):
            d["event_time"] = (self.clock() + timedelta(days=2)).isoformat()
            return self._emit(json.dumps(d), "event_time_in_future", account)
        if hit(R.bad_schema_version):
            d["schema_version"] = 3
            return self._emit(json.dumps(d), "unsupported_schema_version", account)
        if hit(R.duplicate) and self._valid_pool:
            return self._emit(r.choice(self._valid_pool), "duplicate", account)
        if acc_unknown:
            account = d["account_id"] = r.choice(self.unknown)
            return self._emit(json.dumps(d), "unknown_account", account)
        label = "valid"
        if hit(R.late):
            d["event_time"] = (self.clock() - timedelta(minutes=r.randint(30, 180))).isoformat()
            label = "valid_late"
        elif hit(R.schema_v2):
            d["schema_version"] = 2
            d["amount_minor"] = int(round(d.pop("amount") * 100))
            label = "valid_v2"
        payload = json.dumps(d)
        ev = self._emit(payload, label, account)
        if len(self._valid_pool) < 500:
            self._valid_pool.append(payload)
        else:
            self._valid_pool[r.randrange(500)] = payload
        return ev

    def stream(self, n: int | None = None) -> Iterator[Event]:
        i = 0
        while n is None or i < n:
            yield self.next_event()
            i += 1


def label_counts(events: list[Event]) -> dict[str, int]:
    out: dict[str, int] = {}
    for e in events:
        out[e.label] = out.get(e.label, 0) + 1
    return out
