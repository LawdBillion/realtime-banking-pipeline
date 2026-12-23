"""Event validation + standardisation (pure Python, shared by the Spark job and the direct engine).

Supports two event schemas - this is schema EVOLUTION, handled explicitly rather than by crashing on drift:
  v1 (also assumed when `schema_version` is absent):  amount = decimal number or numeric string, e.g. 1250.5
  v2:                                                 amount_minor = integer cents, e.g. 125050
Any other `schema_version` is rejected as `unsupported_schema_version` (a producer is ahead of the consumer: park it,
do not guess).

Every failure produces machine-readable reason codes, a failure CLASS (RETRYABLE vs PERMANENT) and keeps the raw payload.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from rtpipeline.constants import CHANNELS, CURRENCIES, RETRYABLE_REASONS, SUPPORTED_SCHEMA_VERSIONS, TRANSACTION_TYPES

TXN_ID = re.compile(r"^[A-Za-z0-9_-]{6,64}$")
ACCOUNT_ID = re.compile(r"^A\d{7}$")
MAX_AMOUNT = Decimal("1000000")
MAX_AGE = timedelta(days=7)
FUTURE_TOLERANCE = timedelta(minutes=5)


@dataclass
class Result:
    clean: dict | None = None
    reasons: list[str] = field(default_factory=list)
    transaction_id: str | None = None
    produced_at: datetime | None = None

    @property
    def ok(self) -> bool:
        return self.clean is not None

    @property
    def error_class(self) -> str | None:
        if self.ok:
            return None
        return "RETRYABLE" if self.reasons and all(r in RETRYABLE_REASONS for r in self.reasons) else "PERMANENT"


def _s(v) -> str | None:
    if v is None or isinstance(v, (dict, list, bool)):
        return None
    t = str(v).strip()
    return t or None


def parse_ts(v) -> datetime | None:
    """ISO-8601 only; no offset means UTC. Anything else is rejected, not guessed."""
    t = _s(v)
    if t is None:
        return None
    try:
        dt = datetime.fromisoformat(t.replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _money(obj: dict, version: int) -> tuple[Decimal | None, str | None]:
    """-> (amount, reason)."""
    if version == 2:
        raw = obj.get("amount_minor")
        if raw is None or isinstance(raw, (bool, dict, list, float)) or _s(raw) is None:
            return None, "missing_amount"
        try:
            d = Decimal(int(str(raw).strip())) / 100
        except (ValueError, InvalidOperation):
            return None, "unparseable_amount"
    else:
        raw = obj.get("amount")
        if raw is None or isinstance(raw, (bool, dict, list)) or _s(raw) is None:
            return None, "missing_amount"
        try:
            d = Decimal(str(raw).strip())
            if not d.is_finite():
                raise InvalidOperation
        except (InvalidOperation, ValueError):
            return None, "unparseable_amount"
    d = d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)       # money: half-up, never banker's rounding
    if d <= 0:
        return None, "non_positive_amount"
    if d > MAX_AMOUNT:
        return None, "amount_out_of_range"
    return d, None


def validate_record(payload: str, now: datetime, accounts: dict[str, str] | None = None) -> Result:
    """Validate one raw payload. `accounts` = account master {account_id: customer_id}; None skips the reference check."""
    try:
        obj = json.loads(payload)
    except (TypeError, ValueError):
        return Result(reasons=["malformed_json"])
    if not isinstance(obj, dict):
        return Result(reasons=["payload_not_an_object"])

    res = Result(transaction_id=None, produced_at=parse_ts(obj.get("produced_at")))
    tid = _s(obj.get("transaction_id"))
    res.transaction_id = tid if tid and TXN_ID.match(tid) else None

    ver_raw = obj.get("schema_version", 1)
    try:
        ver = int(ver_raw) if not isinstance(ver_raw, (bool, float)) else -1
    except (TypeError, ValueError):
        ver = -1
    if ver not in SUPPORTED_SCHEMA_VERSIONS:
        res.reasons = ["unsupported_schema_version"]
        return res

    reasons: list[str] = []
    if res.transaction_id is None:
        reasons.append("invalid_transaction_id")
    acc = (_s(obj.get("account_id")) or "").upper() or None
    if acc is None or not ACCOUNT_ID.match(acc):
        reasons.append("invalid_account_id")
        acc = None
    amount, why = _money(obj, ver)
    if why:
        reasons.append(why)
    cur = (_s(obj.get("currency")) or "").upper()
    if cur not in CURRENCIES:
        reasons.append("unsupported_currency")
    ttype = (_s(obj.get("transaction_type")) or "").upper()
    if ttype not in TRANSACTION_TYPES:
        reasons.append("unknown_transaction_type")
    channel = (_s(obj.get("channel")) or "").upper()
    if channel not in CHANNELS:
        reasons.append("unknown_channel")
    et = parse_ts(obj.get("event_time"))
    if et is None:
        reasons.append("invalid_event_time")
    elif et > now + FUTURE_TOLERANCE:
        reasons.append("event_time_in_future")
    elif et < now - MAX_AGE:
        reasons.append("event_time_too_old")

    customer = None
    if acc is not None and accounts is not None:
        customer = accounts.get(acc)
        if customer is None:
            reasons.append("unknown_account")      # RETRYABLE: the account master may simply not have caught up
    if reasons:
        res.reasons = reasons
        return res

    merchant = _s(obj.get("merchant"))
    res.clean = {"transaction_id": res.transaction_id, "account_id": acc, "customer_id": customer,
                 "amount": float(amount), "currency": cur, "transaction_type": ttype, "channel": channel,
                 "merchant": merchant.title() if merchant else None, "event_time": et,
                 "produced_at": res.produced_at, "schema_version": ver}
    return res
