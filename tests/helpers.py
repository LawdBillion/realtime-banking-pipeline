from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pandas as pd

from rtpipeline import tables as T
from rtpipeline.config import Settings
from rtpipeline.engine import Engine
from rtpipeline.generator import FaultRates, Generator, SimClock, make_accounts


def make_env(tmp_path, accounts=300, withheld=0.05, warehouse=None, dlq_sink=None, **kw):
    s = Settings(data_dir=tmp_path, **kw)
    eng = Engine(s, warehouse=warehouse, dlq_sink=dlq_sink)
    initial, late = make_accounts(accounts, 1, withheld)
    eng.store.overwrite(T.ACCOUNTS, initial)
    return s, eng, initial, late


def make_events(initial, late, n=2000, seed=7, rates=None, minutes_back=30):
    g = Generator(initial, late, seed=seed, rates=rates or FaultRates(),
                  clock=SimClock(datetime.now(UTC) - timedelta(minutes=minutes_back), 20))
    return list(g.stream(n))


def run_batches(eng, events, size=500, prefix="b"):
    out = []
    for i in range(0, len(events), size):
        out.append(eng.process_batch(pd.DataFrame({"payload": [e.payload for e in events[i:i + size]]}), f"{prefix}{i}"))
    return out
