# Banking transaction stream processing

A PySpark Structured Streaming job that validates transaction events, removes duplicates, and keeps failed events so
they can be retried or discarded. Results go to Delta Lake and PostgreSQL (SQLite locally).

All events are synthetic. The generator injects malformed JSON, bad amounts, duplicates, late events and unknown
accounts, and records what it injected.

**Kafka status:** producer and consumer code exist, but they have not been run against a broker. The demo and tests
use a directory of JSON files as the stream source.

## What happens to an event

1. It is written unchanged to a raw table.
2. It is validated: schema (two versions), amount, currency, timestamp, and whether the account exists.
3. A repeated `transaction_id` is counted as a duplicate. Late events are flagged and kept.
4. Valid events are written to Delta and upserted into PostgreSQL.
5. Failed events are stored with their payload and reason. An unknown account is retryable, because the account list
   may simply be behind. Everything else is parked until someone retries or discards it.

Writes are keyed by batch, so a micro-batch that Spark delivers twice ends in the same state. A second query produces
1-minute volume windows for the dashboard.

## Run it

Needs Java 17 or later.

```bash
pip install -e ".[dev]"
rtp demo --fresh          # 6,000 events, then a retry, reconciliation and HTML dashboard
rtp serve                 # http://127.0.0.1:8050
pytest
```

In the demo, 184 events fail because their accounts are missing. After the accounts are loaded, `rtp dlq retry`
resolves all 184. A batch recompute from the raw table then matches the streamed result.

## Limitations

- Each micro-batch is collected to the driver and processed with pandas, so validation does not scale out.
- Duplicate detection scans the ID column of all earlier transactions on each batch. Only matches are kept in memory.
- Delta is written with delta-rs, not Spark's Delta writer.
- Health thresholds are example values. The dashboard has no authentication.
- CI runs the tests. The Docker setup has not been run.
