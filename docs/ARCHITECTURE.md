# Architecture notes

## Flow of one event
1. **Generator** (`generator.py`) emits JSON events (schema v1, or v2 with `amount_minor` in cents) with a seeded RNG, controllable rate and labelled fault injection. The label travels beside the stream (manifest), never inside it.
2. **Producer** (`producer.py`) publishes to Kafka keyed by `account_id` (per-account ordering within a partition; idempotent producer, `acks=all`) or to a landing directory (atomic rename, one file = one micro-batch).
3. **Spark Structured Streaming** (`spark_stream.py`) reads the topic. Query A passes each micro-batch to `Engine.process_batch`; Query B maintains 1-minute windows (watermark + `dropDuplicatesWithinWatermark`).
4. **Engine** (`engine.py`): raw zone → validate → dedupe → late flag → validated / failed zones → warehouse sync → metrics → state.
5. **Failed-event store** (`dlq.py`): every failure keeps payload + reasons + class; retry / park / discard / replay.
6. **Monitoring** (`monitoring/`): health checks over the metrics tables; dashboard + HTTP API.

## Decisions and why
| Decision | Reason | Trade-off |
|---|---|---|
| All JSON fields read as `STRING` in Spark | wrong types must reach the validator and become failed events with reasons, not silent NULLs | extra parsing in Python |
| `try_cast` / `try_to_timestamp` in Query B | Spark 4 ANSI mode fails the whole query on a malformed cast | Query B must re-implement syntactic checks; patterns/enums are imported from `validation`/`constants` so they cannot drift |
| One `process_batch` for Spark, replay and retry | no drift between the verified Spark path and the quick path | the Engine takes pandas frames (collect per micro-batch): fine at this scale, not at very large batches |
| Every zone write is replace-where on `batch_key` | Spark may re-deliver a batch after a crash; replay converges | requires `batch_key` to be stable across restarts (stream id persisted next to checkpoints) |
| Dedupe against validated history, "first delivery wins" | at-least-once delivery from Kafka and producer retries | O(n) read per batch (see README limitations) |
| `unknown_account` is RETRYABLE, everything else PERMANENT | a lagging reference table is the one failure that fixes itself | other failures need a producer fix or an explicit decision |
| Late events are flagged, never dropped | a bank cannot discard a transaction for being slow | downstream consumers must handle `is_late` |
| Warehouse sync is best-effort and flagged in metrics | a serving-DB outage must not stop ingestion | PostgreSQL can lag the lake; `rtp sync` backfills |
| Delta via delta-rs inside `foreachBatch` | the delta-spark jars were not available in the development environment | Spark's Delta writer would be the alternative |
| Health thresholds are config, freshness is opt-in | a stopped demo is not an outage; real SLAs differ | thresholds here are illustrative |

## Delivery semantics
Kafka offsets + Spark checkpoints → at-least-once into `foreachBatch`. Idempotent writes (replace-where per batch, upsert by key) and `transaction_id` de-duplication → effectively-once results. Output to PostgreSQL is idempotent upserts. The Kafka DLQ topic publisher is at-least-once (consumers must tolerate duplicates; messages are keyed by `transaction_id`, and `dlq_id` is in the body).

## Reprocessing
The raw zone is immutable and complete. After changing a rule or fixing reference data: `rtp reconcile` shows what the batch view would accept that streaming did not; `rtp dlq retry [--include-permanent --reasons X]` replays those events through the normal path.

