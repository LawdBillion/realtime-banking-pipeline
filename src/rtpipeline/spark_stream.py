"""PySpark Structured Streaming job. Two streaming queries read the SAME source:

  Query A "ingest"   value (JSON text) -> foreachBatch -> Engine.process_batch
                     raw zone, validation against reference data, duplicate detection, late flagging, failed-event store,
                     warehouse sync and per-batch metrics. This is the authoritative path.
  Query B "windows"  parse -> event-time watermark -> dropDuplicatesWithinWatermark -> 1-minute tumbling windows
                     (count + value) -> foreachBatch -> stream.minute_volume. A stateful, OPERATIONAL view: it applies the
                     syntactic checks only (it does not join the account master or flag lateness), so its totals can be
                     higher than the validated table. The authoritative numbers always come from Query A's tables.

Sources (`--source`):
  files  directory of JSONL files, maxFilesPerTrigger=1 (one file == one micro-batch). Run and tested end to end during
         development, where no Kafka broker was available.
  kafka  `readStream.format("kafka")`; the only difference is the first lines of `_read_source`. Not run during
         development (no broker, and the spark-sql-kafka connector jar was not available). docker-compose runs it.

Triggers: `once=True` -> availableNow (drain what is there, then stop: scheduled/batch-style runs of the same code);
`once=False` -> processingTime micro-batches every `interval_s` seconds (continuous streaming).

Why foreachBatch + delta-rs rather than Spark's Delta writer: the delta-spark jars were not available in the development
environment. On Fabric/Databricks replace the `store.*` calls with `df.write.format("delta")` / MERGE.
"""

from __future__ import annotations

import logging
import uuid
from pathlib import Path

import pandas as pd

from rtpipeline import tables as T
from rtpipeline.config import Settings
from rtpipeline.constants import CHANNELS, CURRENCIES, TRANSACTION_TYPES
from rtpipeline.engine import Engine
from rtpipeline.validation import ACCOUNT_ID, TXN_ID

log = logging.getLogger(__name__)
# everything STRING: wrong types reach the validator and become failed events with reasons, rather than silent nulls
JSON_SCHEMA = ("schema_version STRING, transaction_id STRING, account_id STRING, amount STRING, amount_minor STRING, "
               "currency STRING, transaction_type STRING, channel STRING, merchant STRING, event_time STRING, produced_at STRING")


def build_spark(master: str = "local[2]", kafka: bool = False):
    import pyspark
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.master(master).appName("realtime-banking-pipeline").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
         .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC"))
    if kafka:   # Spark 4.x builds against Scala 2.13
        b = b.config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _read_source(spark, settings: Settings, source: str):
    from pyspark.sql import functions as F
    if source == "kafka":
        df = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", settings.kafka_bootstrap)
              .option("subscribe", settings.kafka_topic).option("startingOffsets", "earliest")
              .option("failOnDataLoss", "false").option("maxOffsetsPerTrigger", 50_000).load())
        return df.select(F.col("value").cast("string").alias("value"))
    settings.landing.mkdir(parents=True, exist_ok=True)
    return spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(str(settings.landing))


def _stream_id(checkpoint_root: Path) -> str:
    """Stable id of this stream, persisted next to its checkpoints, so batch keys survive restarts."""
    checkpoint_root.mkdir(parents=True, exist_ok=True)
    f = checkpoint_root / "stream_id"
    if not f.exists():
        f.write_text(uuid.uuid4().hex[:12])
    return f.read_text().strip()


def parsed_events(lines, settings: Settings):
    """Syntactic parse + pre-filter for Query B. Spark 4 runs in ANSI mode, where a plain cast()/to_timestamp() of
    'R 1,250.50' FAILS THE QUERY; try_cast/try_to_timestamp give NULL instead and the full validation (with reason
    codes) happens in Query A. Patterns and enums are imported from validation/constants so they cannot drift."""
    from pyspark.sql import functions as F
    df = (lines.select(F.from_json("value", JSON_SCHEMA).alias("j")).select("j.*")
          .withColumn("event_ts", F.try_to_timestamp(F.col("event_time")))
          .withColumn("amt", F.coalesce(F.expr("try_cast(amount AS DOUBLE)"), F.expr("try_cast(amount_minor AS DOUBLE) / 100"))))
    return df.filter(
        F.col("event_ts").isNotNull() & F.col("amt").isNotNull() & (F.col("amt") > 0)
        & (F.col("event_ts") < F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"))
        & (F.col("schema_version").isNull() | F.col("schema_version").isin("1", "2"))
        & F.trim(F.col("transaction_id")).rlike(TXN_ID.pattern)
        & F.upper(F.trim(F.col("account_id"))).rlike(ACCOUNT_ID.pattern)
        & F.upper(F.trim(F.col("currency"))).isin(*CURRENCIES)
        & F.upper(F.trim(F.col("transaction_type"))).isin(*TRANSACTION_TYPES)
        & F.upper(F.trim(F.col("channel"))).isin(*CHANNELS))


def run_stream(settings: Settings, source: str = "files", once: bool = True, interval_s: int = 10,
               master: str = "local[2]", engine: Engine | None = None, windows: bool = True) -> dict:
    from pyspark.sql import functions as F
    spark = build_spark(master, kafka=(source == "kafka"))
    engine = engine or Engine(settings)
    sid = _stream_id(settings.checkpoints)
    lines = _read_source(spark, settings, source)
    results: dict = {"batches": [], "windows_written": 0}

    def ingest(batch_df, batch_id: int) -> None:
        rows = batch_df.select("value").collect()
        if not rows:
            return
        st = engine.process_batch(pd.DataFrame({"payload": [r["value"] for r in rows]}), f"{sid}:{batch_id}", source=source)
        results["batches"].append(st)
        log.info("batch %s: in=%d valid=%d failed=%d dup=%d late=%d %.2fs", batch_id, st.rows_in, st.rows_valid,
                 st.rows_failed, st.rows_duplicate, st.rows_late, st.seconds)

    def write_windows(batch_df, batch_id: int) -> None:
        rows = batch_df.select(F.col("window.start").cast("long").alias("ws"), F.col("window.end").cast("long").alias("we"),
                               "txn_count", "total_amount").collect()
        if not rows:
            return
        df = pd.DataFrame([r.asDict() for r in rows])
        df["window_start"] = pd.to_datetime(df.pop("ws"), unit="s", utc=True)
        df["window_end"] = pd.to_datetime(df.pop("we"), unit="s", utc=True)
        df["total_amount"] = df["total_amount"].round(2)
        engine.store.upsert(T.MINUTE_VOLUME, df)
        if engine.warehouse is not None:
            try:
                engine.warehouse.upsert(T.MINUTE_VOLUME, df)
            except Exception:   # noqa: BLE001
                log.exception("warehouse sync of minute_volume failed")
        results["windows_written"] += len(df)

    trig = {"availableNow": True} if once else {"processingTime": f"{interval_s} seconds"}
    queries = [lines.writeStream.foreachBatch(ingest).option("checkpointLocation", str(settings.checkpoints / "ingest"))
               .trigger(**trig).start()]
    if windows:
        agg = (parsed_events(lines, settings).withWatermark("event_ts", f"{settings.allowed_lateness_min} minutes")
               .dropDuplicatesWithinWatermark(["transaction_id"])
               .groupBy(F.window("event_ts", "1 minute")).agg(F.count("*").alias("txn_count"), F.sum("amt").alias("total_amount")))
        queries.append(agg.writeStream.outputMode("update").foreachBatch(write_windows)
                       .option("checkpointLocation", str(settings.checkpoints / "windows")).trigger(**trig).start())
    try:
        if once:
            for q in queries:
                q.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()
    return results
