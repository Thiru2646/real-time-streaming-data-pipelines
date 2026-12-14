"""Production design: Kafka → Spark Structured Streaming → Delta Lake.

IMPORTANT — DESIGN, NOT A DEPLOYED CLUSTER
------------------------------------------
This file is the production architecture expressed as code. It shows how
the semantics implemented and unit-tested in ``stream_processor.py``
(validation + dead-letter queue, exactly-once deduplication, event-time
windows, watermarking) map onto Apache Kafka and Apache Spark Structured
Streaming on AWS. It is **not** a running production deployment: no Kafka
cluster, Spark cluster, or cloud account is attached to this project, and
the demo data elsewhere in the repository is simulated.

Production data flow
--------------------
    IoT gateways ─┐
    Web/app SDKs ─┼─► Kafka topics ─► Spark Structured Streaming ─┬─► Delta Lake (bronze/silver/gold)
    Payment APIs ─┘   (schema registry,   (validate, dedupe,       ├─► Snowflake (BI serving)
                       exactly-once        window, aggregate)      ├─► Dead-letter topic
                       producers)                                  └─► Metrics/alerts (observability)

    Airflow orchestrates batch backfills, dbt transformations on the gold
    layer, and data-quality checks; Terraform/CDK provisions the AWS
    infrastructure (MSK for Kafka, EMR/EKS for Spark, S3 for Delta Lake).

Running this file requires a Spark installation with the Kafka connector;
it is structured so the transformation logic can be reviewed and adapted
without one.
"""

from __future__ import annotations

# PySpark imports are guarded so the module can be read/imported in
# environments without Spark (e.g. the unit-test runner). In production,
# spark-submit provides pyspark on the classpath.
try:  # pragma: no cover - exercised only on a real Spark cluster
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        StringType,
        StructField,
        StructType,
    )
except ImportError:  # pragma: no cover
    SparkSession = None  # type: ignore[assignment]

# ---------------------------------------------------------------------------
# Configuration (in production these come from environment / secret manager)
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = "kafka-brokers.internal:9092"  # e.g. AWS MSK
INPUT_TOPICS = "iot-sensors,clickstream,transactions"
DEAD_LETTER_TOPIC = "events-dead-letter"
DELTA_GOLD_PATH = "s3://data-lake/gold/windowed_aggregates"
CHECKPOINT_PATH = "s3://data-lake/checkpoints/streaming-pipelines"

WINDOW_DURATION = "1 minute"        # tumbling event-time windows
WATERMARK_DELAY = "2 minutes"       # allowed lateness (see stream_processor)
TRIGGER_INTERVAL = "10 seconds"     # micro-batch cadence


def event_schema():
    """Schema enforced on every event — the schema-registry contract.

    Mirrors the envelope validated in ``data_quality.py``. In production
    this schema is registered in the schema registry and producers are
    rejected at publish time if they violate it; the checks here are the
    second line of defence.
    """
    return StructType(
        [
            StructField("event_id", StringType(), nullable=False),
            StructField("event_type", StringType(), nullable=False),
            StructField("source_id", StringType(), nullable=False),
            StructField("event_time", DoubleType(), nullable=False),
            StructField("ingest_time", DoubleType(), nullable=False),
            StructField(
                "payload",
                StructType(
                    [
                        StructField("temperature_c", DoubleType()),
                        StructField("humidity_pct", DoubleType()),
                        StructField("vibration_mm_s", DoubleType()),
                        StructField("action", StringType()),
                        StructField("page", StringType()),
                        StructField("amount", DoubleType()),
                        StructField("amount_gbp", DoubleType()),
                        StructField("currency", StringType()),
                    ]
                ),
            ),
        ]
    )


def build_pipeline(spark):  # pragma: no cover - requires a Spark cluster
    """Build the Structured Streaming query (design reference).

    Steps mirror ``StreamProcessor.process`` exactly:
    1. parse + schema-validate, diverting bad records to the DLQ topic;
    2. deduplicate on event_id within the watermark (exactly-once);
    3. event-time tumbling windows with watermark for late data;
    4. aggregate and write to Delta Lake with checkpointing so the query
       can restart without losing or double-counting data.
    """
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPICS)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), event_schema()).alias("e"),
        F.col("value").cast("string").alias("raw_value"),
    )

    # 1. Validation split: valid events continue; invalid ones go to the
    #    dead-letter topic with their raw payload for inspection/replay.
    is_valid = (
        F.col("e.event_id").isNotNull()
        & F.col("e.event_type").isin("iot_sensor", "clickstream", "transaction")
        & (
            (F.col("e.event_type") != "iot_sensor")
            | F.col("e.payload.temperature_c").between(-40.0, 60.0)
        )
        & (
            (F.col("e.event_type") != "transaction")
            | (F.col("e.payload.amount") >= 0)
        )
    )
    valid = parsed.filter(is_valid).select("e.*")
    invalid = parsed.filter(~is_valid)

    dead_letter_query = (
        invalid.select(F.col("raw_value").alias("value"))
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", DEAD_LETTER_TOPIC)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/dlq")
        .start()
    )

    # 2 + 3. Watermark, deduplication and event-time windows.
    windowed = (
        valid.withColumn("event_ts", F.to_timestamp(F.col("event_time")))
        .withWatermark("event_ts", WATERMARK_DELAY)
        .dropDuplicatesWithinWatermark(["event_id"])  # exactly-once
        .groupBy(
            F.window(F.col("event_ts"), WINDOW_DURATION),
            F.col("event_type"),
        )
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("source_id").alias("unique_sources"),
            F.avg("payload.temperature_c").alias("avg_temperature_c"),
            F.avg("payload.humidity_pct").alias("avg_humidity_pct"),
            F.max("payload.vibration_mm_s").alias("max_vibration_mm_s"),
            F.sum(
                F.when(F.col("payload.action") == "purchase", 1).otherwise(0)
            ).alias("purchases"),
            F.sum("payload.amount_gbp").alias("purchase_revenue_gbp"),
            F.sum("payload.amount").alias("transaction_total"),
        )
    )

    # 4. Serve: Delta Lake gold table (dashboards/BI read from here or from
    #    the Snowflake copy loaded by Airflow + dbt).
    gold_query = (
        windowed.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/gold")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start(DELTA_GOLD_PATH)
    )
    return dead_letter_query, gold_query


def main() -> None:  # pragma: no cover - requires a Spark cluster
    if SparkSession is None:
        raise SystemExit(
            "PySpark is not installed. This module is the production design "
            "reference; run it with spark-submit on a Spark cluster with "
            "the Kafka and Delta Lake connectors."
        )
    spark = (
        SparkSession.builder.appName("real-time-streaming-data-pipelines")
        .config("spark.sql.shuffle.partitions", "64")
        .getOrCreate()
    )
    queries = build_pipeline(spark)
    for query in queries:
        query.awaitTermination()


if __name__ == "__main__":
    main()
