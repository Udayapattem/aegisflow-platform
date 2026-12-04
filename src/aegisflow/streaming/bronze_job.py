"""Spark Structured Streaming job ingesting Redpanda canonical topics into Bronze Delta Lake."""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from aegisflow.streaming.spark_session import create_lakehouse_spark_session
from aegisflow.streaming.storage import ObjectStorageConfig, ensure_bucket_exists
from aegisflow.streaming.topics import (
    CANONICAL_DISRUPTIONS_TOPIC,
    DEFAULT_BOOTSTRAP_SERVERS,
)

# Minimal routing header extracted for Bronze partitioning & fast indexing; full JSON stays intact.
BRONZE_ROUTING_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), True),
        StructField("event_id", StringType(), True),
        StructField("idempotency_key", StringType(), True),
        StructField("source", StringType(), True),
        StructField("category", StringType(), True),
        StructField("severity", IntegerType(), True),
        StructField("occurred_at", StringType(), True),
    ]
)


def transform_kafka_to_bronze(raw_kafka_df: DataFrame) -> DataFrame:
    """Enrich raw Kafka records with forensic metadata and safe routing columns."""
    with_raw = raw_kafka_df.select(
        F.col("topic").cast("string").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_payload_json"),
    )

    parsed = with_raw.withColumn(
        "_parsed", F.from_json(F.col("raw_payload_json"), BRONZE_ROUTING_SCHEMA)
    )

    return parsed.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "kafka_key",
        F.col("_parsed.schema_version").alias("schema_version"),
        F.col("_parsed.event_id").alias("event_id"),
        F.col("_parsed.idempotency_key").alias("idempotency_key"),
        F.coalesce(F.col("_parsed.source"), F.lit("unknown")).alias("source"),
        F.col("_parsed.category").alias("category"),
        F.col("_parsed.severity").alias("severity"),
        F.col("_parsed.occurred_at").alias("occurred_at_raw"),
        "raw_payload_json",
        F.current_timestamp().alias("bronze_ingested_at"),
        F.to_date(F.current_timestamp()).alias("ingested_date"),
    )


def run_bronze_stream(
    spark: SparkSession,
    *,
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS,
    topic: str = CANONICAL_DISRUPTIONS_TOPIC.name,
    storage_config: ObjectStorageConfig | None = None,
    continuous: bool = False,
) -> None:
    """Stream Kafka events into an ACID Bronze Delta table on RustFS S3."""
    cfg = storage_config or ObjectStorageConfig.from_env()
    ensure_bucket_exists(cfg)

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_df = transform_kafka_to_bronze(raw_stream)

    writer = (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", cfg.bronze_checkpoint_uri())
        .partitionBy("ingested_date", "source")
    )

    query = (
        writer.trigger(processingTime="10 seconds").start(cfg.bronze_disruptions_uri())
        if continuous
        else writer.trigger(availableNow=True).start(cfg.bronze_disruptions_uri())
    )
    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AegisFlow Bronze Spark Structured Streaming")
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Run continuously in 10s micro-batches instead of availableNow batch-drain mode.",
    )
    args = parser.parse_args()

    cfg = ObjectStorageConfig.from_env()
    spark_session = create_lakehouse_spark_session("AegisFlow-Bronze-Stream", storage_config=cfg)
    spark_session.sparkContext.setLogLevel("WARN")
    try:
        run_bronze_stream(spark_session, storage_config=cfg, continuous=args.continuous)
        bronze_count = spark_session.read.format("delta").load(cfg.bronze_disruptions_uri()).count()
        print(f"Bronze Delta table '{cfg.bronze_disruptions_uri()}' total rows: {bronze_count}")
    finally:
        spark_session.stop()
