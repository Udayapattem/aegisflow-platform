"""Spark Structured Streaming Silver job: watermarking, H3 indexing, quarantine, and Delta MERGE."""

import argparse

import h3
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from aegisflow.streaming.spark_session import create_lakehouse_spark_session
from aegisflow.streaming.storage import ObjectStorageConfig, ensure_bucket_exists

CANONICAL_SILVER_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), True),
        StructField("event_id", StringType(), True),
        StructField("idempotency_key", StringType(), True),
        StructField("source", StringType(), True),
        StructField("category", StringType(), True),
        StructField("severity", IntegerType(), True),
        StructField("title", StringType(), True),
        StructField("occurred_at", StringType(), True),
        StructField("ingested_at", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("country_code", StringType(), True),
        StructField("attributes", StringType(), True),
    ]
)

QUARANTINE_TXN_APP_ID = "aegisflow_silver_quarantine_v1"
SILVER_WATERMARK_DELAY = "3 hours"


def compute_h3_cell(latitude: float | None, longitude: float | None, resolution: int) -> str | None:
    """Map WGS-84 (lat, lon) into an Uber H3 hexagonal cell ID; return None if absent/invalid."""
    if latitude is None or longitude is None:
        return None
    if not (-90.0 <= latitude <= 90.0) or not (-180.0 <= longitude <= 180.0):
        return None
    return h3.latlng_to_cell(latitude, longitude, resolution)


def enrich_silver_columns(bronze_df: DataFrame) -> DataFrame:
    """Parse full canonical JSON from Bronze and attach UTC timestamps + Uber H3 indices."""
    h3_res3_udf = F.udf(lambda lat, lon: compute_h3_cell(lat, lon, 3), StringType())
    h3_res5_udf = F.udf(lambda lat, lon: compute_h3_cell(lat, lon, 5), StringType())

    parsed = bronze_df.withColumn(
        "_full", F.from_json(F.col("raw_payload_json"), CANONICAL_SILVER_SCHEMA)
    )

    occurred_ts = F.to_timestamp(F.col("_full.occurred_at"))
    ingested_ts = F.to_timestamp(F.col("_full.ingested_at"))
    lat_col = F.col("_full.latitude")
    lon_col = F.col("_full.longitude")

    return parsed.select(
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("bronze_ingested_at"),
        F.col("raw_payload_json"),
        F.col("_full.schema_version").alias("schema_version"),
        F.col("_full.event_id").alias("event_id"),
        F.col("_full.idempotency_key").alias("idempotency_key"),
        F.col("_full.source").alias("source"),
        F.col("_full.category").alias("category"),
        F.col("_full.severity").alias("severity"),
        F.col("_full.title").alias("title"),
        occurred_ts.alias("occurred_at_ts"),
        ingested_ts.alias("producer_ingested_at_ts"),
        lat_col.alias("latitude"),
        lon_col.alias("longitude"),
        F.col("_full.country_code").alias("country_code"),
        F.coalesce(F.col("_full.attributes"), F.lit("{}")).alias("attributes_json"),
        h3_res3_udf(lat_col, lon_col).alias("h3_res3"),
        h3_res5_udf(lat_col, lon_col).alias("h3_res5"),
        F.to_date(occurred_ts).alias("event_date"),
        # Safe non-null streaming keys ensure corrupt records reach foreachBatch for quarantine
        F.coalesce(occurred_ts, F.col("bronze_ingested_at")).alias("_watermark_ts"),
        F.coalesce(
            F.col("_full.idempotency_key"),
            F.concat(
                F.lit("corrupt:"), F.col("kafka_partition"), F.lit(":"), F.col("kafka_offset")
            ),
        ).alias("_dedupe_key"),
    )


def split_valid_and_quarantine(enriched_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Separate contract-compliant Silver records from malformed/incomplete rows."""
    is_valid = (
        F.col("event_id").isNotNull()
        & F.col("idempotency_key").isNotNull()
        & F.col("source").isNotNull()
        & F.col("category").isNotNull()
        & F.col("severity").between(1, 5)
        & F.col("occurred_at_ts").isNotNull()
    )

    silver_cols = [
        "event_id",
        "idempotency_key",
        "schema_version",
        "source",
        "category",
        "severity",
        "title",
        "occurred_at_ts",
        "producer_ingested_at_ts",
        "bronze_ingested_at",
        "latitude",
        "longitude",
        "country_code",
        "h3_res3",
        "h3_res5",
        "attributes_json",
        "event_date",
        "kafka_partition",
        "kafka_offset",
    ]
    valid_df = enriched_df.filter(is_valid).select(*silver_cols)

    quarantine_df = (
        enriched_df.filter(~is_valid)
        .withColumn(
            "quarantine_reason",
            F.when(F.col("event_id").isNull(), F.lit("JSON parse failed or missing event_id"))
            .when(F.col("occurred_at_ts").isNull(), F.lit("Invalid or missing occurred_at UTC"))
            .otherwise(F.lit("Missing required Silver fields or out-of-range severity")),
        )
        .select(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "bronze_ingested_at",
            "quarantine_reason",
            "raw_payload_json",
            F.current_timestamp().alias("quarantined_at"),
        )
    )
    return valid_df, quarantine_df


def deduplicate_silver_batch(valid_df: DataFrame) -> DataFrame:
    """Keep only the newest revision per (source, event_id) so Delta MERGE never conflicts."""
    window = Window.partitionBy("source", "event_id").orderBy(
        F.col("occurred_at_ts").desc(),
        F.col("bronze_ingested_at").desc(),
        F.col("kafka_offset").desc(),
    )
    return (
        valid_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def write_silver_microbatch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    spark: SparkSession,
    silver_uri: str,
    quarantine_uri: str,
) -> None:
    """Persist quarantined rows idempotently and ACID-MERGE valid events into Silver Delta."""
    if batch_df.isEmpty():
        return

    # Drop internal streaming helper columns before splitting and caching
    cleaned_batch = batch_df.drop("_watermark_ts", "_dedupe_key").cache()
    try:
        valid_df, quarantine_df = split_valid_and_quarantine(cleaned_batch)

        if not quarantine_df.isEmpty():
            (
                quarantine_df.write.format("delta")
                .mode("append")
                .option("txnAppId", QUARANTINE_TXN_APP_ID)
                .option("txnVersion", str(batch_id))
                .save(quarantine_uri)
            )

        deduped_valid = deduplicate_silver_batch(valid_df)
        if deduped_valid.isEmpty():
            return

        if not DeltaTable.isDeltaTable(spark, silver_uri):
            (
                deduped_valid.write.format("delta")
                .mode("overwrite")
                .partitionBy("event_date", "category")
                .save(silver_uri)
            )
            return

        target = DeltaTable.forPath(spark, silver_uri)
        (
            target.alias("target")
            .merge(
                deduped_valid.alias("source"),
                "target.source = source.source AND target.event_id = source.event_id",
            )
            .whenMatchedUpdateAll(condition="source.idempotency_key != target.idempotency_key")
            .whenNotMatchedInsertAll()
            .execute()
        )
    finally:
        cleaned_batch.unpersist()


def run_silver_stream(
    spark: SparkSession,
    *,
    storage_config: ObjectStorageConfig | None = None,
    continuous: bool = False,
) -> None:
    """Stream Bronze Delta records into H3-enriched, deduplicated Silver Delta tables."""
    cfg = storage_config or ObjectStorageConfig.from_env()
    ensure_bucket_exists(cfg)

    bronze_stream = spark.readStream.format("delta").load(cfg.bronze_disruptions_uri())
    enriched_stream = enrich_silver_columns(bronze_stream)

    bounded_stream = enriched_stream.withWatermark(
        "_watermark_ts", SILVER_WATERMARK_DELAY
    ).dropDuplicatesWithinWatermark(["_dedupe_key"])

    silver_uri = cfg.silver_disruptions_uri()
    quarantine_uri = cfg.silver_quarantine_uri()

    writer = (
        bounded_stream.writeStream.foreachBatch(
            lambda df, bid: write_silver_microbatch(
                df,
                bid,
                spark=spark,
                silver_uri=silver_uri,
                quarantine_uri=quarantine_uri,
            )
        )
        .option("checkpointLocation", cfg.silver_checkpoint_uri())
        .outputMode("append")
    )

    query = (
        writer.trigger(processingTime="10 seconds").start()
        if continuous
        else writer.trigger(availableNow=True).start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AegisFlow Silver Structured Streaming + MERGE")
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Run continuously in 10s micro-batches instead of availableNow batch-drain mode.",
    )
    args = parser.parse_args()

    cfg = ObjectStorageConfig.from_env()
    spark_session = create_lakehouse_spark_session("AegisFlow-Silver-Stream", storage_config=cfg)
    spark_session.sparkContext.setLogLevel("WARN")
    try:
        run_silver_stream(spark_session, storage_config=cfg, continuous=args.continuous)
        silver_df = spark_session.read.format("delta").load(cfg.silver_disruptions_uri())
        print(f"Silver Delta '{cfg.silver_disruptions_uri()}' total rows: {silver_df.count()}")
        silver_df.groupBy("category", "source").count().orderBy("category", "source").show(
            truncate=False
        )
    finally:
        spark_session.stop()
