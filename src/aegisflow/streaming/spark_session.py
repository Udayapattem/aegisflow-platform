"""Centralized SparkSession factory pre-wired for Delta Lake, Kafka, and RustFS S3A."""

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from aegisflow.streaming.storage import ObjectStorageConfig


def build_spark_conf_map(
    storage_config: ObjectStorageConfig,
    *,
    shuffle_partitions: int = 4,
) -> dict[str, str]:
    """Return deterministic Spark + Delta + AQE + RustFS S3A configuration key-value pairs."""
    ssl_enabled = "true" if storage_config.endpoint_url.startswith("https://") else "false"
    return {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.shuffle.partitions": str(shuffle_partitions),
        # Adaptive Query Execution (AQE) tunes shuffle partitions & join strategies at runtime
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        # Delta Lake Lakehouse optimizations
        "spark.databricks.delta.optimizeWrite.enabled": "true",
        "spark.databricks.delta.autoCompact.enabled": "true",
        # S3A object storage configuration for RustFS
        "spark.hadoop.fs.s3a.endpoint": storage_config.endpoint_url,
        "spark.hadoop.fs.s3a.access.key": storage_config.access_key,
        "spark.hadoop.fs.s3a.secret.key": storage_config.secret_key,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": ssl_enabled,
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
    }


def create_lakehouse_spark_session(
    app_name: str = "AegisFlow-Lakehouse",
    *,
    storage_config: ObjectStorageConfig | None = None,
    master: str = "local[*]",
    shuffle_partitions: int = 4,
) -> SparkSession:
    """Create a SparkSession with Delta Lake, Kafka Structured Streaming, and S3A JARs."""
    cfg = storage_config or ObjectStorageConfig.from_env()
    builder = SparkSession.builder.appName(app_name).master(master)

    for key, value in build_spark_conf_map(cfg, shuffle_partitions=shuffle_partitions).items():
        builder = builder.config(key, value)

    extra_packages = [
        f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}",
        "org.apache.hadoop:hadoop-aws:3.3.4",
    ]
    return configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()
