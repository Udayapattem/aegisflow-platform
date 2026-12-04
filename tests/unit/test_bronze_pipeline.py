"""Unit tests for RustFS S3 storage provisioning, Spark S3A config, and Bronze transforms."""

from datetime import UTC, datetime

import pytest
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession

from aegisflow.streaming.bronze_job import transform_kafka_to_bronze
from aegisflow.streaming.spark_session import build_spark_conf_map
from aegisflow.streaming.storage import ObjectStorageConfig, ensure_bucket_exists


class _FakeS3Client:
    def __init__(self) -> None:
        self.buckets: set[str] = set()

    def head_bucket(self, Bucket: str) -> dict:  # noqa: N803 (boto3 API signature)
        if Bucket not in self.buckets:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket")
        return {}

    def create_bucket(self, Bucket: str) -> dict:  # noqa: N803 (boto3 API signature)
        self.buckets.add(Bucket)
        return {}


def test_ensure_bucket_exists_is_idempotent() -> None:
    """First call creates missing bucket; second call is a safe no-op."""
    fake_s3 = _FakeS3Client()
    cfg = ObjectStorageConfig(
        endpoint_url="http://localhost:9000",
        access_key="k",
        secret_key="s",
        bucket_name="aegisflow-test",
    )

    assert ensure_bucket_exists(cfg, s3_client=fake_s3) is True
    assert ensure_bucket_exists(cfg, s3_client=fake_s3) is False
    assert cfg.bronze_disruptions_uri() == "s3a://aegisflow-test/bronze/disruptions"


def test_spark_conf_map_sets_path_style_and_simple_credentials() -> None:
    """Verify critical S3A settings required for non-AWS RustFS object storage."""
    cfg = ObjectStorageConfig(
        endpoint_url="http://localhost:9000",
        access_key="dev_key",
        secret_key="dev_secret",
        bucket_name="aegisflow-lakehouse",
    )
    conf = build_spark_conf_map(cfg, shuffle_partitions=4)

    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert conf["spark.hadoop.fs.s3a.aws.credentials.provider"].endswith(
        "SimpleAWSCredentialsProvider"
    )
    assert conf["spark.sql.shuffle.partitions"] == "4"


def test_transform_kafka_to_bronze_preserves_valid_and_corrupted_json() -> None:
    """Bronze transformation must keep raw JSON for both valid and malformed records."""
    spark = (
        SparkSession.builder.appName("AegisFlow-Bronze-UnitTest")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        valid_json = (
            '{"schema_version":"1.0.0","event_id":"us1","idempotency_key":"abc",'
            '"source":"usgs_earthquake","category":"seismic","severity":4,'
            '"occurred_at":"2026-12-04T12:00:00Z"}'
        )
        broken_json = "{corrupted-not-valid-json"

        rows = [
            (
                "aegisflow.disruptions.canonical.v1",
                0,
                10,
                datetime(2026, 12, 4, 12, 1, tzinfo=UTC),
                b"usgs_earthquake:us1",
                valid_json.encode("utf-8"),
            ),
            (
                "aegisflow.disruptions.canonical.v1",
                0,
                11,
                datetime(2026, 12, 4, 12, 2, tzinfo=UTC),
                b"broken:1",
                broken_json.encode("utf-8"),
            ),
        ]
        raw_df = spark.createDataFrame(
            rows,
            schema="topic STRING, partition INT, offset LONG, timestamp TIMESTAMP, "
            "key BINARY, value BINARY",
        )

        bronze_rows = transform_kafka_to_bronze(raw_df).orderBy("kafka_offset").collect()
        assert len(bronze_rows) == 2

        assert bronze_rows[0]["source"] == "usgs_earthquake"
        assert bronze_rows[0]["severity"] == 4
        assert bronze_rows[0]["raw_payload_json"] == valid_json

        # Corrupted JSON falls back cleanly to source='unknown' without dropping the record
        assert bronze_rows[1]["source"] == "unknown"
        assert bronze_rows[1]["event_id"] is None
        assert bronze_rows[1]["raw_payload_json"] == broken_json
    finally:
        spark.stop()


@pytest.mark.parametrize(
    "endpoint,expected_ssl",
    [("http://localhost:9000", "false"), ("https://s3.us-east-1.amazonaws.com", "true")],
)
def test_ssl_flag_tracks_endpoint_scheme(endpoint: str, expected_ssl: str) -> None:
    cfg = ObjectStorageConfig(endpoint, "k", "s", "b")
    assert build_spark_conf_map(cfg)["spark.hadoop.fs.s3a.connection.ssl.enabled"] == expected_ssl
