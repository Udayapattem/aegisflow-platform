"""Unit tests for Uber H3 indexing, Silver quarantine routing, and intra-batch deduplication."""

from datetime import UTC, datetime

from pyspark.sql import SparkSession

from aegisflow.streaming.silver_job import (
    compute_h3_cell,
    deduplicate_silver_batch,
    enrich_silver_columns,
    split_valid_and_quarantine,
)


def _local_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("AegisFlow-Silver-UnitTest")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def test_compute_h3_cell_handles_valid_null_and_out_of_bounds() -> None:
    """Valid coordinates return 15-char H3 hex index; cyber/invalid return None."""
    shanghai_res5 = compute_h3_cell(31.2304, 121.4737, 5)
    shanghai_res3 = compute_h3_cell(31.2304, 121.4737, 3)

    assert isinstance(shanghai_res5, str) and len(shanghai_res5) == 15
    assert isinstance(shanghai_res3, str) and shanghai_res3 != shanghai_res5
    assert compute_h3_cell(None, None, 5) is None
    assert compute_h3_cell(120.0, 30.0, 5) is None  # Invalid latitude


def test_silver_enrichment_splits_valid_h3_and_quarantines_corrupt_json() -> None:
    """Valid records get H3 cells; malformed JSON routes safely to quarantine."""
    spark = _local_spark()
    try:
        valid_json = (
            '{"schema_version":"1.0.0","event_id":"us1","idempotency_key":"' + ("a" * 64) + '",'
            '"source":"usgs_earthquake","category":"seismic","severity":4,'
            '"title":"Quake","occurred_at":"2026-12-04T12:00:00Z",'
            '"ingested_at":"2026-12-04T12:01:00Z","latitude":38.42,"longitude":141.35,'
            '"country_code":"JP","attributes":{"magnitude":6.1}}'
        )
        corrupt_json = "{not-valid-json"

        bronze_df = spark.createDataFrame(
            [
                ("t", 0, 1, datetime(2026, 12, 4, 12, 2, tzinfo=UTC), valid_json),
                ("t", 0, 2, datetime(2026, 12, 4, 12, 3, tzinfo=UTC), corrupt_json),
            ],
            schema="kafka_topic STRING, kafka_partition INT, kafka_offset LONG, "
            "bronze_ingested_at TIMESTAMP, raw_payload_json STRING",
        )

        enriched = enrich_silver_columns(bronze_df)
        valid_df, quarantine_df = split_valid_and_quarantine(enriched)

        valid_rows = valid_df.collect()
        quarantine_rows = quarantine_df.collect()

        assert len(valid_rows) == 1
        assert valid_rows[0]["h3_res5"] == compute_h3_cell(38.42, 141.35, 5)
        assert valid_rows[0]["h3_res3"] == compute_h3_cell(38.42, 141.35, 3)

        assert len(quarantine_rows) == 1
        assert quarantine_rows[0]["kafka_offset"] == 2
        assert "JSON parse failed" in quarantine_rows[0]["quarantine_reason"]
    finally:
        spark.stop()


def test_deduplicate_silver_batch_keeps_latest_revision_per_event() -> None:
    """Intra-batch deduplication prevents Delta MERGE multi-match cardinality errors."""
    spark = _local_spark()
    try:
        rows = [
            (
                "usgs_earthquake",
                "us7000x",
                "key_v1",
                datetime(2026, 12, 4, 10, 0, tzinfo=UTC),
                datetime(2026, 12, 4, 10, 1, tzinfo=UTC),
                1,
                3,
            ),
            (
                "usgs_earthquake",
                "us7000x",
                "key_v2",
                datetime(2026, 12, 4, 10, 5, tzinfo=UTC),
                datetime(2026, 12, 4, 10, 6, tzinfo=UTC),
                2,
                5,
            ),
        ]
        df = spark.createDataFrame(
            rows,
            schema="source STRING, event_id STRING, idempotency_key STRING, "
            "occurred_at_ts TIMESTAMP, bronze_ingested_at TIMESTAMP, "
            "kafka_offset LONG, severity INT",
        )
        deduped = deduplicate_silver_batch(df).collect()
        assert len(deduped) == 1
        assert deduped[0]["idempotency_key"] == "key_v2"
        assert deduped[0]["severity"] == 5
    finally:
        spark.stop()
