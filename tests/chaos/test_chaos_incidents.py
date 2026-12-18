"""Chaos drills proving resilience under drift, late data, duplicates, and 50x bursts."""

import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aegisflow.ai_layer.finops import QualityGateBlockedAIError, TokenBudgetGuard
from aegisflow.contracts.base import CanonicalDisruptionEvent, DisruptionCategory, EventSource
from aegisflow.ingestion.usgs_collector import parse_usgs_feature_collection
from aegisflow.quality.gates import DataQualityGateEngine
from aegisflow.serving.duckdb_store import DuckDBLandingStore


def _local_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("AegisFlow-Chaos-Suite")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_chaos_1_breaking_schema_drift_trips_dlq_gate_and_blocks_ai(tmp_path: Path) -> None:
    """Upstream breaking schema drift must quarantine bad records and halt AI generation."""
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    epoch_ms = int(now.timestamp() * 1000)

    # Mix 1 valid quake + 2 breaking schema drift payloads (type change & swapped coords)
    drifted_feed = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": "us_valid_1",
                "properties": {
                    "mag": 5.1,
                    "place": "Near Tokyo",
                    "time": epoch_ms,
                    "updated": epoch_ms,
                    "status": "reviewed",
                    "type": "earthquake",
                    "url": "https://example.com/1",
                },
                "geometry": {"type": "Point", "coordinates": [139.7, 35.6, 20.0]},
            },
            {
                "type": "Feature",
                "id": "us_drift_type",
                "properties": {
                    "mag": "EXTREME_STRING_DRIFT",  # Breaking type change!
                    "time": epoch_ms,
                    "updated": epoch_ms,
                    "status": "reviewed",
                    "type": "earthquake",
                    "url": "https://example.com/2",
                },
                "geometry": {"type": "Point", "coordinates": [139.7, 35.6, 20.0]},
            },
            {
                "type": "Feature",
                "id": "us_drift_coords",
                "properties": {
                    "mag": 4.8,
                    "time": epoch_ms,
                    "updated": epoch_ms,
                    "status": "reviewed",
                    "type": "earthquake",
                    "url": "https://example.com/3",
                },
                "geometry": {"type": "Point", "coordinates": [35.6, 139.7, 20.0]},  # Swapped!
            },
        ],
    }

    batch = parse_usgs_feature_collection(drifted_feed)
    assert len(batch.valid_events) == 1
    assert len(batch.dead_letters) == 2  # Pipeline survived without crashing!

    db_path = tmp_path / "chaos_drift.duckdb"
    store = DuckDBLandingStore(db_path=db_path)
    store.upsert_events(batch.valid_events)
    store.write_dead_letters(batch.dead_letters)

    # DLQ ratio is 2/3 (66.7%) -> trips CRITICAL circuit breaker (> 15%)
    report = DataQualityGateEngine(db_path=db_path).evaluate_all(
        max_staleness_minutes=180.0, max_dlq_ratio=0.15, now=now
    )
    assert report.passed is False
    failed_checks = {c.check_name for c in report.checks if not c.passed}
    assert "dlq_drift_spike_ratio" in failed_checks

    # Quality failure must automatically block downstream Gemini AI calls
    guard = TokenBudgetGuard(db_path=db_path)
    try:
        guard.assert_quality_gate_healthy()
        raise AssertionError("Expected QualityGateBlockedAIError when DLQ gate failed.")
    except QualityGateBlockedAIError:
        pass


def test_chaos_2_spark_watermark_drops_late_data_and_deduplicates_replays(tmp_path: Path) -> None:
    """Spark 3h watermark drops 4.5h late arrivals and deduplicates replayed keys across batches."""
    spark = _local_spark()
    input_dir = tmp_path / "stream_in"
    ckpt_dir = tmp_path / "stream_ckpt"
    input_dir.mkdir(parents=True, exist_ok=True)
    emitted_ids: list[str] = []

    def collect_ids(batch_df: DataFrame, _batch_id: int) -> None:
        emitted_ids.extend(r["event_id"] for r in batch_df.select("event_id").collect())

    try:
        # Batch 1: Event A (12:00) and Event B (16:00) -> advances watermark to 16:00 - 3h = 13:00
        (input_dir / "batch_1.json").write_text(
            "\n".join(
                [
                    '{"event_id":"ev_a","dedupe_key":"k_a","event_ts":"2026-12-18T12:00:00Z"}',
                    '{"event_id":"ev_b","dedupe_key":"k_b","event_ts":"2026-12-18T16:00:00Z"}',
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        def run_stream_once() -> None:
            stream_df = (
                spark.readStream.schema("event_id STRING, dedupe_key STRING, event_ts STRING")
                .json(str(input_dir))
                .withColumn("ts", F.to_timestamp("event_ts"))
                .withWatermark("ts", "3 hours")
                .dropDuplicatesWithinWatermark(["dedupe_key"])
            )
            q = (
                stream_df.writeStream.foreachBatch(collect_ids)
                .option("checkpointLocation", str(ckpt_dir))
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()

        run_stream_once()
        assert sorted(emitted_ids) == ["ev_a", "ev_b"]

        # Batch 2: duplicate ev_b (dropped), too-late 11:30 ev_c (dropped), in-window 14:30 ev_d
        (input_dir / "batch_2.json").write_text(
            "\n".join(
                [
                    '{"event_id":"ev_b_dup","dedupe_key":"k_b","event_ts":"2026-12-18T16:00:00Z"}',
                    '{"event_id":"ev_c_late","dedupe_key":"k_c","event_ts":"2026-12-18T11:30:00Z"}',
                    '{"event_id":"ev_d_ok","dedupe_key":"k_d","event_ts":"2026-12-18T14:30:00Z"}',
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        emitted_ids.clear()
        run_stream_once()
        assert emitted_ids == ["ev_d_ok"]
    finally:
        spark.stop()


def test_chaos_3_and_4_duplicate_storm_and_50x_traffic_spike_throughput(tmp_path: Path) -> None:
    """Handle 1,500-event 50x spike with injected duplicates in < 3 seconds deterministically."""
    db_path = tmp_path / "chaos_spike.duckdb"
    store = DuckDBLandingStore(db_path=db_path)
    base_time = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)

    spike_events: list[CanonicalDisruptionEvent] = []
    for idx in range(1000):
        ev = CanonicalDisruptionEvent(
            event_id=f"spike_{idx}",
            idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
                EventSource.USGS_EARTHQUAKE, f"spike_{idx}", "1"
            ),
            source=EventSource.USGS_EARTHQUAKE,
            category=DisruptionCategory.SEISMIC,
            severity=(idx % 5) + 1,
            title=f"Synthetic Spike Event {idx}",
            occurred_at=base_time + timedelta(seconds=idx),
            latitude=35.0,
            longitude=140.0,
        )
        spike_events.append(ev)
        if idx < 500:
            spike_events.append(ev)  # Inject 500 intra-batch duplicates (1,500 total records)

    started = time.monotonic()
    upserted = store.upsert_events(spike_events)
    elapsed = time.monotonic() - started

    assert upserted == 1000  # 500 duplicates collapsed cleanly
    assert elapsed < 3.0
    summary = store.summarize_by_source()
    assert summary == [("usgs_earthquake", 1000, 5)]
