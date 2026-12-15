"""End-to-end Lakehouse DAG orchestrator unifying Ingestion, Streaming, Gold, Quality & Maintenance."""

import argparse
import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass

from aegisflow.batch.gold_job import run_gold_pipeline
from aegisflow.batch.maintenance import run_lakehouse_maintenance
from aegisflow.ingestion.runner import run_all_collectors
from aegisflow.observability.logging import get_structured_logger
from aegisflow.quality.runner import run_quality_and_observability
from aegisflow.serving.duckdb_store import DuckDBLandingStore
from aegisflow.streaming.bronze_job import run_bronze_stream
from aegisflow.streaming.publish_live import stream_live_snapshot
from aegisflow.streaming.silver_job import run_silver_stream
from aegisflow.streaming.spark_session import create_lakehouse_spark_session
from aegisflow.streaming.storage import ObjectStorageConfig


@dataclass(frozen=True)
class PipelineStage:
    """Named executable unit inside the AegisFlow pipeline DAG."""

    name: str
    fn: Callable[[], None]


@dataclass(frozen=True)
class StageOutcome:
    """Telemetry recorded for a single executed pipeline stage."""

    stage_name: str
    succeeded: bool
    duration_seconds: float
    error: str | None = None


@dataclass(frozen=True)
class PipelineRunSummary:
    """Overall DAG execution result with fail-fast stage tracking."""

    succeeded: bool
    outcomes: list[StageOutcome]
    skipped_stages: list[str]


class PipelineDAGRunner:
    """Executes pipeline stages sequentially with fail-fast halting and structured telemetry."""

    def __init__(self, stages: list[PipelineStage]) -> None:
        self.stages = stages
        self._logger = get_structured_logger("aegisflow.dag")

    def run(self) -> PipelineRunSummary:
        """Execute stages in order; stop immediately if any stage raises an exception."""
        outcomes: list[StageOutcome] = []

        for idx, stage in enumerate(self.stages):
            start = time.monotonic()
            self._logger.info(f"stage_started: {stage.name}")
            try:
                stage.fn()
                elapsed = round(time.monotonic() - start, 2)
                outcomes.append(StageOutcome(stage.name, succeeded=True, duration_seconds=elapsed))
                self._logger.info(
                    f"stage_completed: {stage.name}",
                    extra={"context": {"duration_seconds": elapsed}},
                )
            except Exception as exc:  # noqa: BLE001 (top-level DAG boundary logs and halts cleanly)
                elapsed = round(time.monotonic() - start, 2)
                outcomes.append(
                    StageOutcome(
                        stage.name,
                        succeeded=False,
                        duration_seconds=elapsed,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )
                self._logger.error(
                    f"stage_failed: {stage.name}",
                    extra={"context": {"error": str(exc), "duration_seconds": elapsed}},
                )
                skipped = [s.name for s in self.stages[idx + 1 :]]
                return PipelineRunSummary(
                    succeeded=False, outcomes=outcomes, skipped_stages=skipped
                )

        return PipelineRunSummary(succeeded=True, outcomes=outcomes, skipped_stages=[])


def execute_full_aegisflow_pipeline(*, with_maintenance: bool = False) -> PipelineRunSummary:
    """Run the full end-to-end AegisFlow Lakehouse DAG using a single shared SparkSession."""
    cfg = ObjectStorageConfig.from_env()
    spark = create_lakehouse_spark_session("AegisFlow-EndToEnd-DAG", storage_config=cfg)
    spark.sparkContext.setLogLevel("WARN")

    def stage_ingest_duckdb_and_redpanda() -> None:
        asyncio.run(run_all_collectors(store=DuckDBLandingStore()))
        asyncio.run(stream_live_snapshot())

    def stage_bronze() -> None:
        run_bronze_stream(spark, storage_config=cfg, continuous=False)

    def stage_silver() -> None:
        run_silver_stream(spark, storage_config=cfg, continuous=False)

    def stage_gold() -> None:
        run_gold_pipeline(spark, storage_config=cfg)

    def stage_quality() -> None:
        passed = run_quality_and_observability(push_metrics=True)
        if not passed:
            raise RuntimeError("CRITICAL Data Quality Gate failed; halting downstream alerts.")

    stages = [
        PipelineStage("1_ingest_apis_and_publish_kafka", stage_ingest_duckdb_and_redpanda),
        PipelineStage("2_spark_bronze_delta_stream", stage_bronze),
        PipelineStage("3_spark_silver_merge_h3", stage_silver),
        PipelineStage("4_spark_gold_marts_and_duckdb", stage_gold),
        PipelineStage("5_quality_gates_and_prometheus", stage_quality),
    ]
    if with_maintenance:
        stages.append(
            PipelineStage(
                "6_delta_optimize_zorder_vacuum",
                lambda: run_lakehouse_maintenance(spark, storage_config=cfg),
            )
        )

    try:
        return PipelineDAGRunner(stages).run()
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run full AegisFlow Lakehouse DAG end-to-end.")
    parser.add_argument(
        "--with-maintenance",
        action="store_true",
        help="Also run Delta OPTIMIZE, Z-ORDER, and VACUUM after quality gates pass.",
    )
    args = parser.parse_args()

    result = execute_full_aegisflow_pipeline(with_maintenance=args.with_maintenance)
    print(f"\nDAG Succeeded: {result.succeeded} | Skipped: {result.skipped_stages}")
    for o in result.outcomes:
        status = "OK" if o.succeeded else f"FAILED ({o.error})"
        print(f"  - {o.stage_name:<35} {o.duration_seconds:>6.2f}s | {status}")
    if not result.succeeded:
        raise SystemExit(1)
