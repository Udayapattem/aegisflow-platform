"""Unit tests for Delta retention guardrails, AQE Spark configs, and fail-fast DAG orchestration."""

import pytest

from aegisflow.batch.maintenance import validate_retention_hours
from aegisflow.batch.pipeline_dag import PipelineDAGRunner, PipelineStage
from aegisflow.streaming.spark_session import build_spark_conf_map
from aegisflow.streaming.storage import ObjectStorageConfig


def test_spark_conf_enables_aqe_and_delta_auto_optimize() -> None:
    """Verify Adaptive Query Execution and skew-join optimizations are enabled."""
    cfg = ObjectStorageConfig("http://localhost:9000", "k", "s", "b")
    conf = build_spark_conf_map(cfg)

    assert conf["spark.sql.adaptive.enabled"] == "true"
    assert conf["spark.sql.adaptive.coalescePartitions.enabled"] == "true"
    assert conf["spark.sql.adaptive.skewJoin.enabled"] == "true"
    assert conf["spark.databricks.delta.optimizeWrite.enabled"] == "true"


def test_validate_retention_hours_blocks_unsafe_vacuum() -> None:
    """VACUUM below 168h (7 days) must fail to protect Time Travel and active readers."""
    assert validate_retention_hours(168.0) == 168.0
    assert validate_retention_hours(336.0) == 336.0
    with pytest.raises(ValueError, match="Unsafe VACUUM retention"):
        validate_retention_hours(24.0)


def test_pipeline_dag_executes_in_order_and_halts_on_failure() -> None:
    """DAG runner must run stages sequentially and skip downstream stages after a failure."""
    executed: list[str] = []

    happy_runner = PipelineDAGRunner(
        [
            PipelineStage("step_1", lambda: executed.append("1")),
            PipelineStage("step_2", lambda: executed.append("2")),
        ]
    )
    happy_result = happy_runner.run()
    assert happy_result.succeeded is True
    assert executed == ["1", "2"]
    assert happy_result.skipped_stages == []

    def fail_stage() -> None:
        raise RuntimeError("Quality gate tripped!")

    executed.clear()
    failing_runner = PipelineDAGRunner(
        [
            PipelineStage("bronze", lambda: executed.append("bronze")),
            PipelineStage("quality_gate", fail_stage),
            PipelineStage("ai_publish", lambda: executed.append("ai_publish")),
        ]
    )
    fail_result = failing_runner.run()
    assert fail_result.succeeded is False
    assert executed == ["bronze"]
    assert fail_result.skipped_stages == ["ai_publish"]
    assert fail_result.outcomes[-1].error == "RuntimeError: Quality gate tripped!"
