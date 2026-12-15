"""Unit tests for quality circuit breakers, JSON logging, and Prometheus registry export."""

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

from aegisflow.contracts.base import CanonicalDisruptionEvent, DisruptionCategory, EventSource
from aegisflow.observability.logging import JsonLogFormatter
from aegisflow.observability.metrics import publish_metrics
from aegisflow.quality.gates import DataQualityGateEngine
from aegisflow.serving.duckdb_store import DuckDBLandingStore


def _seed_healthy_db(db_path: Path, now: datetime) -> DuckDBLandingStore:
    store = DuckDBLandingStore(db_path=db_path)
    ev = CanonicalDisruptionEvent(
        event_id="us1",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.USGS_EARTHQUAKE, "us1", "1"
        ),
        source=EventSource.USGS_EARTHQUAKE,
        category=DisruptionCategory.SEISMIC,
        severity=4,
        title="Healthy quake",
        occurred_at=now - timedelta(minutes=10),
        ingested_at=now - timedelta(minutes=5),
    )
    store.upsert_events([ev])
    with duckdb.connect(str(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE gold_hub_risk_scores AS
            SELECT 'CNSHA' AS hub_code, 'CN' AS country_code,
                   55.0 AS hub_risk_index, 1200000.0 AS total_financial_risk_usd;
            """
        )
    return store


def test_quality_gates_pass_on_healthy_db_and_push_prometheus_metrics(tmp_path: Path) -> None:
    """All SLIs pass on fresh bounded data and export metrics to an isolated registry."""
    now = datetime(2026, 12, 4, 23, 0, tzinfo=UTC)
    db_path = tmp_path / "healthy.duckdb"
    _seed_healthy_db(db_path, now)

    engine = DataQualityGateEngine(db_path=db_path)
    report = engine.evaluate_all(max_staleness_minutes=60.0, max_dlq_ratio=0.15, now=now)

    assert report.passed is True
    assert report.failed_critical_count == 0
    assert len(report.checks) == 7

    pushed: dict[str, object] = {}

    def fake_push(gateway: str, job: str, registry: object) -> None:
        pushed["gateway"] = gateway
        pushed["job"] = job
        pushed["registry"] = registry

    registry = publish_metrics(
        db_path=db_path,
        quality_report=report,
        gateway_url="http://mock:9091",
        push_fn=fake_push,
    )
    assert pushed["job"] == "aegisflow_pipeline"
    risk_sample = registry.get_sample_value(
        "aegisflow_hub_risk_index", {"hub_code": "CNSHA", "country_code": "CN"}
    )
    assert risk_sample == 55.0


def test_quality_gates_trip_circuit_breaker_on_staleness_bounds_and_dlq_spike(
    tmp_path: Path,
) -> None:
    """Stale ingestion, >100 risk index, and >15% DLQ spike must fail CRITICAL gates."""
    now = datetime(2026, 12, 4, 23, 0, tzinfo=UTC)
    db_path = tmp_path / "broken.duckdb"
    store = DuckDBLandingStore(db_path=db_path)
    stale_ev = CanonicalDisruptionEvent(
        event_id="us_stale",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.USGS_EARTHQUAKE, "us_stale", "1"
        ),
        source=EventSource.USGS_EARTHQUAKE,
        category=DisruptionCategory.SEISMIC,
        severity=3,
        title="Old quake",
        occurred_at=now - timedelta(hours=10),
        ingested_at=now - timedelta(hours=8),
    )
    store.upsert_events([stale_ev])
    with duckdb.connect(str(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE gold_hub_risk_scores AS
            SELECT 'CNSHA' AS hub_code, 'CN' AS country_code,
                   150.0 AS hub_risk_index, 0.0 AS total_financial_risk_usd;
            """
        )
        conn.execute(
            """
            INSERT INTO dead_letter_events VALUES
            ('d1', '1.0.0', 'usgs_earthquake', ?, 'ValidationError', 'bad', '{}');
            """,
            [now],
        )

    report = DataQualityGateEngine(db_path=db_path).evaluate_all(
        max_staleness_minutes=60.0, max_dlq_ratio=0.15, now=now
    )
    failed_names = {c.check_name for c in report.checks if not c.passed}
    assert report.passed is False
    assert "disruption_events_freshness_minutes" in failed_names
    assert "gold_hub_risk_scores_hub_risk_index_bounds" in failed_names
    assert "dlq_drift_spike_ratio" in failed_names


def test_json_log_formatter_emits_valid_single_line_json() -> None:
    """Structured logger output must be single-line valid JSON with context."""
    formatter = JsonLogFormatter()
    record = logging.LogRecord(
        name="aegisflow.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="gate_evaluated",
        args=(),
        exc_info=None,
    )
    record.context = {"hub_code": "CNSHA", "passed": True}
    rendered = formatter.format(record)
    assert "\n" not in rendered
    parsed = json.loads(rendered)
    assert parsed["message"] == "gate_evaluated"
    assert parsed["context"]["hub_code"] == "CNSHA"
