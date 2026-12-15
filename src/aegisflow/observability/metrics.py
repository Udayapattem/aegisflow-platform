"""Prometheus Pushgateway metrics publisher for AegisFlow SLIs and Gold risk telemetry."""

import os
from collections.abc import Callable
from pathlib import Path

import duckdb
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

from aegisflow.quality.gates import QualityReport

DEFAULT_PUSHGATEWAY_URL = "http://localhost:9091"


def build_metrics_registry(
    *,
    db_path: Path,
    quality_report: QualityReport | None = None,
) -> CollectorRegistry:
    """Populate a fresh isolated Prometheus CollectorRegistry from DuckDB and quality checks."""
    registry = CollectorRegistry()

    events_gauge = Gauge(
        "aegisflow_events_total",
        "Total valid canonical disruption events landed per upstream source",
        labelnames=["source"],
        registry=registry,
    )
    dlq_gauge = Gauge(
        "aegisflow_dlq_events_total",
        "Total quarantined dead-letter events per upstream source",
        labelnames=["source"],
        registry=registry,
    )
    hub_risk_gauge = Gauge(
        "aegisflow_hub_risk_index",
        "Composite 0-100 risk score per global supply-chain hub",
        labelnames=["hub_code", "country_code"],
        registry=registry,
    )
    hub_usd_gauge = Gauge(
        "aegisflow_hub_exposed_usd",
        "Total active shipment USD value exposed to disruptions per hub",
        labelnames=["hub_code"],
        registry=registry,
    )
    quality_gauge = Gauge(
        "aegisflow_quality_gate_passed",
        "1 if quality check passed, 0 if failed",
        labelnames=["check_name", "severity"],
        registry=registry,
    )
    last_push_gauge = Gauge(
        "aegisflow_pipeline_last_success_unixtime",
        "Unix timestamp of the latest observability export",
        registry=registry,
    )

    with duckdb.connect(str(db_path)) as conn:
        tables = {
            r[0]
            for r in conn.execute("SELECT table_name FROM information_schema.tables;").fetchall()
        }
        if "disruption_events" in tables:
            for source, count in conn.execute(
                "SELECT source, COUNT(*) FROM disruption_events GROUP BY source;"
            ).fetchall():
                events_gauge.labels(source=source).set(float(count))

        if "dead_letter_events" in tables:
            for source, count in conn.execute(
                "SELECT source, COUNT(*) FROM dead_letter_events GROUP BY source;"
            ).fetchall():
                dlq_gauge.labels(source=source).set(float(count))

        if "gold_hub_risk_scores" in tables:
            for hub_code, country_code, risk_idx, risk_usd in conn.execute(
                "SELECT hub_code, country_code, hub_risk_index, total_financial_risk_usd "
                "FROM gold_hub_risk_scores;"
            ).fetchall():
                hub_risk_gauge.labels(hub_code=hub_code, country_code=country_code).set(
                    float(risk_idx)
                )
                hub_usd_gauge.labels(hub_code=hub_code).set(float(risk_usd))

    if quality_report is not None:
        last_push_gauge.set(quality_report.evaluated_at.timestamp())
        for check in quality_report.checks:
            quality_gauge.labels(check_name=check.check_name, severity=check.severity.value).set(
                1.0 if check.passed else 0.0
            )

    return registry


def publish_metrics(
    *,
    db_path: Path = Path("data/aegisflow.duckdb"),
    quality_report: QualityReport | None = None,
    gateway_url: str | None = None,
    push_fn: Callable[..., None] = push_to_gateway,
) -> CollectorRegistry:
    """Build metrics registry and push to Prometheus Pushgateway."""
    target_gateway = gateway_url or os.getenv("AEGISFLOW_PUSHGATEWAY_URL", DEFAULT_PUSHGATEWAY_URL)
    registry = build_metrics_registry(db_path=db_path, quality_report=quality_report)
    push_fn(target_gateway, job="aegisflow_pipeline", registry=registry)
    return registry
