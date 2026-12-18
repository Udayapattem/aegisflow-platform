"""Unit tests for the read-only DuckDB dashboard data access layer."""

from datetime import UTC, datetime
from pathlib import Path

import duckdb

from aegisflow.serving.dashboard_queries import load_dashboard_snapshot


def test_dashboard_snapshot_handles_missing_db_gracefully(tmp_path: Path) -> None:
    """Missing DuckDB file must return db_ready=False without raising."""
    snapshot = load_dashboard_snapshot(db_path=tmp_path / "does_not_exist.duckdb")
    assert snapshot["db_ready"] is False
    assert snapshot["hub_scores"] == []
    assert snapshot["finops_summary"]["total_tokens"] == 0


def test_dashboard_snapshot_loads_gold_quality_and_finops_tables(tmp_path: Path) -> None:
    """Verify read-only queries extract hub scores, map points, quality runs, and FinOps."""
    db_path = tmp_path / "ui_test.duckdb"
    now = datetime(2026, 12, 18, 6, 0, tzinfo=UTC)

    with duckdb.connect(str(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE gold_hub_risk_scores AS
            SELECT 'CNSHA' AS hub_code, 'CN' AS country_code, 3 AS total_active_shipments,
                   2 AS exposed_shipments, 1 AS spatial_disruption_count,
                   1 AS cyber_advisory_count, 5 AS max_severity,
                   1500000.0 AS total_financial_risk_usd, 76.0 AS hub_risk_index;

            CREATE TABLE disruption_events AS
            SELECT 'usgs_earthquake' AS source, 'us1' AS event_id, 'seismic' AS category,
                   5 AS severity, 'Quake' AS title, 31.2 AS latitude, 121.4 AS longitude;
            """
        )
        conn.execute(
            """
            CREATE TABLE pipeline_quality_runs AS
            SELECT 'run-1' AS run_id, ?::TIMESTAMPTZ AS evaluated_at, 'min_rows' AS check_name,
                   'disruption_events' AS table_name, 'critical' AS severity, TRUE AS passed,
                   10.0 AS observed_value, '>=1' AS threshold_description, 'ok' AS detail;
            """,
            [now],
        )
        conn.execute(
            """
            CREATE TABLE ai_finops_ledger AS
            SELECT 'c1' AS call_id, ?::TIMESTAMPTZ AS called_at, 'gold_rag_rca' AS task_type,
                   'gemini-3.5-flash-lite' AS model, 200 AS input_tokens,
                   100 AS output_tokens, 300 AS total_tokens, 0.00031 AS estimated_cost_usd;
            """,
            [now],
        )

    snapshot = load_dashboard_snapshot(db_path=db_path)
    assert snapshot["db_ready"] is True
    assert snapshot["hub_scores"][0]["hub_code"] == "CNSHA"
    assert len(snapshot["map_points"]) == 1
    assert snapshot["quality_checks"][0]["passed"] is True
    assert snapshot["finops_summary"]["total_calls"] == 1
    assert snapshot["finops_summary"]["total_tokens"] == 300
