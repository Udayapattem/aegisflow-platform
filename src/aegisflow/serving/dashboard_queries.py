"""Read-only DuckDB query layer powering the AegisFlow Streamlit Command Center."""

from pathlib import Path
from typing import Any

import duckdb

DEFAULT_DB_PATH = Path("data/aegisflow.duckdb")


def _connect_readonly(db_path: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(db_path), read_only=True)


def _fetch_dicts(
    conn: duckdb.DuckDBPyConnection,
    query: str,
    params: list[Any] | None = None,
) -> list[dict[str, Any]]:
    cursor = conn.execute(query, params or [])
    columns = [desc[0] for desc in (cursor.description or [])]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _existing_tables(conn: duckdb.DuckDBPyConnection) -> set[str]:
    rows = conn.execute("SELECT table_name FROM information_schema.tables;").fetchall()
    return {str(r[0]) for r in rows}


def load_dashboard_snapshot(db_path: Path = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Load all KPIs, risk marts, map coordinates, quality gates, and FinOps ledger safely."""
    empty: dict[str, Any] = {
        "db_ready": False,
        "hub_scores": [],
        "shipment_exposures": [],
        "cyber_exposures": [],
        "map_points": [],
        "quality_checks": [],
        "finops_summary": {"total_calls": 0, "total_tokens": 0, "total_cost_usd": 0.0},
        "finops_calls": [],
        "dlq_count": 0,
        "event_counts_by_source": [],
    }
    if not db_path.exists():
        return empty

    with _connect_readonly(db_path) as conn:
        tables = _existing_tables(conn)
        result = {**empty, "db_ready": True}

        if "gold_hub_risk_scores" in tables:
            result["hub_scores"] = _fetch_dicts(
                conn,
                """
                SELECT hub_code, country_code, total_active_shipments, exposed_shipments,
                       spatial_disruption_count, cyber_advisory_count, max_severity,
                       total_financial_risk_usd, hub_risk_index
                FROM gold_hub_risk_scores
                ORDER BY hub_risk_index DESC, total_financial_risk_usd DESC;
                """,
            )

        if "gold_shipment_exposure" in tables:
            result["shipment_exposures"] = _fetch_dicts(
                conn,
                """
                SELECT shipment_id, origin_hub, destination_hub, supplier_name,
                       cargo_value_usd, disruption_source, disruption_severity,
                       distance_km, sla_urgency_multiplier, financial_risk_usd, disruption_title
                FROM gold_shipment_exposure
                ORDER BY financial_risk_usd DESC
                LIMIT 50;
                """,
            )

        if "gold_cyber_exposure" in tables:
            result["cyber_exposures"] = _fetch_dicts(
                conn,
                """
                SELECT supplier_id, supplier_name, hub_code, vendor_software,
                       cve_id, severity, advisory_title
                FROM gold_cyber_exposure
                ORDER BY severity DESC, hub_code ASC;
                """,
            )

        if "disruption_events" in tables:
            result["event_counts_by_source"] = _fetch_dicts(
                conn,
                """
                SELECT source, COUNT(*) AS event_count, MAX(severity) AS max_severity
                FROM disruption_events
                GROUP BY source
                ORDER BY event_count DESC;
                """,
            )
            result["map_points"] = _fetch_dicts(
                conn,
                """
                SELECT latitude, longitude, source, category, severity, title
                FROM disruption_events
                WHERE latitude IS NOT NULL AND longitude IS NOT NULL
                LIMIT 300;
                """,
            )

        if "dead_letter_events" in tables:
            row = conn.execute("SELECT COUNT(*) FROM dead_letter_events;").fetchone()
            result["dlq_count"] = int(row[0]) if row else 0

        if "pipeline_quality_runs" in tables:
            result["quality_checks"] = _fetch_dicts(
                conn,
                """
                WITH latest AS (
                    SELECT run_id FROM pipeline_quality_runs
                    ORDER BY evaluated_at DESC LIMIT 1
                )
                SELECT p.check_name, p.table_name, p.severity, p.passed,
                       p.observed_value, p.threshold_description, p.detail,
                       CAST(p.evaluated_at AT TIME ZONE 'UTC' AS TIMESTAMP) AS evaluated_at
                FROM pipeline_quality_runs p
                JOIN latest l ON p.run_id = l.run_id
                ORDER BY p.passed ASC, p.check_name ASC;
                """,
            )

        if "ai_finops_ledger" in tables:
            summary_row = conn.execute(
                """
                SELECT COUNT(*), COALESCE(SUM(total_tokens), 0),
                       COALESCE(SUM(estimated_cost_usd), 0.0)
                FROM ai_finops_ledger;
                """
            ).fetchone()
            if summary_row:
                result["finops_summary"] = {
                    "total_calls": int(summary_row[0]),
                    "total_tokens": int(summary_row[1]),
                    "total_cost_usd": round(float(summary_row[2]), 6),
                }
            result["finops_calls"] = _fetch_dicts(
                conn,
                """
                SELECT CAST(called_at AT TIME ZONE 'UTC' AS TIMESTAMP) AS called_at,
                       task_type, model, input_tokens,
                       output_tokens, total_tokens, estimated_cost_usd
                FROM ai_finops_ledger
                ORDER BY called_at DESC
                LIMIT 20;
                """,
            )

    return result
