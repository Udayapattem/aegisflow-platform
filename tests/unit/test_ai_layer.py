"""Offline tests for FinOps token caps, quality gates, GDELT caching, and grounded RAG RCA."""

from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from pydantic import BaseModel

from aegisflow.ai_layer.classifier import (
    GeopoliticalRiskAssessment,
    classify_uncached_gdelt_events,
)
from aegisflow.ai_layer.finops import (
    LLMCallResult,
    QualityGateBlockedAIError,
    TokenBudgetExceededError,
    TokenBudgetGuard,
)
from aegisflow.ai_layer.rag_rca import RootCauseReport, answer_root_cause_question
from aegisflow.contracts.base import CanonicalDisruptionEvent, DisruptionCategory, EventSource
from aegisflow.serving.duckdb_store import DuckDBLandingStore


class _FakeLLMGateway:
    """Deterministic offline LLM double counting invocations."""

    def __init__(self, response_obj: BaseModel) -> None:
        self.calls = 0
        self.last_prompt = ""
        self._response = response_obj

    def generate_structured(
        self,
        *,
        system_instruction: str,
        prompt: str,
        response_schema: type[BaseModel],
        max_output_tokens: int = 600,
    ) -> LLMCallResult:
        self.calls += 1
        self.last_prompt = prompt
        return LLMCallResult(
            parsed=self._response,
            model="fake-gemini-3.5-flash-lite",
            input_tokens=120,
            output_tokens=40,
        )


def test_finops_budget_guard_trips_circuit_breaker_and_blocks_bad_quality(tmp_path: Path) -> None:
    """Daily token cap and CRITICAL quality gate failures must halt LLM execution."""
    db_path = tmp_path / "finops.duckdb"
    guard = TokenBudgetGuard(db_path=db_path, daily_token_cap=200)
    now = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)

    assert guard.assert_within_budget(now=now) == 200
    guard.record_usage(
        task_type="test",
        model="gemini-3.5-flash-lite",
        input_tokens=150,
        output_tokens=60,
        called_at=now,
    )
    with pytest.raises(TokenBudgetExceededError):
        guard.assert_within_budget(now=now)

    with duckdb.connect(str(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE pipeline_quality_runs (
                run_id VARCHAR, evaluated_at TIMESTAMPTZ, check_name VARCHAR,
                table_name VARCHAR, severity VARCHAR, passed BOOLEAN,
                observed_value DOUBLE, threshold_description VARCHAR, detail VARCHAR
            );
            INSERT INTO pipeline_quality_runs VALUES
            ('r1', ?, 'freshness', 'disruption_events', 'critical', FALSE, 999.0, '<=180', 'stale');
            """,
            [now],
        )

    with pytest.raises(QualityGateBlockedAIError):
        guard.assert_quality_gate_healthy()


def test_classifier_caches_enriched_gdelt_articles_and_skips_reprocessing(tmp_path: Path) -> None:
    """Second run on identical GDELT articles must skip LLM calls completely (0 tokens)."""
    db_path = tmp_path / "gdelt_ai.duckdb"
    store = DuckDBLandingStore(db_path=db_path)
    ev = CanonicalDisruptionEvent(
        event_id="gdelt_abc123",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.GDELT_NEWS, "gdelt_abc123", "1"
        ),
        source=EventSource.GDELT_NEWS,
        category=DisruptionCategory.GEOPOLITICAL,
        severity=4,
        title="Port strike halts container cranes in Rotterdam",
        occurred_at=datetime(2026, 12, 18, 8, 0, tzinfo=UTC),
    )
    store.upsert_events([ev])

    fake_llm = _FakeLLMGateway(
        GeopoliticalRiskAssessment(
            supply_chain_relevant=True,
            affected_hub_code="NLRTM",
            refined_severity=4,
            affected_region="Western Europe",
            rationale="Port strike directly blocks Rotterdam container throughput.",
        )
    )

    first = classify_uncached_gdelt_events(db_path=db_path, gateway=fake_llm)
    assert first.newly_classified == 1
    assert first.total_tokens_used == 160
    assert fake_llm.calls == 1

    second = classify_uncached_gdelt_events(db_path=db_path, gateway=fake_llm)
    assert second.newly_classified == 0
    assert second.total_tokens_used == 0
    assert fake_llm.calls == 1  # Strictly cached!


def test_rag_rca_grounds_prompt_in_gold_duckdb_tables(tmp_path: Path) -> None:
    """RAG retriever must pull Gold exposure metrics into the prompt context before calling LLM."""
    db_path = tmp_path / "rag.duckdb"
    with duckdb.connect(str(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE gold_hub_risk_scores AS
            SELECT 'CNSHA' AS hub_code, 'CN' AS country_code, 2 AS exposed_shipments,
                   1800000.0 AS total_financial_risk_usd, 1 AS cyber_advisory_count,
                   72.5 AS hub_risk_index;
            CREATE TABLE gold_shipment_exposure AS
            SELECT 'SHP-1001' AS shipment_id, 'CNSHA' AS origin_hub,
                   'Yangtze Semi' AS supplier_name,
                   'usgs_earthquake' AS disruption_source, 5 AS disruption_severity,
                   24.5 AS distance_km, 1800000.0 AS financial_risk_usd,
                   'Major Quake' AS disruption_title;
            """
        )

    fake_rca = RootCauseReport(
        executive_summary="CNSHA risk is elevated at 72.5 due to seismic exposure on SHP-1001.",
        root_causes=["Magnitude 5 severity earthquake 24.5km from SHP-1001 ($1.8M cargo)."],
        cited_hubs=["CNSHA"],
        cited_identifiers=["SHP-1001"],
        recommended_actions=["Reroute SHP-1001 via SGSIN buffer inventory."],
    )
    fake_llm = _FakeLLMGateway(fake_rca)

    report, tokens = answer_root_cause_question(
        "Why is CNSHA risk high?", db_path=db_path, gateway=fake_llm
    )
    assert tokens == 160
    assert "SHP-1001" in fake_llm.last_prompt
    assert "1800000.0" in fake_llm.last_prompt
    assert report.cited_hubs == ["CNSHA"]
