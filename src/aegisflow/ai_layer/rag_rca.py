"""Hybrid SQL-grounded RAG Root Cause Analysis engine over AegisFlow Gold marts."""

import json
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
from pydantic import BaseModel, Field

from aegisflow.ai_layer.finops import (
    GeminiStructuredGateway,
    StructuredLLMGateway,
    TokenBudgetGuard,
)


class RootCauseReport(BaseModel):
    """Structured executive Root Cause Analysis grounded strictly in Gold/Silver tables."""

    executive_summary: str = Field(max_length=800)
    root_causes: list[str] = Field(min_length=1, max_length=6)
    cited_hubs: list[str] = Field(default_factory=list)
    cited_identifiers: list[str] = Field(
        default_factory=list,
        description="Exact shipment_id, supplier_id, or cve_id strings cited from context.",
    )
    recommended_actions: list[str] = Field(min_length=1, max_length=5)


RCA_SYSTEM_PROMPT = (
    "You are AegisFlow's Principal Supply Chain Risk Officer. "
    "Answer the user's question using ONLY the verified Lakehouse JSON context provided. "
    "Cite exact hub codes, shipment IDs, CVE IDs, and USD numbers from the context. "
    "Never invent metrics or IDs not present in the context; state explicitly if exposure is 0. "
    "Keep each bullet concise (<= 25 words)."
)


def retrieve_grounded_context(
    question: str,
    *,
    db_path: Path = Path("data/aegisflow.duckdb"),
) -> dict[str, Any]:
    """Deterministically pull compact Gold + Silver + AI enrichment facts relevant to question."""
    q_upper = question.upper()
    known_hubs = ("CNSHA", "TWHUN", "SGSIN", "NLRTM", "USLAX", "EGSCN")
    focused_hubs = [h for h in known_hubs if h in q_upper]

    with duckdb.connect(str(db_path)) as conn:
        tables = {
            r[0]
            for r in conn.execute("SELECT table_name FROM information_schema.tables;").fetchall()
        }

        hub_scores: list[dict[str, Any]] = []
        if "gold_hub_risk_scores" in tables:
            where_clause = (
                f"WHERE hub_code IN ({','.join(repr(h) for h in focused_hubs)})"
                if focused_hubs
                else ""
            )
            rows = conn.execute(
                f"""
                SELECT hub_code, country_code, exposed_shipments,
                       total_financial_risk_usd, cyber_advisory_count, hub_risk_index
                FROM gold_hub_risk_scores
                {where_clause}
                ORDER BY hub_risk_index DESC, total_financial_risk_usd DESC
                LIMIT 6;
                """
            ).fetchall()
            hub_scores = [
                {
                    "hub_code": r[0],
                    "country": r[1],
                    "exposed_shipments": r[2],
                    "financial_risk_usd": r[3],
                    "cyber_advisories": r[4],
                    "hub_risk_index": r[5],
                }
                for r in rows
            ]

        ship_exposures: list[dict[str, Any]] = []
        if "gold_shipment_exposure" in tables:
            rows = conn.execute(
                """
                SELECT shipment_id, origin_hub, supplier_name, disruption_source,
                       disruption_severity, distance_km, financial_risk_usd, disruption_title
                FROM gold_shipment_exposure
                ORDER BY financial_risk_usd DESC
                LIMIT 8;
                """
            ).fetchall()
            ship_exposures = [
                {
                    "shipment_id": r[0],
                    "hub": r[1],
                    "supplier": r[2],
                    "source": r[3],
                    "severity": r[4],
                    "distance_km": r[5],
                    "financial_risk_usd": r[6],
                    "title": r[7][:120],
                }
                for r in rows
            ]

        cyber_exposures: list[dict[str, Any]] = []
        if "gold_cyber_exposure" in tables:
            rows = conn.execute(
                """
                SELECT supplier_id, supplier_name, hub_code, vendor_software, cve_id, severity
                FROM gold_cyber_exposure
                ORDER BY severity DESC
                LIMIT 6;
                """
            ).fetchall()
            cyber_exposures = [
                {
                    "supplier_id": r[0],
                    "supplier": r[1],
                    "hub": r[2],
                    "software": r[3],
                    "cve_id": r[4],
                    "severity": r[5],
                }
                for r in rows
            ]

        news_enrichments: list[dict[str, Any]] = []
        if "ai_event_enrichments" in tables:
            rows = conn.execute(
                """
                SELECT event_id, affected_hub_code, refined_severity, affected_region, rationale
                FROM ai_event_enrichments
                WHERE supply_chain_relevant = TRUE
                ORDER BY refined_severity DESC, classified_at DESC
                LIMIT 5;
                """
            ).fetchall()
            news_enrichments = [
                {
                    "event_id": r[0],
                    "hub": r[1],
                    "severity": r[2],
                    "region": r[3],
                    "rationale": r[4],
                }
                for r in rows
            ]

    return {
        "focused_hubs": focused_hubs or ["ALL"],
        "gold_hub_risk_scores": hub_scores,
        "top_shipment_exposures": ship_exposures,
        "cyber_supplier_exposures": cyber_exposures,
        "relevant_geopolitical_news": news_enrichments,
    }


def answer_root_cause_question(
    question: str,
    *,
    db_path: Path = Path("data/aegisflow.duckdb"),
    gateway: StructuredLLMGateway | None = None,
    budget_guard: TokenBudgetGuard | None = None,
) -> tuple[RootCauseReport, int]:
    """Generate a grounded Root Cause Analysis report using Gold tables and Gemini."""
    guard = budget_guard or TokenBudgetGuard(db_path=db_path)
    guard.assert_quality_gate_healthy()
    guard.assert_within_budget()

    context = retrieve_grounded_context(question, db_path=db_path)
    llm = gateway or GeminiStructuredGateway()
    context_json = json.dumps(
        context,
        indent=2,
        default=lambda o: float(o) if isinstance(o, Decimal) else str(o),
    )
    prompt = f"Question: {question}\n\nVerified Lakehouse Context:\n{context_json}"

    result = llm.generate_structured(
        system_instruction=RCA_SYSTEM_PROMPT,
        prompt=prompt,
        response_schema=RootCauseReport,
        max_output_tokens=2048,
    )
    report = result.parsed
    assert isinstance(report, RootCauseReport)

    guard.record_usage(
        task_type="gold_rag_rca",
        model=result.model,
        input_tokens=result.input_tokens,
        output_tokens=result.output_tokens,
    )
    return report, (result.input_tokens + result.output_tokens)


if __name__ == "__main__":
    user_q = (
        " ".join(sys.argv[1:])
        if len(sys.argv) > 1
        else "Which global hubs carry the highest supply chain risk right now and why?"
    )
    rca, tokens = answer_root_cause_question(user_q)
    print(f"\n[Gemini Grounded RCA | tokens={tokens}]")
    print(f"Summary: {rca.executive_summary}\n")
    print("Root Causes:")
    for rc in rca.root_causes:
        print(f"  - {rc}")
    print(f"\nCited Hubs: {rca.cited_hubs} | Cited IDs: {rca.cited_identifiers}")
    print("Recommended Actions:")
    for act in rca.recommended_actions:
        print(f"  * {act}")
