"""FinOps-cached Gemini structured classifier enriching unstructured GDELT news events."""

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import duckdb
from pydantic import BaseModel, Field

from aegisflow.ai_layer.finops import (
    GeminiStructuredGateway,
    StructuredLLMGateway,
    TokenBudgetGuard,
)

HubCodeOrNone = Literal["CNSHA", "TWHUN", "SGSIN", "NLRTM", "USLAX", "EGSCN", "NONE"]


class GeopoliticalRiskAssessment(BaseModel):
    """Constrained JSON schema returned by Gemini for each GDELT headline."""

    supply_chain_relevant: bool = Field(
        description="True only if the event directly impacts freight, ports, factories, or trade."
    )
    affected_hub_code: HubCodeOrNone = Field(
        description="Closest impacted hub code (CNSHA, TWHUN, SGSIN, NLRTM, USLAX, EGSCN) or NONE."
    )
    refined_severity: int = Field(ge=1, le=5, description="1=Noise, 5=Critical global disruption.")
    affected_region: str = Field(max_length=120)
    rationale: str = Field(max_length=280)


@dataclass(frozen=True)
class ClassificationBatchSummary:
    """Operational telemetry returned after classifying GDELT events."""

    newly_classified: int
    skipped_cached: int
    total_tokens_used: int


SYSTEM_PROMPT = (
    "You are a principal global supply-chain risk analyst. "
    "Classify news headlines strictly for logistics, port, canal, manufacturing, or trade impact. "
    "Map location mentions to CNSHA (Shanghai), TWHUN (Taiwan), SGSIN (Singapore), "
    "NLRTM (Rotterdam/Europe), USLAX (Los Angeles/US West Coast), EGSCN (Suez/Red Sea), or NONE."
)


def _ensure_enrichment_table(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ai_event_enrichments (
            event_id VARCHAR PRIMARY KEY,
            classified_at TIMESTAMPTZ NOT NULL,
            model VARCHAR NOT NULL,
            supply_chain_relevant BOOLEAN NOT NULL,
            affected_hub_code VARCHAR NOT NULL,
            refined_severity INTEGER NOT NULL,
            affected_region VARCHAR NOT NULL,
            rationale VARCHAR NOT NULL
        );
        """
    )


def classify_uncached_gdelt_events(
    *,
    db_path: Path = Path("data/aegisflow.duckdb"),
    gateway: StructuredLLMGateway | None = None,
    budget_guard: TokenBudgetGuard | None = None,
    max_articles: int = 5,
) -> ClassificationBatchSummary:
    """Classify uncached GDELT news events into DuckDB while enforcing FinOps caps."""
    guard = budget_guard or TokenBudgetGuard(db_path=db_path)
    guard.assert_quality_gate_healthy()

    with duckdb.connect(str(db_path)) as conn:
        _ensure_enrichment_table(conn)
        uncached = conn.execute(
            """
            SELECT d.event_id, d.title, d.severity, d.attributes_json
            FROM disruption_events d
            LEFT JOIN ai_event_enrichments e ON d.event_id = e.event_id
            WHERE d.source = 'gdelt_news' AND e.event_id IS NULL
            ORDER BY d.occurred_at DESC
            LIMIT ?;
            """,
            [max_articles],
        ).fetchall()

        total_gdelt = conn.execute(
            "SELECT COUNT(*) FROM disruption_events WHERE source = 'gdelt_news';"
        ).fetchone()
        total_count = int(total_gdelt[0]) if total_gdelt else 0

    if not uncached:
        return ClassificationBatchSummary(
            newly_classified=0, skipped_cached=total_count, total_tokens_used=0
        )

    llm = gateway or GeminiStructuredGateway()
    newly_classified = 0
    tokens_used = 0

    for event_id, title, base_sev, attrs_json in uncached:
        guard.assert_within_budget()
        prompt = (
            f"Event ID: {event_id}\n"
            f"Heuristic Severity: {base_sev}\n"
            f"Headline: {title}\n"
            f"Metadata: {attrs_json[:400]}"
        )
        result = llm.generate_structured(
            system_instruction=SYSTEM_PROMPT,
            prompt=prompt,
            response_schema=GeopoliticalRiskAssessment,
            max_output_tokens=1024,
        )
        assessment = result.parsed
        assert isinstance(assessment, GeopoliticalRiskAssessment)

        guard.record_usage(
            task_type="gdelt_classification",
            model=result.model,
            input_tokens=result.input_tokens,
            output_tokens=result.output_tokens,
        )
        tokens_used += result.input_tokens + result.output_tokens

        with duckdb.connect(str(db_path)) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO ai_event_enrichments (
                    event_id, classified_at, model, supply_chain_relevant,
                    affected_hub_code, refined_severity, affected_region, rationale
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    event_id,
                    datetime.now(UTC),
                    result.model,
                    assessment.supply_chain_relevant,
                    assessment.affected_hub_code,
                    assessment.refined_severity,
                    assessment.affected_region,
                    assessment.rationale,
                ],
            )
        newly_classified += 1

    return ClassificationBatchSummary(
        newly_classified=newly_classified,
        skipped_cached=max(0, total_count - newly_classified),
        total_tokens_used=tokens_used,
    )


if __name__ == "__main__":
    summary = classify_uncached_gdelt_events()
    print(
        f"GDELT AI Enrichment -> classified={summary.newly_classified}, "
        f"cached_skipped={summary.skipped_cached}, tokens={summary.total_tokens_used}"
    )
