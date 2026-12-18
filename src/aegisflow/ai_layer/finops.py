"""FinOps token-budget circuit breaker, audit ledger, and Gemini structured gateway."""

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, TypeVar
from uuid import uuid4

import duckdb
from google import genai
from google.genai import types
from pydantic import BaseModel

TModel = TypeVar("TModel", bound=BaseModel)

DEFAULT_GEMINI_MODEL = "gemini-3.5-flash-lite"
# Reference list rates ($/1M tokens) used for FinOps cost estimation even on free-tier quotas
INPUT_USD_PER_1M = 0.30
OUTPUT_USD_PER_1M = 2.50


class TokenBudgetExceededError(RuntimeError):
    """Raised when cumulative daily LLM token usage hits the configured FinOps cap."""


class QualityGateBlockedAIError(RuntimeError):
    """Raised when a CRITICAL quality gate failure blocks downstream AI generation."""


@dataclass(frozen=True)
class LLMCallResult:
    """Typed structured output paired with exact token usage telemetry."""

    parsed: BaseModel
    model: str
    input_tokens: int
    output_tokens: int


class StructuredLLMGateway(Protocol):
    """Interface decoupling AI logic from the live Google GenAI HTTP SDK for offline tests."""

    def generate_structured(
        self,
        *,
        system_instruction: str,
        prompt: str,
        response_schema: type[TModel],
        max_output_tokens: int = 600,
    ) -> LLMCallResult: ...


class GeminiStructuredGateway:
    """Production Google GenAI SDK wrapper enforcing Pydantic JSON Schema outputs."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        model: str | None = None,
    ) -> None:
        resolved_key = api_key or os.getenv("GEMINI_API_KEY")
        if not resolved_key:
            raise ValueError(
                "GEMINI_API_KEY is not set. Export it in your shell or add it to .env."
            )
        self.model = model or os.getenv("AEGISFLOW_GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
        self._client = genai.Client(api_key=resolved_key)

    def generate_structured(
        self,
        *,
        system_instruction: str,
        prompt: str,
        response_schema: type[TModel],
        max_output_tokens: int = 2048,
    ) -> LLMCallResult:
        """Invoke Gemini with strict JSON Schema output enforcement."""
        response = self._client.models.generate_content(
            model=self.model,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=system_instruction,
                response_mime_type="application/json",
                response_schema=response_schema,
                max_output_tokens=max_output_tokens,
            ),
        )
        candidates = getattr(response, "candidates", None) or []
        if candidates:
            finish_reason = str(getattr(candidates[0], "finish_reason", ""))
            if "MAX_TOKENS" in finish_reason:
                raise RuntimeError(
                    f"LLM output truncated at max_output_tokens={max_output_tokens}; "
                    "increase token limit or shorten prompt."
                )
        parsed = (
            response.parsed
            if isinstance(response.parsed, response_schema)
            else response_schema.model_validate_json(response.text or "{}")
        )
        usage = response.usage_metadata
        input_tokens = int(getattr(usage, "prompt_token_count", 0) or 0)
        output_tokens = int(getattr(usage, "candidates_token_count", 0) or 0)
        return LLMCallResult(
            parsed=parsed,
            model=self.model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )


class TokenBudgetGuard:
    """Tracks LLM token spend in DuckDB and enforces daily FinOps caps + quality gates."""

    def __init__(
        self,
        db_path: Path = Path("data/aegisflow.duckdb"),
        *,
        daily_token_cap: int = 50_000,
    ) -> None:
        self.db_path = db_path
        self.daily_token_cap = daily_token_cap
        if str(db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_ledger_table()

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def _ensure_ledger_table(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ai_finops_ledger (
                    call_id VARCHAR PRIMARY KEY,
                    called_at TIMESTAMPTZ NOT NULL,
                    task_type VARCHAR NOT NULL,
                    model VARCHAR NOT NULL,
                    input_tokens INTEGER NOT NULL,
                    output_tokens INTEGER NOT NULL,
                    total_tokens INTEGER NOT NULL,
                    estimated_cost_usd DOUBLE NOT NULL
                );
                """
            )

    def get_today_tokens_used(self, now: datetime | None = None) -> int:
        """Return total LLM tokens consumed on the current UTC date."""
        utc_date = (now or datetime.now(UTC)).astimezone(UTC).date()
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT COALESCE(SUM(total_tokens), 0)
                FROM ai_finops_ledger
                WHERE CAST(called_at AT TIME ZONE 'UTC' AS DATE) = ?;
                """,
                [utc_date],
            ).fetchone()
        return int(row[0]) if row else 0

    def assert_within_budget(self, now: datetime | None = None) -> int:
        """Verify daily token consumption has not breached daily_token_cap."""
        used = self.get_today_tokens_used(now=now)
        if used >= self.daily_token_cap:
            raise TokenBudgetExceededError(
                f"Daily AI token cap reached ({used}/{self.daily_token_cap}). "
                "Blocking further LLM calls until UTC midnight."
            )
        return self.daily_token_cap - used

    def record_usage(
        self,
        *,
        task_type: str,
        model: str,
        input_tokens: int,
        output_tokens: int,
        called_at: datetime | None = None,
    ) -> float:
        """Persist token counts and estimated USD spend to DuckDB FinOps ledger."""
        ts = (called_at or datetime.now(UTC)).astimezone(UTC)
        total = input_tokens + output_tokens
        est_cost = round(
            (input_tokens / 1_000_000) * INPUT_USD_PER_1M
            + (output_tokens / 1_000_000) * OUTPUT_USD_PER_1M,
            8,
        )
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO ai_finops_ledger (
                    call_id, called_at, task_type, model,
                    input_tokens, output_tokens, total_tokens, estimated_cost_usd
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [str(uuid4()), ts, task_type, model, input_tokens, output_tokens, total, est_cost],
            )
        return est_cost

    def assert_quality_gate_healthy(self) -> None:
        """Refuse to feed AI if the most recent quality gate evaluation failed a CRITICAL check."""
        with self._connect() as conn:
            exists = conn.execute(
                """
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_name = 'pipeline_quality_runs';
                """
            ).fetchone()
            if not exists or exists[0] == 0:
                return
            latest_run = conn.execute(
                """
                SELECT run_id FROM pipeline_quality_runs
                ORDER BY evaluated_at DESC LIMIT 1;
                """
            ).fetchone()
            if not latest_run:
                return
            failed = conn.execute(
                """
                SELECT COUNT(*) FROM pipeline_quality_runs
                WHERE run_id = ? AND severity = 'critical' AND passed = FALSE;
                """,
                [latest_run[0]],
            ).fetchone()
            if failed and int(failed[0]) > 0:
                raise QualityGateBlockedAIError(
                    f"Latest quality run '{latest_run[0]}' failed {failed[0]} CRITICAL check(s); "
                    "AI generation halted to prevent hallucinated reporting on bad data."
                )
