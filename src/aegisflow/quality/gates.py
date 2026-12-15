"""Declarative Data Quality circuit breakers and audit persistence for AegisFlow."""

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from uuid import uuid4

import duckdb


class GateSeverity(StrEnum):
    """Determines whether a failed quality check blocks downstream serving/AI."""

    CRITICAL = "critical"
    WARNING = "warning"


@dataclass(frozen=True)
class QualityCheckResult:
    """Outcome of a single declarative data quality SLI assertion."""

    check_name: str
    table_name: str
    severity: GateSeverity
    passed: bool
    observed_value: float
    threshold_description: str
    detail: str


@dataclass(frozen=True)
class QualityReport:
    """Aggregated quality gate verdict for a pipeline run."""

    run_id: str
    evaluated_at: datetime
    checks: list[QualityCheckResult]

    @property
    def passed(self) -> bool:
        """Pipeline passes only if zero CRITICAL checks failed."""
        return all(c.passed or c.severity != GateSeverity.CRITICAL for c in self.checks)

    @property
    def failed_critical_count(self) -> int:
        return sum(1 for c in self.checks if not c.passed and c.severity == GateSeverity.CRITICAL)


class DataQualityGateEngine:
    """Evaluates freshness, volume, null-rate, bounds, and DLQ-drift SLIs on DuckDB."""

    def __init__(self, db_path: Path = Path("data/aegisflow.duckdb")) -> None:
        self.db_path = db_path

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def _ensure_audit_table(self, conn: duckdb.DuckDBPyConnection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pipeline_quality_runs (
                run_id VARCHAR NOT NULL,
                evaluated_at TIMESTAMPTZ NOT NULL,
                check_name VARCHAR NOT NULL,
                table_name VARCHAR NOT NULL,
                severity VARCHAR NOT NULL,
                passed BOOLEAN NOT NULL,
                observed_value DOUBLE NOT NULL,
                threshold_description VARCHAR NOT NULL,
                detail VARCHAR NOT NULL
            );
            """
        )

    @staticmethod
    def _table_exists(conn: duckdb.DuckDBPyConnection, table_name: str) -> bool:
        row = conn.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?;",
            [table_name],
        ).fetchone()
        return bool(row and row[0] > 0)

    def _check_min_rows(
        self,
        conn: duckdb.DuckDBPyConnection,
        table_name: str,
        min_rows: int,
        severity: GateSeverity,
    ) -> QualityCheckResult:
        if not self._table_exists(conn, table_name):
            return QualityCheckResult(
                check_name=f"{table_name}_min_rows",
                table_name=table_name,
                severity=severity,
                passed=False,
                observed_value=0.0,
                threshold_description=f">= {min_rows} rows",
                detail=f"Table '{table_name}' does not exist.",
            )
        row = conn.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()
        count = float(row[0]) if row else 0.0
        passed = count >= min_rows
        return QualityCheckResult(
            check_name=f"{table_name}_min_rows",
            table_name=table_name,
            severity=severity,
            passed=passed,
            observed_value=count,
            threshold_description=f">= {min_rows} rows",
            detail=f"Observed {int(count)} rows in {table_name}.",
        )

    def _check_freshness(
        self,
        conn: duckdb.DuckDBPyConnection,
        table_name: str,
        timestamp_col: str,
        max_staleness_minutes: float,
        now: datetime,
    ) -> QualityCheckResult:
        if not self._table_exists(conn, table_name):
            return QualityCheckResult(
                check_name=f"{table_name}_freshness_minutes",
                table_name=table_name,
                severity=GateSeverity.CRITICAL,
                passed=False,
                observed_value=-1.0,
                threshold_description=f"<= {max_staleness_minutes} min",
                detail=f"Table '{table_name}' missing for freshness evaluation.",
            )
        row = conn.execute(f"SELECT EPOCH(MAX({timestamp_col})) FROM {table_name};").fetchone()
        max_epoch = row[0] if row else None
        if max_epoch is None:
            return QualityCheckResult(
                check_name=f"{table_name}_freshness_minutes",
                table_name=table_name,
                severity=GateSeverity.CRITICAL,
                passed=False,
                observed_value=-1.0,
                threshold_description=f"<= {max_staleness_minutes} min",
                detail=f"No non-null '{timestamp_col}' timestamps found.",
            )

        max_ts_utc = datetime.fromtimestamp(float(max_epoch), tz=UTC)
        age_minutes = round((now - max_ts_utc).total_seconds() / 60.0, 2)
        passed = age_minutes <= max_staleness_minutes
        return QualityCheckResult(
            check_name=f"{table_name}_freshness_minutes",
            table_name=table_name,
            severity=GateSeverity.CRITICAL,
            passed=passed,
            observed_value=age_minutes,
            threshold_description=f"<= {max_staleness_minutes} min",
            detail=f"Latest {timestamp_col} is {age_minutes} minutes old.",
        )

    def _check_null_ratio(
        self,
        conn: duckdb.DuckDBPyConnection,
        table_name: str,
        column_name: str,
        max_null_ratio: float,
    ) -> QualityCheckResult:
        if not self._table_exists(conn, table_name):
            return QualityCheckResult(
                check_name=f"{table_name}_{column_name}_null_ratio",
                table_name=table_name,
                severity=GateSeverity.CRITICAL,
                passed=False,
                observed_value=1.0,
                threshold_description=f"<= {max_null_ratio:.2%}",
                detail=f"Table '{table_name}' missing.",
            )
        row = conn.execute(
            f"SELECT COUNT(*), SUM(CASE WHEN {column_name} IS NULL THEN 1 ELSE 0 END) "
            f"FROM {table_name};"
        ).fetchone()
        total = int(row[0]) if row else 0
        nulls = int(row[1] or 0) if row else 0
        if total == 0:
            return QualityCheckResult(
                check_name=f"{table_name}_{column_name}_null_ratio",
                table_name=table_name,
                severity=GateSeverity.CRITICAL,
                passed=False,
                observed_value=1.0,
                threshold_description=f"<= {max_null_ratio:.2%}",
                detail=f"Table '{table_name}' is empty; cannot validate null ratio.",
            )
        ratio = round(nulls / total, 4)
        return QualityCheckResult(
            check_name=f"{table_name}_{column_name}_null_ratio",
            table_name=table_name,
            severity=GateSeverity.CRITICAL,
            passed=ratio <= max_null_ratio,
            observed_value=ratio,
            threshold_description=f"<= {max_null_ratio:.2%}",
            detail=f"{nulls}/{total} rows have NULL {column_name}.",
        )

    def _check_bounds(
        self,
        conn: duckdb.DuckDBPyConnection,
        table_name: str,
        column_name: str,
        min_val: float,
        max_val: float,
    ) -> QualityCheckResult:
        if not self._table_exists(conn, table_name):
            return QualityCheckResult(
                check_name=f"{table_name}_{column_name}_bounds",
                table_name=table_name,
                severity=GateSeverity.CRITICAL,
                passed=False,
                observed_value=-1.0,
                threshold_description=f"in [{min_val}, {max_val}]",
                detail=f"Table '{table_name}' missing.",
            )
        row = conn.execute(
            f"SELECT COUNT(*) FROM {table_name} WHERE {column_name} < ? OR {column_name} > ?;",
            [min_val, max_val],
        ).fetchone()
        violations = float(row[0]) if row else 0.0
        return QualityCheckResult(
            check_name=f"{table_name}_{column_name}_bounds",
            table_name=table_name,
            severity=GateSeverity.CRITICAL,
            passed=violations == 0.0,
            observed_value=violations,
            threshold_description=f"0 rows outside [{min_val}, {max_val}]",
            detail=f"Found {int(violations)} out-of-bounds rows in {column_name}.",
        )

    def _check_dlq_drift_ratio(
        self,
        conn: duckdb.DuckDBPyConnection,
        max_dlq_ratio: float,
    ) -> QualityCheckResult:
        valid_cnt = 0
        dlq_cnt = 0
        if self._table_exists(conn, "disruption_events"):
            row = conn.execute("SELECT COUNT(*) FROM disruption_events;").fetchone()
            valid_cnt = int(row[0]) if row else 0
        if self._table_exists(conn, "dead_letter_events"):
            row = conn.execute("SELECT COUNT(*) FROM dead_letter_events;").fetchone()
            dlq_cnt = int(row[0]) if row else 0

        total = valid_cnt + dlq_cnt
        ratio = round((dlq_cnt / total), 4) if total > 0 else 0.0
        return QualityCheckResult(
            check_name="dlq_drift_spike_ratio",
            table_name="dead_letter_events",
            severity=GateSeverity.CRITICAL,
            passed=ratio <= max_dlq_ratio,
            observed_value=ratio,
            threshold_description=f"<= {max_dlq_ratio:.2%}",
            detail=f"DLQ ratio is {ratio:.2%} ({dlq_cnt} DLQ / {total} total records).",
        )

    def evaluate_all(
        self,
        *,
        max_staleness_minutes: float = 180.0,
        max_dlq_ratio: float = 0.15,
        now: datetime | None = None,
    ) -> QualityReport:
        """Run all declarative quality circuit breakers and persist audit history."""
        eval_time = (now or datetime.now(UTC)).astimezone(UTC)
        run_id = str(uuid4())

        with self._connect() as conn:
            self._ensure_audit_table(conn)
            checks = [
                self._check_min_rows(conn, "disruption_events", 1, GateSeverity.CRITICAL),
                self._check_min_rows(conn, "gold_hub_risk_scores", 1, GateSeverity.CRITICAL),
                self._check_freshness(
                    conn, "disruption_events", "ingested_at", max_staleness_minutes, eval_time
                ),
                self._check_null_ratio(conn, "gold_hub_risk_scores", "hub_risk_index", 0.0),
                self._check_bounds(conn, "gold_hub_risk_scores", "hub_risk_index", 0.0, 100.0),
                self._check_bounds(conn, "disruption_events", "severity", 1.0, 5.0),
                self._check_dlq_drift_ratio(conn, max_dlq_ratio),
            ]
            conn.executemany(
                """
                INSERT INTO pipeline_quality_runs (
                    run_id, evaluated_at, check_name, table_name, severity,
                    passed, observed_value, threshold_description, detail
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    (
                        run_id,
                        eval_time,
                        c.check_name,
                        c.table_name,
                        c.severity.value,
                        c.passed,
                        c.observed_value,
                        c.threshold_description,
                        c.detail,
                    )
                    for c in checks
                ],
            )

        return QualityReport(run_id=run_id, evaluated_at=eval_time, checks=checks)
