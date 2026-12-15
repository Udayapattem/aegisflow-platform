"""CLI entrypoint running data quality circuit breakers, JSON logging, and Prometheus push."""

import sys
from pathlib import Path

from aegisflow.observability.logging import get_structured_logger
from aegisflow.observability.metrics import publish_metrics
from aegisflow.quality.gates import DataQualityGateEngine


def run_quality_and_observability(
    db_path: Path = Path("data/aegisflow.duckdb"),
    *,
    push_metrics: bool = True,
) -> bool:
    """Evaluate all quality gates, emit structured JSON logs, and push Prometheus metrics."""
    logger = get_structured_logger("aegisflow.quality")
    engine = DataQualityGateEngine(db_path=db_path)
    report = engine.evaluate_all()

    for check in report.checks:
        log_fn = logger.info if check.passed else logger.error
        log_fn(
            f"quality_check {'PASS' if check.passed else 'FAIL'}: {check.check_name}",
            extra={
                "context": {
                    "run_id": report.run_id,
                    "table": check.table_name,
                    "severity": check.severity.value,
                    "observed": check.observed_value,
                    "threshold": check.threshold_description,
                    "detail": check.detail,
                }
            },
        )

    if push_metrics:
        try:
            publish_metrics(db_path=db_path, quality_report=report)
            logger.info("prometheus_push_succeeded", extra={"context": {"run_id": report.run_id}})
        except OSError as exc:
            logger.warning(
                "prometheus_push_skipped",
                extra={"context": {"error": str(exc)}},
            )

    return report.passed


if __name__ == "__main__":
    all_passed = run_quality_and_observability()
    sys.exit(0 if all_passed else 1)
