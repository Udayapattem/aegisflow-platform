"""Concurrent ingestion orchestrator persisting multi-source feeds to DuckDB."""

import asyncio
from dataclasses import dataclass

from aegisflow.ingestion.cisa_collector import collect_cisa_kev
from aegisflow.ingestion.usgs_collector import IngestionBatchResult, collect_usgs_earthquakes
from aegisflow.ingestion.weather_collector import collect_hub_weather
from aegisflow.serving.duckdb_store import DuckDBLandingStore


@dataclass(frozen=True)
class IngestionRunSummary:
    """Operational telemetry returned after one full multi-source ingestion cycle."""

    upserted_events: int
    dead_letter_events: int
    failed_sources: list[str]


async def run_all_collectors(store: DuckDBLandingStore | None = None) -> IngestionRunSummary:
    """Execute USGS, CISA KEV, and Open-Meteo collectors concurrently with fault isolation."""
    target_store = store or DuckDBLandingStore()
    tasks = {
        "usgs_earthquake": collect_usgs_earthquakes(),
        "cisa_kev": collect_cisa_kev(max_records=100),
        "open_meteo": collect_hub_weather(),
    }

    results = await asyncio.gather(*tasks.values(), return_exceptions=True)

    total_upserted = 0
    total_dlq = 0
    failed_sources: list[str] = []

    for source_name, outcome in zip(tasks.keys(), results, strict=True):
        if isinstance(outcome, BaseException):
            failed_sources.append(f"{source_name}: {type(outcome).__name__}({outcome})")
            continue
        assert isinstance(outcome, IngestionBatchResult)
        total_upserted += target_store.upsert_events(outcome.valid_events)
        total_dlq += target_store.write_dead_letters(outcome.dead_letters)

    return IngestionRunSummary(
        upserted_events=total_upserted,
        dead_letter_events=total_dlq,
        failed_sources=failed_sources,
    )


if __name__ == "__main__":
    landing_store = DuckDBLandingStore()
    summary = asyncio.run(run_all_collectors(store=landing_store))
    print(
        f"Run complete -> upserted={summary.upserted_events}, "
        f"dlq={summary.dead_letter_events}, failed_sources={summary.failed_sources}"
    )
    for src, cnt, max_sev in landing_store.summarize_by_source():
        print(f"  {src:<18} rows={cnt:<4} max_severity={max_sev}")
