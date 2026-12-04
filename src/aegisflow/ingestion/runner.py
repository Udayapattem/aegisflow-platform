"""Concurrent ingestion orchestrator persisting external feeds, ERP twin, and exposure alerts."""

import asyncio
from dataclasses import dataclass

from aegisflow.ingestion.cisa_collector import collect_cisa_kev
from aegisflow.ingestion.erp_simulator import generate_enterprise_snapshot
from aegisflow.ingestion.gdelt_collector import collect_gdelt_news
from aegisflow.ingestion.usgs_collector import IngestionBatchResult, collect_usgs_earthquakes
from aegisflow.ingestion.weather_collector import collect_hub_weather
from aegisflow.serving.duckdb_store import DuckDBLandingStore


@dataclass(frozen=True)
class IngestionRunSummary:
    """Operational telemetry returned after one full multi-source ingestion cycle."""

    upserted_events: int
    dead_letter_events: int
    suppliers_loaded: int
    shipments_loaded: int
    failed_sources: list[str]


async def run_all_collectors(store: DuckDBLandingStore | None = None) -> IngestionRunSummary:
    """Execute external feeds concurrently, load ERP digital twin, and persist to DuckDB."""
    target_store = store or DuckDBLandingStore()
    snapshot = generate_enterprise_snapshot()
    suppliers_loaded = target_store.upsert_suppliers(snapshot.suppliers)
    shipments_loaded = target_store.upsert_shipments(snapshot.shipments)

    tasks = {
        "usgs_earthquake": collect_usgs_earthquakes(),
        "cisa_kev": collect_cisa_kev(max_records=100),
        "open_meteo": collect_hub_weather(),
        "gdelt_news": collect_gdelt_news(max_records=20),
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
        suppliers_loaded=suppliers_loaded,
        shipments_loaded=shipments_loaded,
        failed_sources=failed_sources,
    )


if __name__ == "__main__":
    landing_store = DuckDBLandingStore()
    summary = asyncio.run(run_all_collectors(store=landing_store))
    print(
        f"Run complete -> events={summary.upserted_events}, dlq={summary.dead_letter_events}, "
        f"suppliers={summary.suppliers_loaded}, shipments={summary.shipments_loaded}, "
        f"failed={summary.failed_sources}"
    )
    print("\n--- Ingestion Breakdown ---")
    for src, cnt, max_sev in landing_store.summarize_by_source():
        print(f"  {src:<18} rows={cnt:<4} max_severity={max_sev}")

    print("\n--- Top Spatial Shipment Exposures (<= 250 km) ---")
    for alert in landing_store.compute_spatial_shipment_exposure(radius_km=250.0)[:5]:
        print(
            f"  {alert.shipment_id} (${alert.cargo_value_usd:,.0f}) | {alert.supplier_name} | "
            f"{alert.distance_km}km from [{alert.disruption_source}] sev={alert.severity}"
        )

    print("\n--- Cyber BOM Supplier Exposures ---")
    for cyber in landing_store.compute_cyber_supplier_exposure()[:5]:
        print(
            f"  {cyber.supplier_id} ({cyber.vendor_software}) matched {cyber.cve_id} "
            f"sev={cyber.severity}"
        )
