"""Unit tests for GDELT news, lying-200 throttle handling, ERP twin, and DuckDB risk SQL."""

import asyncio
from datetime import UTC, datetime
from pathlib import Path

import httpx

from aegisflow.contracts.base import CanonicalDisruptionEvent, DisruptionCategory, EventSource
from aegisflow.ingestion.erp_simulator import generate_enterprise_snapshot
from aegisflow.ingestion.gdelt_collector import collect_gdelt_news
from aegisflow.ingestion.resilience import CircuitBreaker
from aegisflow.serving.duckdb_store import DuckDBLandingStore


def test_gdelt_recovers_from_http_200_plain_text_throttle() -> None:
    """Disguised HTTP 200 rate-limit text must trigger retry backoff and recover cleanly."""
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(200, text="Please limit requests to one every 5 seconds.")
        return httpx.Response(
            200,
            json={
                "articles": [
                    {
                        "url": "https://example.com/rotterdam-port-strike",
                        "title": "Dockworkers announce port strike closure in Rotterdam",
                        "seendate": "20261204T183000Z",
                        "domain": "example.com",
                        "language": "English",
                        "sourcecountry": "Netherlands",
                    }
                ]
            },
        )

    breaker = CircuitBreaker(name="test_gdelt", failure_threshold=2)

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await collect_gdelt_news(breaker=breaker, client=client)

        assert attempts == 2
        assert len(result.valid_events) == 1
        ev = result.valid_events[0]
        assert ev.category == DisruptionCategory.GEOPOLITICAL
        assert ev.severity == 4  # 'closure' triggers high-risk keyword tier
        assert ev.event_id.startswith("gdelt_")
        assert ev.occurred_at == datetime(2026, 12, 4, 18, 30, tzinfo=UTC)

    asyncio.run(run())


def test_erp_snapshot_is_deterministic_and_correlates_spatial_and_cyber_risk(
    tmp_path: Path,
) -> None:
    """Verify Haversine proximity alerts and CISA-to-supplier software matching in DuckDB."""
    fixed_time = datetime(2026, 12, 4, 19, 0, tzinfo=UTC)
    snap_a = generate_enterprise_snapshot(reference_time=fixed_time, seed=42)
    snap_b = generate_enterprise_snapshot(reference_time=fixed_time, seed=42)
    assert snap_a == snap_b
    assert len(snap_a.suppliers) == 6
    assert len(snap_a.shipments) == 18

    store = DuckDBLandingStore(db_path=tmp_path / "risk_test.duckdb")
    store.upsert_suppliers(snap_a.suppliers)
    store.upsert_shipments(snap_a.shipments)

    # Inject a severe quake right next to Shanghai (SUP-101) and a Palo Alto CVE (SUP-102)
    quake = CanonicalDisruptionEvent(
        event_id="us_shanghai_test",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.USGS_EARTHQUAKE, "us_shanghai_test", "1"
        ),
        source=EventSource.USGS_EARTHQUAKE,
        category=DisruptionCategory.SEISMIC,
        severity=5,
        title="Major quake near Shanghai port",
        occurred_at=fixed_time,
        latitude=31.2304,
        longitude=121.4737,
    )
    cyber = CanonicalDisruptionEvent(
        event_id="CVE-2026-99999",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.CISA_KEV, "CVE-2026-99999", "1"
        ),
        source=EventSource.CISA_KEV,
        category=DisruptionCategory.CYBER,
        severity=5,
        title="Palo Alto PAN-OS Zero-Day",
        occurred_at=fixed_time,
        attributes={"vendor": "Palo Alto", "product": "PAN-OS"},
    )
    store.upsert_events([quake, cyber])

    spatial_alerts = store.compute_spatial_shipment_exposure(radius_km=150.0)
    assert len(spatial_alerts) >= 1
    assert all(a.distance_km <= 150.0 for a in spatial_alerts)
    assert any("Yangtze" in a.supplier_name for a in spatial_alerts)

    cyber_alerts = store.compute_cyber_supplier_exposure()
    assert len(cyber_alerts) == 1
    assert cyber_alerts[0].supplier_id == "SUP-102"
    assert cyber_alerts[0].cve_id == "CVE-2026-99999"
