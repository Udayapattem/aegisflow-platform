"""Tests for CISA KEV, batched Open-Meteo weather, and DuckDB idempotent upserts."""

import asyncio
from datetime import UTC, datetime
from pathlib import Path

import httpx

from aegisflow.contracts.base import CanonicalDisruptionEvent, DisruptionCategory, EventSource
from aegisflow.contracts.weather import DEFAULT_MARITIME_HUBS
from aegisflow.ingestion.cisa_collector import collect_cisa_kev
from aegisflow.ingestion.weather_collector import collect_hub_weather
from aegisflow.serving.duckdb_store import DuckDBLandingStore


def test_cisa_kev_parses_ransomware_and_routes_bad_cve_to_dlq() -> None:
    """Verify BOD 26-04 triage escalation and DLQ quarantine on invalid CVE IDs."""
    payload = {
        "catalogVersion": "2026.12.04",
        "vulnerabilities": [
            {
                "cveID": "CVE-2026-125160",
                "vendorProject": "Palo Alto",
                "product": "PAN-OS",
                "vulnerabilityName": "Gateway RCE",
                "dateAdded": "2026-12-01",
                "shortDescription": "Remote code execution in perimeter firewall.",
                "requiredAction": "Apply vendor patch immediately.",
                "dueDate": "2026-12-08",
                "knownRansomwareCampaignUse": "Known",
                "forensicTriage": "Yes",
            },
            {
                "cveID": "NOT-A-CVE",
                "vendorProject": "Broken",
                "product": "Widget",
                "vulnerabilityName": "Bad entry",
                "dateAdded": "2026-12-02",
                "shortDescription": "Invalid CVE format.",
                "requiredAction": "Ignore.",
                "dueDate": "2026-12-09",
            },
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await collect_cisa_kev(client=client)

        assert len(result.valid_events) == 1
        assert result.valid_events[0].severity == 5  # Known ransomware + forensicTriage=Yes
        assert result.valid_events[0].latitude is None
        assert len(result.dead_letters) == 1
        assert result.dead_letters[0].raw_payload["cveID"] == "NOT-A-CVE"

    asyncio.run(run())


def test_open_meteo_batched_hubs_and_storm_severity() -> None:
    """Verify 5-hub batched response parsing and severe storm severity escalation."""
    mock_list = [
        {
            "latitude": hub.latitude,
            "longitude": hub.longitude,
            "current": {
                "time": 1733330000,
                "temperature_2m": 18.0,
                "wind_speed_10m": 92.0 if hub.hub_code == "CNSHA" else 12.0,
                "precipitation": 30.0 if hub.hub_code == "CNSHA" else 0.0,
                "weather_code": 99 if hub.hub_code == "CNSHA" else 1,
            },
        }
        for hub in DEFAULT_MARITIME_HUBS
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=mock_list)

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await collect_hub_weather(client=client)

        assert len(result.valid_events) == 5
        shanghai = next(ev for ev in result.valid_events if ev.country_code == "CN")
        singapore = next(ev for ev in result.valid_events if ev.country_code == "SG")
        assert shanghai.severity == 5
        assert singapore.severity == 1

    asyncio.run(run())


def test_duckdb_store_upsert_is_idempotent_and_updates_revisions(tmp_path: Path) -> None:
    """Re-inserting the same event keeps 1 row; revised payload updates severity in place."""
    store = DuckDBLandingStore(db_path=tmp_path / "test_aegisflow.duckdb")

    ev_v1 = CanonicalDisruptionEvent(
        event_id="us7000rev",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.USGS_EARTHQUAKE, "us7000rev", "1000"
        ),
        source=EventSource.USGS_EARTHQUAKE,
        category=DisruptionCategory.SEISMIC,
        severity=3,
        title="Preliminary quake",
        occurred_at=datetime(2026, 12, 4, 12, 0, tzinfo=UTC),
        latitude=35.0,
        longitude=140.0,
    )

    store.upsert_events([ev_v1, ev_v1])  # Duplicate inside same batch
    store.upsert_events([ev_v1])  # Replay across batches
    assert store.summarize_by_source() == [("usgs_earthquake", 1, 3)]

    ev_v2 = CanonicalDisruptionEvent(
        event_id="us7000rev",
        idempotency_key=CanonicalDisruptionEvent.build_idempotency_key(
            EventSource.USGS_EARTHQUAKE, "us7000rev", "2000"
        ),
        source=EventSource.USGS_EARTHQUAKE,
        category=DisruptionCategory.SEISMIC,
        severity=5,
        title="Upgraded major quake",
        occurred_at=datetime(2026, 12, 4, 12, 0, tzinfo=UTC),
        latitude=35.0,
        longitude=140.0,
    )
    store.upsert_events([ev_v2])
    assert store.summarize_by_source() == [("usgs_earthquake", 1, 5)]
