"""Unit tests for canonical platform contracts, USGS boundary parsing, and JSON schema export."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DeadLetterEvent,
    DisruptionCategory,
    EventSource,
)
from aegisflow.contracts.exporter import export_contract_schemas
from aegisflow.contracts.usgs import USGSFeatureContract


def _sample_usgs_feature() -> dict:
    """Return a realistic USGS GeoJSON Feature payload."""
    return {
        "type": "Feature",
        "id": "us7000abcd",
        "properties": {
            "mag": 6.2,
            "place": "45 km ENE of Sendai, Japan",
            "time": 1733260800000,
            "updated": 1733261400000,
            "tsunami": 0,
            "sig": 612,
            "alert": "yellow",
            "status": "reviewed",
            "type": "earthquake",
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000abcd",
            "unexpected_upstream_field": "ignored_safely",
        },
        "geometry": {
            "type": "Point",
            "coordinates": [141.35, 38.42, 35.0],  # [lon, lat, depth_km]
        },
    }


def test_usgs_feature_maps_to_canonical_event() -> None:
    """Valid USGS GeoJSON feature converts cleanly with proper lon/lat order and severity."""
    feature = USGSFeatureContract.model_validate(_sample_usgs_feature())
    canonical = feature.to_canonical()

    assert canonical.source == EventSource.USGS_EARTHQUAKE
    assert canonical.category == DisruptionCategory.SEISMIC
    assert canonical.severity == 4  # mag 6.2 -> severity 4
    assert canonical.latitude == 38.42
    assert canonical.longitude == 141.35
    assert canonical.occurred_at.tzinfo == UTC
    assert len(canonical.idempotency_key) == 64


def test_usgs_allows_null_magnitude_and_revises_idempotency_on_update() -> None:
    """Null magnitude defaults to severity 1; revised updated timestamp generates a new key."""
    payload = _sample_usgs_feature()
    payload["properties"]["mag"] = None
    payload["properties"]["alert"] = None

    first = USGSFeatureContract.model_validate(payload).to_canonical()
    assert first.severity == 1

    # Same revision -> identical key (idempotent replay)
    replay = USGSFeatureContract.model_validate(payload).to_canonical()
    assert replay.idempotency_key == first.idempotency_key

    # Newer USGS revision -> distinct key so Silver MERGE updates the record
    payload["properties"]["updated"] = 1733262000000
    revised = USGSFeatureContract.model_validate(payload).to_canonical()
    assert revised.idempotency_key != first.idempotency_key


def test_usgs_rejects_swapped_latitude_as_longitude_out_of_bounds() -> None:
    """Catch GeoJSON [lon, lat] inversion when latitude exceeds [-90, 90]."""
    payload = _sample_usgs_feature()
    # Accidentally putting longitude 141.35 into the latitude slot (index 1) must fail
    payload["geometry"]["coordinates"] = [38.42, 141.35, 35.0]

    with pytest.raises(ValidationError, match="Invalid GeoJSON latitude"):
        USGSFeatureContract.model_validate(payload)


def test_canonical_contract_forbids_extra_fields_and_naive_timestamps() -> None:
    """Internal canonical contract must strictly block schema drift and naive datetimes."""
    valid_key = CanonicalDisruptionEvent.build_idempotency_key(
        EventSource.CISA_KEV, "CVE-2026-0001", "2026-12-03"
    )

    with pytest.raises(ValidationError):
        CanonicalDisruptionEvent(
            event_id="CVE-2026-0001",
            idempotency_key=valid_key,
            source=EventSource.CISA_KEV,
            category=DisruptionCategory.CYBER,
            severity=5,
            title="Critical RCE in logistics gateway",
            occurred_at=datetime(2026, 12, 3, 12, 0),  # Naive datetime -> must fail!
        )

    with pytest.raises(ValidationError):
        CanonicalDisruptionEvent(
            event_id="CVE-2026-0001",
            idempotency_key=valid_key,
            source=EventSource.CISA_KEV,
            category=DisruptionCategory.CYBER,
            severity=5,
            title="Critical RCE in logistics gateway",
            occurred_at=datetime(2026, 12, 3, 12, 0, tzinfo=UTC),
            undocumented_field="schema_drift",  # type: ignore[call-arg]
        )


def test_dead_letter_event_and_schema_exporter(tmp_path: Path) -> None:
    """Verify DLQ envelope creation and deterministic JSON Schema export."""
    dlq = DeadLetterEvent(
        source=EventSource.USGS_EARTHQUAKE,
        error_type="ValidationError",
        error_detail="Invalid GeoJSON latitude: 141.35",
        raw_payload={"broken": True},
    )
    assert dlq.failed_at.tzinfo == UTC

    exported = export_contract_schemas(output_dir=tmp_path)
    names = sorted(p.name for p in exported)
    assert names == ["canonical_disruption_v1.json", "dead_letter_v1.json"]
