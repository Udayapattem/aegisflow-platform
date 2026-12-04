"""Async USGS Earthquake GeoJSON collector with contract validation and DLQ routing."""

import asyncio
from dataclasses import dataclass, field
from typing import Any

import httpx
from pydantic import ValidationError

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DeadLetterEvent,
    EventSource,
)
from aegisflow.contracts.usgs import USGSFeatureContract
from aegisflow.ingestion.resilience import (
    CircuitBreaker,
    fetch_json_with_resilience,
)

USGS_ALL_HOUR_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"


@dataclass(frozen=True)
class IngestionBatchResult:
    """Output of one ingestion poll separating valid events from quarantined DLQ records."""

    source: EventSource
    not_modified: bool
    valid_events: list[CanonicalDisruptionEvent] = field(default_factory=list)
    dead_letters: list[DeadLetterEvent] = field(default_factory=list)
    etag: str | None = None
    last_modified: str | None = None


def parse_usgs_feature_collection(payload: dict[str, Any]) -> IngestionBatchResult:
    """Validate raw GeoJSON FeatureCollection into canonical events + dead-letter records."""
    features = payload.get("features")
    if not isinstance(features, list):
        dlq = DeadLetterEvent(
            source=EventSource.USGS_EARTHQUAKE,
            error_type="MalformedFeedError",
            error_detail="Expected top-level 'features' list in USGS GeoJSON payload.",
            raw_payload=payload,
        )
        return IngestionBatchResult(
            source=EventSource.USGS_EARTHQUAKE,
            not_modified=False,
            dead_letters=[dlq],
        )

    valid_events: list[CanonicalDisruptionEvent] = []
    dead_letters: list[DeadLetterEvent] = []

    for raw_feature in features:
        if not isinstance(raw_feature, dict):
            dead_letters.append(
                DeadLetterEvent(
                    source=EventSource.USGS_EARTHQUAKE,
                    error_type="TypeError",
                    error_detail=(
                        f"Feature entry is not a JSON object: {type(raw_feature).__name__}"
                    ),
                    raw_payload={"raw_entry": raw_feature},
                )
            )
            continue

        try:
            contract = USGSFeatureContract.model_validate(raw_feature)
            valid_events.append(contract.to_canonical())
        except ValidationError as exc:
            dead_letters.append(
                DeadLetterEvent(
                    source=EventSource.USGS_EARTHQUAKE,
                    error_type="ValidationError",
                    error_detail=str(exc)[:1800],
                    raw_payload=raw_feature,
                )
            )

    return IngestionBatchResult(
        source=EventSource.USGS_EARTHQUAKE,
        not_modified=False,
        valid_events=valid_events,
        dead_letters=dead_letters,
    )


async def collect_usgs_earthquakes(
    *,
    url: str = USGS_ALL_HOUR_URL,
    breaker: CircuitBreaker | None = None,
    etag: str | None = None,
    last_modified: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> IngestionBatchResult:
    """Fetch and contract-validate the latest USGS earthquake feed."""
    active_breaker = breaker or CircuitBreaker(name="usgs_earthquake")
    fetch_result = await fetch_json_with_resilience(
        url,
        breaker=active_breaker,
        etag=etag,
        last_modified=last_modified,
        client=client,
    )

    if not fetch_result.modified or fetch_result.payload is None:
        return IngestionBatchResult(
            source=EventSource.USGS_EARTHQUAKE,
            not_modified=True,
            etag=fetch_result.etag,
            last_modified=fetch_result.last_modified,
        )

    parsed = parse_usgs_feature_collection(fetch_result.payload)
    return IngestionBatchResult(
        source=parsed.source,
        not_modified=False,
        valid_events=parsed.valid_events,
        dead_letters=parsed.dead_letters,
        etag=fetch_result.etag,
        last_modified=fetch_result.last_modified,
    )


if __name__ == "__main__":
    batch = asyncio.run(collect_usgs_earthquakes())
    print(
        f"USGS Poll -> valid={len(batch.valid_events)}, "
        f"dlq={len(batch.dead_letters)}, etag={batch.etag}"
    )
    for event in batch.valid_events[:5]:
        print(
            f"  [{event.occurred_at.isoformat()}] sev={event.severity} "
            f"({event.latitude}, {event.longitude}) {event.title}"
        )
