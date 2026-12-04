"""Batched async Open-Meteo collector for global maritime supply-chain chokepoints."""

import asyncio
from typing import Any
from urllib.parse import urlencode

import httpx
from pydantic import ValidationError

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DeadLetterEvent,
    EventSource,
)
from aegisflow.contracts.weather import (
    DEFAULT_MARITIME_HUBS,
    OpenMeteoLocationResponse,
    SupplyChainHub,
)
from aegisflow.ingestion.resilience import CircuitBreaker, fetch_json_with_resilience
from aegisflow.ingestion.usgs_collector import IngestionBatchResult

OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"


def build_open_meteo_url(hubs: tuple[SupplyChainHub, ...] = DEFAULT_MARITIME_HUBS) -> str:
    """Construct one batched forecast URL querying all hubs in a single HTTP request."""
    params = {
        "latitude": ",".join(f"{h.latitude:.4f}" for h in hubs),
        "longitude": ",".join(f"{h.longitude:.4f}" for h in hubs),
        "current": "temperature_2m,wind_speed_10m,precipitation,weather_code",
        "timeformat": "unixtime",
        "timezone": "UTC",
    }
    return f"{OPEN_METEO_FORECAST_URL}?{urlencode(params)}"


def parse_open_meteo_response(
    payload: Any,
    hubs: tuple[SupplyChainHub, ...] = DEFAULT_MARITIME_HUBS,
) -> IngestionBatchResult:
    """Normalize single-dict or multi-hub list response into canonical + DLQ events."""
    items = [payload] if isinstance(payload, dict) else payload
    if not isinstance(items, list) or len(items) != len(hubs):
        dlq = DeadLetterEvent(
            source=EventSource.OPEN_METEO,
            error_type="MalformedFeedError",
            error_detail=(
                f"Expected {len(hubs)} location objects from Open-Meteo, "
                f"received {type(payload).__name__}."
            ),
            raw_payload=payload if isinstance(payload, dict) else {"raw_items": payload},
        )
        return IngestionBatchResult(
            source=EventSource.OPEN_METEO,
            not_modified=False,
            dead_letters=[dlq],
        )

    valid_events: list[CanonicalDisruptionEvent] = []
    dead_letters: list[DeadLetterEvent] = []

    for hub, raw_item in zip(hubs, items, strict=True):
        try:
            contract = OpenMeteoLocationResponse.model_validate(raw_item)
            valid_events.append(contract.to_canonical(hub))
        except ValidationError as exc:
            dead_letters.append(
                DeadLetterEvent(
                    source=EventSource.OPEN_METEO,
                    error_type="ValidationError",
                    error_detail=str(exc)[:1800],
                    raw_payload=raw_item if isinstance(raw_item, dict) else {"raw": raw_item},
                )
            )

    return IngestionBatchResult(
        source=EventSource.OPEN_METEO,
        not_modified=False,
        valid_events=valid_events,
        dead_letters=dead_letters,
    )


async def collect_hub_weather(
    *,
    hubs: tuple[SupplyChainHub, ...] = DEFAULT_MARITIME_HUBS,
    breaker: CircuitBreaker | None = None,
    client: httpx.AsyncClient | None = None,
) -> IngestionBatchResult:
    """Fetch current weather across all maritime chokepoints in one batched HTTP call."""
    if not hubs:
        return IngestionBatchResult(source=EventSource.OPEN_METEO, not_modified=False)

    active_breaker = breaker or CircuitBreaker(name="open_meteo")
    url = build_open_meteo_url(hubs)
    fetch_result = await fetch_json_with_resilience(
        url,
        breaker=active_breaker,
        client=client,
    )
    return parse_open_meteo_response(fetch_result.payload, hubs=hubs)


if __name__ == "__main__":
    batch = asyncio.run(collect_hub_weather())
    print(f"Open-Meteo -> valid={len(batch.valid_events)}, dlq={len(batch.dead_letters)}")
    for ev in batch.valid_events:
        print(f"  [{ev.country_code}] sev={ev.severity} {ev.title}")
