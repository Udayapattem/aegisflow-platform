"""Unit tests for resilient HTTP fetching, circuit breaking, and USGS DLQ isolation."""

import asyncio

import httpx
import pytest

from aegisflow.ingestion.resilience import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    CircuitState,
)
from aegisflow.ingestion.usgs_collector import collect_usgs_earthquakes


def _valid_feature(feature_id: str = "us7000ok") -> dict:
    return {
        "type": "Feature",
        "id": feature_id,
        "properties": {
            "mag": 5.2,
            "place": "12 km S of Hualien, Taiwan",
            "time": 1733260800000,
            "updated": 1733261400000,
            "tsunami": 0,
            "sig": 416,
            "alert": "green",
            "status": "reviewed",
            "type": "earthquake",
            "url": f"https://earthquake.usgs.gov/earthquakes/eventpage/{feature_id}",
        },
        "geometry": {
            "type": "Point",
            "coordinates": [121.6, 23.9, 18.0],
        },
    }


def test_collector_isolates_bad_record_to_dlq_without_dropping_valid_events() -> None:
    """Mixed batch must produce 1 valid canonical event and 1 DLQ entry."""
    poisoned_feature = _valid_feature("bad_coords")
    poisoned_feature["geometry"]["coordinates"] = [23.9, 121.6, 18.0]  # Invalid latitude 121.6

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"ETag": '"v1-etag"'},
            json={"type": "FeatureCollection", "features": [_valid_feature(), poisoned_feature]},
        )

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await collect_usgs_earthquakes(client=client)

        assert result.not_modified is False
        assert result.etag == '"v1-etag"'
        assert len(result.valid_events) == 1
        assert result.valid_events[0].event_id == "us7000ok"
        assert len(result.dead_letters) == 1
        assert result.dead_letters[0].error_type == "ValidationError"
        assert result.dead_letters[0].raw_payload["id"] == "bad_coords"

    asyncio.run(run())


def test_collector_handles_304_not_modified_conditional_get() -> None:
    """When server returns 304, collector skips parsing and sends If-None-Match header."""
    seen_headers: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.update(dict(request.headers))
        return httpx.Response(304)

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await collect_usgs_earthquakes(etag='"v1-etag"', client=client)

        assert seen_headers.get("if-none-match") == '"v1-etag"'
        assert result.not_modified is True
        assert result.valid_events == []
        assert result.dead_letters == []

    asyncio.run(run())


def test_transient_503_recovers_via_retry_and_keeps_circuit_closed() -> None:
    """Retry recovers from a transient 503 outage without tripping the breaker."""
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, text="Upstream temporarily overloaded")
        return httpx.Response(200, json={"type": "FeatureCollection", "features": []})

    breaker = CircuitBreaker(name="test_usgs", failure_threshold=2)

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await collect_usgs_earthquakes(breaker=breaker, client=client)

        assert attempts == 2
        assert result.not_modified is False
        assert breaker.state == CircuitState.CLOSED

    asyncio.run(run())


def test_repeated_failures_open_circuit_and_fail_fast() -> None:
    """Repeated HTTP errors trip the circuit breaker into OPEN state."""
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(404, text="Endpoint retired")

    breaker = CircuitBreaker(name="test_usgs", failure_threshold=2, recovery_timeout_seconds=300.0)

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(httpx.HTTPStatusError):
                await collect_usgs_earthquakes(breaker=breaker, client=client)
            with pytest.raises(httpx.HTTPStatusError):
                await collect_usgs_earthquakes(breaker=breaker, client=client)

            assert breaker.state == CircuitState.OPEN
            calls_before_fast_fail = calls

            # Next call must fail immediately WITHOUT touching HTTP transport
            with pytest.raises(CircuitBreakerOpenError):
                await collect_usgs_earthquakes(breaker=breaker, client=client)

            assert calls == calls_before_fast_fail

    asyncio.run(run())
