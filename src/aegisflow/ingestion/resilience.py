"""HTTP resilience primitives: selective retries, conditional GETs, and circuit breakers."""

import time
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)


class TransientHTTPError(Exception):
    """Raised for retryable upstream failures (HTTP 429 or 5xx)."""

    def __init__(self, status_code: int, message: str) -> None:
        self.status_code = status_code
        super().__init__(f"Transient HTTP {status_code}: {message}")


class CircuitBreakerOpenError(Exception):
    """Raised immediately when a circuit breaker is open to fail fast."""


class CircuitState(StrEnum):
    """Finite states of a standard fault-isolation circuit breaker."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    """Protects downstream pipelines from hammering an unresponsive external API."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 3,
        recovery_timeout_seconds: float = 60.0,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None

    @property
    def state(self) -> CircuitState:
        """Evaluate current state, transitioning OPEN -> HALF_OPEN after cooldown."""
        if (
            self._state == CircuitState.OPEN
            and self._opened_at is not None
            and (time.monotonic() - self._opened_at) >= self.recovery_timeout_seconds
        ):
            self._state = CircuitState.HALF_OPEN
        return self._state

    def allow_request(self) -> None:
        """Raise CircuitBreakerOpenError if calls are currently blocked."""
        if self.state == CircuitState.OPEN:
            raise CircuitBreakerOpenError(
                f"Circuit '{self.name}' is OPEN; skipping upstream call until cooldown expires."
            )

    def record_success(self) -> None:
        """Reset failure counters and close the circuit after a healthy response."""
        self._consecutive_failures = 0
        self._opened_at = None
        self._state = CircuitState.CLOSED

    def record_failure(self) -> None:
        """Increment failure count and trip the circuit if threshold is breached."""
        self._consecutive_failures += 1
        if self._state == CircuitState.HALF_OPEN or (
            self._consecutive_failures >= self.failure_threshold
        ):
            self._state = CircuitState.OPEN
            self._opened_at = time.monotonic()


@dataclass(frozen=True)
class FetchResult:
    """Structured HTTP response supporting 304 Not Modified conditional polling."""

    modified: bool
    payload: Any = None
    etag: str | None = None
    last_modified: str | None = None


@retry(
    retry=retry_if_exception_type(
        (httpx.TimeoutException, httpx.TransportError, TransientHTTPError)
    ),
    stop=stop_after_attempt(3),
    wait=wait_exponential_jitter(initial=1.5, max=10.0),
    reraise=True,
)
async def _get_with_retry(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
) -> httpx.Response:
    """Execute HTTP GET with exponential backoff + jitter on transient failures only."""
    response = await client.get(url, headers=headers)
    if response.status_code == 429 or response.status_code >= 500:
        raise TransientHTTPError(response.status_code, response.text[:200])
    if response.status_code == 200 and "please limit requests" in response.text.lower():
        raise TransientHTTPError(429, "Upstream returned HTTP 200 plain-text throttle message")
    return response


async def fetch_json_with_resilience(
    url: str,
    *,
    breaker: CircuitBreaker,
    etag: str | None = None,
    last_modified: str | None = None,
    timeout_seconds: float = 10.0,
    client: httpx.AsyncClient | None = None,
) -> FetchResult:
    """Fetch JSON safely using circuit breaking, selective retries, and HTTP caching."""
    breaker.allow_request()

    headers: dict[str, str] = {
        "Accept": "application/json",
        "User-Agent": "AegisFlow-Platform/0.1 (supply-chain-intelligence)",
    }
    if etag:
        headers["If-None-Match"] = etag
    if last_modified:
        headers["If-Modified-Since"] = last_modified

    owns_client = client is None
    active_client = client or httpx.AsyncClient(timeout=timeout_seconds, follow_redirects=True)
    try:
        response = await _get_with_retry(active_client, url, headers)
        if response.status_code == 304:
            breaker.record_success()
            return FetchResult(
                modified=False,
                payload=None,
                etag=etag,
                last_modified=last_modified,
            )

        response.raise_for_status()
        payload = response.json()
        breaker.record_success()
        return FetchResult(
            modified=True,
            payload=payload,
            etag=response.headers.get("ETag"),
            last_modified=response.headers.get("Last-Modified"),
        )
    except (httpx.HTTPError, TransientHTTPError, ValueError):
        breaker.record_failure()
        raise
    finally:
        if owns_client:
            await active_client.aclose()
