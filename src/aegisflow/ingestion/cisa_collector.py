"""Async CISA Known Exploited Vulnerabilities (KEV) collector with DLQ isolation."""

import asyncio
from typing import Any

import httpx
from pydantic import ValidationError

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DeadLetterEvent,
    EventSource,
)
from aegisflow.contracts.cisa import CISAVulnerabilityContract
from aegisflow.ingestion.resilience import CircuitBreaker, fetch_json_with_resilience
from aegisflow.ingestion.usgs_collector import IngestionBatchResult

CISA_KEV_URL = "https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json"


def parse_cisa_kev_catalog(
    payload: Any,
    *,
    max_records: int | None = 100,
) -> IngestionBatchResult:
    """Validate CISA KEV vulnerabilities array (newest first) into canonical + DLQ lists."""
    if not isinstance(payload, dict) or not isinstance(payload.get("vulnerabilities"), list):
        dlq = DeadLetterEvent(
            source=EventSource.CISA_KEV,
            error_type="MalformedFeedError",
            error_detail="Expected JSON object containing a 'vulnerabilities' list.",
            raw_payload=payload if isinstance(payload, dict) else {"raw_payload": payload},
        )
        return IngestionBatchResult(
            source=EventSource.CISA_KEV,
            not_modified=False,
            dead_letters=[dlq],
        )

    catalog_version = str(payload.get("catalogVersion", "unknown"))
    vulns: list[Any] = payload["vulnerabilities"]
    # Sort newest dateAdded first so recent threats are prioritized when slicing
    sorted_vulns = sorted(
        (v for v in vulns if isinstance(v, dict)),
        key=lambda item: str(item.get("dateAdded", "")),
        reverse=True,
    )
    if max_records is not None:
        sorted_vulns = sorted_vulns[:max_records]

    valid_events: list[CanonicalDisruptionEvent] = []
    dead_letters: list[DeadLetterEvent] = []

    for raw_vuln in sorted_vulns:
        try:
            contract = CISAVulnerabilityContract.model_validate(raw_vuln)
            valid_events.append(contract.to_canonical(catalog_version=catalog_version))
        except ValidationError as exc:
            dead_letters.append(
                DeadLetterEvent(
                    source=EventSource.CISA_KEV,
                    error_type="ValidationError",
                    error_detail=str(exc)[:1800],
                    raw_payload=raw_vuln,
                )
            )

    return IngestionBatchResult(
        source=EventSource.CISA_KEV,
        not_modified=False,
        valid_events=valid_events,
        dead_letters=dead_letters,
    )


async def collect_cisa_kev(
    *,
    url: str = CISA_KEV_URL,
    max_records: int | None = 100,
    breaker: CircuitBreaker | None = None,
    etag: str | None = None,
    last_modified: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> IngestionBatchResult:
    """Fetch and contract-validate the live CISA KEV cyber advisory catalog."""
    active_breaker = breaker or CircuitBreaker(name="cisa_kev")
    fetch_result = await fetch_json_with_resilience(
        url,
        breaker=active_breaker,
        etag=etag,
        last_modified=last_modified,
        timeout_seconds=15.0,
        client=client,
    )

    if not fetch_result.modified or fetch_result.payload is None:
        return IngestionBatchResult(
            source=EventSource.CISA_KEV,
            not_modified=True,
            etag=fetch_result.etag,
            last_modified=fetch_result.last_modified,
        )

    parsed = parse_cisa_kev_catalog(fetch_result.payload, max_records=max_records)
    return IngestionBatchResult(
        source=parsed.source,
        not_modified=False,
        valid_events=parsed.valid_events,
        dead_letters=parsed.dead_letters,
        etag=fetch_result.etag,
        last_modified=fetch_result.last_modified,
    )


if __name__ == "__main__":
    batch = asyncio.run(collect_cisa_kev(max_records=5))
    print(f"CISA KEV -> valid={len(batch.valid_events)}, dlq={len(batch.dead_letters)}")
    for ev in batch.valid_events:
        print(f"  [{ev.occurred_at.date()}] sev={ev.severity} {ev.event_id} — {ev.title[:70]}")
