"""Async GDELT DOC 2.0 collector monitoring global supply-chain disruption news."""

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
from aegisflow.contracts.gdelt import GDELTArticleContract
from aegisflow.ingestion.resilience import CircuitBreaker, fetch_json_with_resilience
from aegisflow.ingestion.usgs_collector import IngestionBatchResult

GDELT_DOC_URL = "https://api.gdeltproject.org/api/v2/doc/doc"
DEFAULT_SUPPLY_CHAIN_QUERY = (
    '("port strike" OR "shipping disruption" OR "canal closure" OR "freight disruption") '
    "sourcelang:english"
)


def build_gdelt_url(
    query: str = DEFAULT_SUPPLY_CHAIN_QUERY,
    *,
    timespan: str = "24h",
    max_records: int = 25,
) -> str:
    """Build deterministic GDELT DOC 2.0 ArtList JSON query URL."""
    params = {
        "query": query,
        "mode": "ArtList",
        "format": "json",
        "timespan": timespan,
        "maxrecords": str(max_records),
        "sort": "DateDesc",
    }
    return f"{GDELT_DOC_URL}?{urlencode(params)}"


def parse_gdelt_articles(payload: Any) -> IngestionBatchResult:
    """Validate GDELT ArtList JSON payload into canonical + DLQ events."""
    if not isinstance(payload, dict):
        return IngestionBatchResult(
            source=EventSource.GDELT_NEWS,
            not_modified=False,
            dead_letters=[
                DeadLetterEvent(
                    source=EventSource.GDELT_NEWS,
                    error_type="MalformedFeedError",
                    error_detail=f"Expected dict from GDELT, got {type(payload).__name__}.",
                    raw_payload={"raw_payload": payload},
                )
            ],
        )

    # Note: GDELT omits 'articles' or returns empty dict {} when 0 news stories match
    articles = payload.get("articles", [])
    if not isinstance(articles, list):
        return IngestionBatchResult(
            source=EventSource.GDELT_NEWS,
            not_modified=False,
            dead_letters=[
                DeadLetterEvent(
                    source=EventSource.GDELT_NEWS,
                    error_type="MalformedFeedError",
                    error_detail="Expected 'articles' list in GDELT response.",
                    raw_payload=payload,
                )
            ],
        )

    valid_events: list[CanonicalDisruptionEvent] = []
    dead_letters: list[DeadLetterEvent] = []

    for raw_article in articles:
        if not isinstance(raw_article, dict):
            continue
        try:
            contract = GDELTArticleContract.model_validate(raw_article)
            valid_events.append(contract.to_canonical())
        except ValidationError as exc:
            dead_letters.append(
                DeadLetterEvent(
                    source=EventSource.GDELT_NEWS,
                    error_type="ValidationError",
                    error_detail=str(exc)[:1800],
                    raw_payload=raw_article,
                )
            )

    return IngestionBatchResult(
        source=EventSource.GDELT_NEWS,
        not_modified=False,
        valid_events=valid_events,
        dead_letters=dead_letters,
    )


async def collect_gdelt_news(
    *,
    query: str = DEFAULT_SUPPLY_CHAIN_QUERY,
    timespan: str = "24h",
    max_records: int = 25,
    breaker: CircuitBreaker | None = None,
    client: httpx.AsyncClient | None = None,
) -> IngestionBatchResult:
    """Fetch and contract-validate global supply-chain news from GDELT DOC 2.0."""
    active_breaker = breaker or CircuitBreaker(name="gdelt_news")
    url = build_gdelt_url(query=query, timespan=timespan, max_records=max_records)
    fetch_result = await fetch_json_with_resilience(
        url,
        breaker=active_breaker,
        timeout_seconds=15.0,
        client=client,
    )
    return parse_gdelt_articles(fetch_result.payload)


if __name__ == "__main__":
    batch = asyncio.run(collect_gdelt_news(max_records=5))
    print(f"GDELT -> valid={len(batch.valid_events)}, dlq={len(batch.dead_letters)}")
    for ev in batch.valid_events:
        print(f"  [{ev.occurred_at.date()}] sev={ev.severity} {ev.title[:80]}")
