"""Idempotent DuckDB landing store for canonical disruption events and DLQ audit logs."""

import json
from pathlib import Path
from uuid import uuid4

import duckdb

from aegisflow.contracts.base import CanonicalDisruptionEvent, DeadLetterEvent

DEFAULT_DB_PATH = Path("data/aegisflow.duckdb")


class DuckDBLandingStore:
    """Local columnar OLAP store enforcing idempotent upserts and DLQ persistence."""

    def __init__(self, db_path: Path = DEFAULT_DB_PATH) -> None:
        self.db_path = db_path
        if str(db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def _init_schema(self) -> None:
        """Create canonical events and dead-letter audit tables if missing."""
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS disruption_events (
                    source VARCHAR NOT NULL,
                    event_id VARCHAR NOT NULL,
                    idempotency_key VARCHAR NOT NULL,
                    schema_version VARCHAR NOT NULL,
                    category VARCHAR NOT NULL,
                    severity INTEGER NOT NULL,
                    title VARCHAR NOT NULL,
                    occurred_at TIMESTAMPTZ NOT NULL,
                    ingested_at TIMESTAMPTZ NOT NULL,
                    latitude DOUBLE,
                    longitude DOUBLE,
                    country_code VARCHAR,
                    attributes_json VARCHAR NOT NULL,
                    PRIMARY KEY (source, event_id)
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dead_letter_events (
                    dlq_id VARCHAR PRIMARY KEY,
                    schema_version VARCHAR NOT NULL,
                    source VARCHAR NOT NULL,
                    failed_at TIMESTAMPTZ NOT NULL,
                    error_type VARCHAR NOT NULL,
                    error_detail VARCHAR NOT NULL,
                    raw_payload_json VARCHAR NOT NULL
                );
                """
            )

    def upsert_events(self, events: list[CanonicalDisruptionEvent]) -> int:
        """Idempotently upsert canonical events, deduplicating intra-batch keys first."""
        if not events:
            return 0

        # Last-writer-wins intra-batch deduplication avoids multi-conflict ambiguity
        deduped: dict[tuple[str, str], CanonicalDisruptionEvent] = {
            (ev.source.value, ev.event_id): ev for ev in events
        }
        rows = [
            (
                ev.source.value,
                ev.event_id,
                ev.idempotency_key,
                ev.schema_version,
                ev.category.value,
                ev.severity,
                ev.title,
                ev.occurred_at,
                ev.ingested_at,
                ev.latitude,
                ev.longitude,
                ev.country_code,
                json.dumps(ev.attributes, sort_keys=True),
            )
            for ev in deduped.values()
        ]

        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO disruption_events (
                    source, event_id, idempotency_key, schema_version, category,
                    severity, title, occurred_at, ingested_at,
                    latitude, longitude, country_code, attributes_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (source, event_id) DO UPDATE SET
                    idempotency_key = EXCLUDED.idempotency_key,
                    schema_version = EXCLUDED.schema_version,
                    category = EXCLUDED.category,
                    severity = EXCLUDED.severity,
                    title = EXCLUDED.title,
                    occurred_at = EXCLUDED.occurred_at,
                    ingested_at = EXCLUDED.ingested_at,
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    country_code = EXCLUDED.country_code,
                    attributes_json = EXCLUDED.attributes_json;
                """,
                rows,
            )
        return len(rows)

    def write_dead_letters(self, dead_letters: list[DeadLetterEvent]) -> int:
        """Persist quarantined payloads for engineering diagnostics and replay."""
        if not dead_letters:
            return 0

        rows = [
            (
                str(uuid4()),
                dlq.schema_version,
                dlq.source.value,
                dlq.failed_at,
                dlq.error_type,
                dlq.error_detail,
                json.dumps(dlq.raw_payload, sort_keys=True, default=str),
            )
            for dlq in dead_letters
        ]
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO dead_letter_events (
                    dlq_id, schema_version, source, failed_at,
                    error_type, error_detail, raw_payload_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?);
                """,
                rows,
            )
        return len(rows)

    def summarize_by_source(self) -> list[tuple[str, int, int]]:
        """Return (source, total_events, max_severity) analytical breakdown."""
        with self._connect() as conn:
            return conn.execute(
                """
                SELECT source, COUNT(*) AS event_count, MAX(severity) AS max_severity
                FROM disruption_events
                GROUP BY source
                ORDER BY max_severity DESC, event_count DESC;
                """
            ).fetchall()
