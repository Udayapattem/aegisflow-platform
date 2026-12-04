"""Idempotent DuckDB landing store and cross-source supply-chain risk SQL engine."""

import json
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import duckdb

from aegisflow.contracts.base import CanonicalDisruptionEvent, DeadLetterEvent
from aegisflow.contracts.enterprise import ActiveShipment, SupplierNode

DEFAULT_DB_PATH = Path("data/aegisflow.duckdb")


@dataclass(frozen=True)
class SpatialExposureAlert:
    """Active freight shipment inside the physical blast radius of a live disruption."""

    shipment_id: str
    supplier_name: str
    cargo_value_usd: float
    disruption_source: str
    disruption_title: str
    severity: int
    distance_km: float


@dataclass(frozen=True)
class CyberExposureAlert:
    """Tier-1 supplier running software matched by an active CISA KEV advisory."""

    supplier_id: str
    supplier_name: str
    vendor_software: str
    cve_id: str
    severity: int
    advisory_title: str


class DuckDBLandingStore:
    """Local columnar OLAP store enforcing idempotent upserts and exposure analytics."""

    def __init__(self, db_path: Path = DEFAULT_DB_PATH) -> None:
        self.db_path = db_path
        if str(db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def _init_schema(self) -> None:
        """Create disruption, DLQ, and enterprise digital-twin tables if missing."""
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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS enterprise_suppliers (
                    supplier_id VARCHAR PRIMARY KEY,
                    name VARCHAR NOT NULL,
                    hub_code VARCHAR NOT NULL,
                    country_code VARCHAR NOT NULL,
                    latitude DOUBLE NOT NULL,
                    longitude DOUBLE NOT NULL,
                    criticality_tier INTEGER NOT NULL,
                    vendor_software VARCHAR NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS enterprise_shipments (
                    shipment_id VARCHAR PRIMARY KEY,
                    supplier_id VARCHAR NOT NULL,
                    origin_hub VARCHAR NOT NULL,
                    destination_hub VARCHAR NOT NULL,
                    cargo_value_usd DOUBLE NOT NULL,
                    sla_deadline_at TIMESTAMPTZ NOT NULL,
                    observed_at TIMESTAMPTZ NOT NULL,
                    latitude DOUBLE NOT NULL,
                    longitude DOUBLE NOT NULL,
                    status VARCHAR NOT NULL
                );
                """
            )

    def upsert_events(self, events: list[CanonicalDisruptionEvent]) -> int:
        """Idempotently upsert canonical events, deduplicating intra-batch keys first."""
        if not events:
            return 0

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

    def upsert_suppliers(self, suppliers: list[SupplierNode]) -> int:
        """Idempotently load Tier-1 enterprise supplier reference data."""
        if not suppliers:
            return 0
        deduped = {s.supplier_id: s for s in suppliers}
        rows = [
            (
                s.supplier_id,
                s.name,
                s.hub_code,
                s.country_code,
                s.latitude,
                s.longitude,
                s.criticality_tier,
                s.vendor_software,
            )
            for s in deduped.values()
        ]
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO enterprise_suppliers (
                    supplier_id, name, hub_code, country_code,
                    latitude, longitude, criticality_tier, vendor_software
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (supplier_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    hub_code = EXCLUDED.hub_code,
                    country_code = EXCLUDED.country_code,
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    criticality_tier = EXCLUDED.criticality_tier,
                    vendor_software = EXCLUDED.vendor_software;
                """,
                rows,
            )
        return len(rows)

    def upsert_shipments(self, shipments: list[ActiveShipment]) -> int:
        """Idempotently load latest shipment GPS & SLA state."""
        if not shipments:
            return 0
        deduped = {sh.shipment_id: sh for sh in shipments}
        rows = [
            (
                sh.shipment_id,
                sh.supplier_id,
                sh.origin_hub,
                sh.destination_hub,
                sh.cargo_value_usd,
                sh.sla_deadline_at,
                sh.observed_at,
                sh.latitude,
                sh.longitude,
                sh.status.value,
            )
            for sh in deduped.values()
        ]
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO enterprise_shipments (
                    shipment_id, supplier_id, origin_hub, destination_hub,
                    cargo_value_usd, sla_deadline_at, observed_at,
                    latitude, longitude, status
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (shipment_id) DO UPDATE SET
                    supplier_id = EXCLUDED.supplier_id,
                    origin_hub = EXCLUDED.origin_hub,
                    destination_hub = EXCLUDED.destination_hub,
                    cargo_value_usd = EXCLUDED.cargo_value_usd,
                    sla_deadline_at = EXCLUDED.sla_deadline_at,
                    observed_at = EXCLUDED.observed_at,
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    status = EXCLUDED.status;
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

    def compute_spatial_shipment_exposure(
        self,
        *,
        radius_km: float = 250.0,
        min_severity: int = 1,
    ) -> list[SpatialExposureAlert]:
        """Join geospatial disruptions with active shipments using Haversine distance."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                WITH distances AS (
                    SELECT
                        sh.shipment_id,
                        sup.name AS supplier_name,
                        sh.cargo_value_usd,
                        d.source AS disruption_source,
                        d.title AS disruption_title,
                        d.severity,
                        2.0 * 6371.0 * ASIN(SQRT(LEAST(1.0,
                            POWER(SIN(RADIANS(d.latitude - sh.latitude) / 2.0), 2)
                            + COS(RADIANS(sh.latitude)) * COS(RADIANS(d.latitude))
                            * POWER(SIN(RADIANS(d.longitude - sh.longitude) / 2.0), 2)
                        ))) AS distance_km
                    FROM enterprise_shipments sh
                    JOIN enterprise_suppliers sup
                        ON sh.supplier_id = sup.supplier_id
                    CROSS JOIN disruption_events d
                    WHERE d.latitude IS NOT NULL
                      AND d.longitude IS NOT NULL
                      AND d.severity >= ?
                      AND sh.status != 'delivered'
                )
                SELECT
                    shipment_id,
                    supplier_name,
                    cargo_value_usd,
                    disruption_source,
                    disruption_title,
                    severity,
                    ROUND(distance_km, 2) AS distance_km
                FROM distances
                WHERE distance_km <= ?
                ORDER BY (cargo_value_usd * severity) DESC, distance_km ASC;
                """,
                [min_severity, radius_km],
            ).fetchall()

        return [
            SpatialExposureAlert(
                shipment_id=r[0],
                supplier_name=r[1],
                cargo_value_usd=r[2],
                disruption_source=r[3],
                disruption_title=r[4],
                severity=r[5],
                distance_km=r[6],
            )
            for r in rows
        ]

    def compute_cyber_supplier_exposure(self) -> list[CyberExposureAlert]:
        """Match CISA KEV advisories against supplier critical vendor software stacks."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT
                    sup.supplier_id,
                    sup.name,
                    sup.vendor_software,
                    d.event_id,
                    d.severity,
                    d.title
                FROM enterprise_suppliers sup
                JOIN disruption_events d
                    ON d.category = 'cyber'
                WHERE LENGTH(COALESCE(json_extract_string(d.attributes_json, '$.vendor'), '')) >= 3
                  AND (
                    LOWER(sup.vendor_software) LIKE '%' ||
                        LOWER(json_extract_string(d.attributes_json, '$.vendor')) || '%'
                    OR (
                        LENGTH(COALESCE(json_extract_string(d.attributes_json, '$.product'), ''))
                            >= 3
                        AND LOWER(sup.vendor_software) LIKE '%' ||
                            LOWER(json_extract_string(d.attributes_json, '$.product')) || '%'
                    )
                  )
                ORDER BY d.severity DESC, sup.criticality_tier ASC;
                """
            ).fetchall()

        return [
            CyberExposureAlert(
                supplier_id=r[0],
                supplier_name=r[1],
                vendor_software=r[2],
                cve_id=r[3],
                severity=r[4],
                advisory_title=r[5],
            )
            for r in rows
        ]

    def sync_gold_parquet_marts(
        self, export_dir: Path = Path("data/gold_exports")
    ) -> dict[str, int]:
        """Load Spark-exported Gold Parquet marts into DuckDB serving tables."""
        mart_names = ("shipment_exposure", "cyber_exposure", "hub_risk_scores")
        counts: dict[str, int] = {}

        with self._connect() as conn:
            for mart in mart_names:
                glob_path = (export_dir / mart / "*.parquet").as_posix()
                table_name = f"gold_{mart}"
                conn.execute(
                    f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM read_parquet(?);",
                    [glob_path],
                )
                row_count = conn.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()
                counts[table_name] = int(row_count[0]) if row_count else 0

        return counts
