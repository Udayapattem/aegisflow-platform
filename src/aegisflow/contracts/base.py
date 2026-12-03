"""Canonical platform data contracts for AegisFlow ingestion and DLQ routing."""

from datetime import UTC, datetime
from enum import StrEnum
from hashlib import sha256
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EventSource(StrEnum):
    """Approved upstream event producers."""

    USGS_EARTHQUAKE = "usgs_earthquake"
    OPEN_METEO = "open_meteo"
    NOAA_ALERT = "noaa_alert"
    CISA_KEV = "cisa_kev"
    GDELT_NEWS = "gdelt_news"
    ERP_SIMULATOR = "erp_simulator"


class DisruptionCategory(StrEnum):
    """Normalized disruption taxonomy shared across all downstream marts."""

    SEISMIC = "seismic"
    WEATHER = "weather"
    CYBER = "cyber"
    GEOPOLITICAL = "geopolitical"
    LOGISTICS = "logistics"


class CanonicalDisruptionEvent(BaseModel):
    """Strict internal event envelope published to Redpanda and Bronze Delta tables."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: str = Field(default="1.0.0", pattern=r"^\d+\.\d+\.\d+$")
    event_id: str = Field(min_length=1, max_length=128)
    idempotency_key: str = Field(min_length=64, max_length=64)
    source: EventSource
    category: DisruptionCategory
    severity: int = Field(ge=1, le=5, description="1=Info, 5=Critical global impact")
    title: str = Field(min_length=1, max_length=500)
    occurred_at: datetime
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    latitude: float | None = Field(default=None, ge=-90.0, le=90.0)
    longitude: float | None = Field(default=None, ge=-180.0, le=180.0)
    country_code: str | None = Field(default=None, min_length=2, max_length=2)
    attributes: dict[str, Any] = Field(default_factory=dict)

    @field_validator("occurred_at", "ingested_at")
    @classmethod
    def ensure_utc_timezone(cls, value: datetime) -> datetime:
        """Reject naive datetimes and normalize timezone-aware timestamps to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Timestamps must be timezone-aware (UTC required).")
        return value.astimezone(UTC)

    @field_validator("country_code")
    @classmethod
    def normalize_country_code(cls, value: str | None) -> str | None:
        """Force uppercase ISO-3166 alpha-2 country codes."""
        if value is None:
            return None
        if not value.isalpha():
            raise ValueError("country_code must contain only alphabetic characters.")
        return value.upper()

    @staticmethod
    def build_idempotency_key(source: EventSource, event_id: str, revision_token: str) -> str:
        """Create deterministic SHA-256 key so replays and updates never duplicate rows."""
        raw = f"{source.value}:{event_id}:{revision_token}"
        return sha256(raw.encode("utf-8")).hexdigest()


class DeadLetterEvent(BaseModel):
    """Quarantine contract for payloads that fail validation or drift from expected schemas."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: str = Field(default="1.0.0", pattern=r"^\d+\.\d+\.\d+$")
    source: EventSource
    failed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    error_type: str = Field(min_length=1, max_length=128)
    error_detail: str = Field(min_length=1, max_length=2000)
    raw_payload: dict[str, Any]
