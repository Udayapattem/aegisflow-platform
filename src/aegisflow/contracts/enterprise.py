"""Internal enterprise master data and shipment telemetry contracts."""

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ShipmentStatus(StrEnum):
    """Lifecycle states of an enterprise freight shipment."""

    IN_TRANSIT = "in_transit"
    AT_PORT = "at_port"
    DELAYED = "delayed"
    DELIVERED = "delivered"


class SupplierNode(BaseModel):
    """Tier-1 manufacturing supplier with location and critical IT/ERP software stack."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    supplier_id: str = Field(pattern=r"^SUP-\d{3,}$")
    name: str = Field(min_length=1, max_length=200)
    hub_code: str = Field(min_length=3, max_length=10)
    country_code: str = Field(min_length=2, max_length=2)
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    criticality_tier: int = Field(ge=1, le=3, description="1=Single-source critical")
    vendor_software: str = Field(min_length=1, max_length=120)


class ActiveShipment(BaseModel):
    """Simulated enterprise shipment GPS + ERP order snapshot."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    shipment_id: str = Field(pattern=r"^SHP-\d{4,}$")
    supplier_id: str = Field(pattern=r"^SUP-\d{3,}$")
    origin_hub: str = Field(min_length=3, max_length=10)
    destination_hub: str = Field(min_length=3, max_length=10)
    cargo_value_usd: float = Field(gt=0.0)
    sla_deadline_at: datetime
    observed_at: datetime
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    status: ShipmentStatus

    @field_validator("sla_deadline_at", "observed_at")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        """Enforce UTC timestamps across enterprise telemetry."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Enterprise timestamps must be timezone-aware UTC.")
        return value.astimezone(UTC)
