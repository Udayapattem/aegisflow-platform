"""External boundary contract and canonical mapper for USGS GeoJSON earthquake feeds."""

from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DisruptionCategory,
    EventSource,
)


class USGSProperties(BaseModel):
    """Subset of USGS GeoJSON feature properties required by AegisFlow."""

    model_config = ConfigDict(extra="ignore")

    mag: float | None = Field(default=None, ge=-2.0, le=10.5)
    place: str | None = Field(default=None, max_length=300)
    time: int = Field(gt=0, description="Event origin epoch timestamp in milliseconds")
    updated: int = Field(gt=0, description="Last revision epoch timestamp in milliseconds")
    tsunami: int = Field(default=0, ge=0, le=1)
    sig: int = Field(default=0, ge=0, description="USGS significance score (0-1000+)")
    alert: Literal["green", "yellow", "orange", "red"] | None = None
    status: str = Field(min_length=1)
    type: str = Field(min_length=1)
    url: str = Field(min_length=1)


class USGSGeometry(BaseModel):
    """GeoJSON Point geometry where coordinates are strictly [lon, lat, depth_km]."""

    model_config = ConfigDict(extra="ignore")

    type: Literal["Point"]
    coordinates: tuple[float, float, float]

    @field_validator("coordinates")
    @classmethod
    def validate_coordinate_bounds(
        cls, coords: tuple[float, float, float]
    ) -> tuple[float, float, float]:
        """Enforce GeoJSON [longitude, latitude, depth_km] physical bounds."""
        lon, lat, depth_km = coords
        if not (-180.0 <= lon <= 180.0):
            raise ValueError(f"Invalid GeoJSON longitude: {lon}")
        if not (-90.0 <= lat <= 90.0):
            raise ValueError(f"Invalid GeoJSON latitude: {lat}")
        if depth_km < -10.0 or depth_km > 1000.0:
            raise ValueError(f"Implausible seismic depth (km): {depth_km}")
        return coords

    @property
    def longitude(self) -> float:
        return self.coordinates[0]

    @property
    def latitude(self) -> float:
        return self.coordinates[1]

    @property
    def depth_km(self) -> float:
        return self.coordinates[2]


class USGSFeatureContract(BaseModel):
    """Boundary contract representing one feature object from a USGS GeoJSON FeatureCollection."""

    model_config = ConfigDict(extra="ignore")

    type: Literal["Feature"]
    id: str = Field(min_length=1, max_length=64)
    properties: USGSProperties
    geometry: USGSGeometry

    @staticmethod
    def _compute_severity(mag: float | None, alert: str | None, tsunami: int) -> int:
        """Map scientific seismic metrics to AegisFlow's 1-5 business severity scale."""
        if alert == "red" or tsunami == 1 or (mag is not None and mag >= 7.0):
            return 5
        if alert == "orange" or (mag is not None and mag >= 6.0):
            return 4
        if alert == "yellow" or (mag is not None and mag >= 5.0):
            return 3
        if mag is not None and mag >= 3.5:
            return 2
        return 1

    def to_canonical(self) -> CanonicalDisruptionEvent:
        """Transform a validated USGS boundary feature into a CanonicalDisruptionEvent."""
        occurred_at = datetime.fromtimestamp(self.properties.time / 1000.0, tz=UTC)
        updated_at = datetime.fromtimestamp(self.properties.updated / 1000.0, tz=UTC)
        severity = self._compute_severity(
            mag=self.properties.mag,
            alert=self.properties.alert,
            tsunami=self.properties.tsunami,
        )
        title = self.properties.place or f"Seismic event {self.id}"
        idem_key = CanonicalDisruptionEvent.build_idempotency_key(
            source=EventSource.USGS_EARTHQUAKE,
            event_id=self.id,
            revision_token=str(self.properties.updated),
        )

        return CanonicalDisruptionEvent(
            event_id=self.id,
            idempotency_key=idem_key,
            source=EventSource.USGS_EARTHQUAKE,
            category=DisruptionCategory.SEISMIC,
            severity=severity,
            title=title,
            occurred_at=occurred_at,
            latitude=self.geometry.latitude,
            longitude=self.geometry.longitude,
            attributes={
                "magnitude": self.properties.mag,
                "depth_km": self.geometry.depth_km,
                "tsunami_flag": bool(self.properties.tsunami),
                "pager_alert": self.properties.alert,
                "significance": self.properties.sig,
                "usgs_status": self.properties.status,
                "event_subtype": self.properties.type,
                "source_url": self.properties.url,
                "source_updated_at": updated_at.isoformat(),
            },
        )
