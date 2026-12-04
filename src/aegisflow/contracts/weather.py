"""External boundary contract for Open-Meteo maritime supply-chain hub weather telemetry."""

from dataclasses import dataclass
from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict, Field

from aegisflow.contracts.base import (
    CanonicalDisruptionEvent,
    DisruptionCategory,
    EventSource,
)


@dataclass(frozen=True)
class SupplyChainHub:
    """Static reference coordinate for a critical global port or logistics chokepoint."""

    hub_code: str
    name: str
    country_code: str
    latitude: float
    longitude: float


DEFAULT_MARITIME_HUBS: tuple[SupplyChainHub, ...] = (
    SupplyChainHub("CNSHA", "Port of Shanghai", "CN", 31.2304, 121.4737),
    SupplyChainHub("SGSIN", "Port of Singapore", "SG", 1.2644, 103.8220),
    SupplyChainHub("NLRTM", "Port of Rotterdam", "NL", 51.9244, 4.4777),
    SupplyChainHub("USLAX", "Port of Los Angeles", "US", 33.7405, -118.2720),
    SupplyChainHub("EGSCN", "Suez Canal Chokepoint", "EG", 30.5852, 32.2654),
)


class OpenMeteoCurrentBlock(BaseModel):
    """Current weather snapshot returned by Open-Meteo using unixtime in UTC."""

    model_config = ConfigDict(extra="ignore")

    time: int = Field(gt=0, description="Observation Unix epoch in seconds (UTC)")
    temperature_2m: float
    wind_speed_10m: float = Field(ge=0.0)
    precipitation: float = Field(ge=0.0)
    weather_code: int = Field(ge=0, le=99)


class OpenMeteoLocationResponse(BaseModel):
    """Single location response object inside Open-Meteo's forecast payload."""

    model_config = ConfigDict(extra="ignore")

    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    current: OpenMeteoCurrentBlock

    @staticmethod
    def _compute_severity(wind_kmh: float, precip_mm: float, wmo_code: int) -> int:
        """Translate meteorological intensity into port/airspace disruption severity (1-5)."""
        if wind_kmh >= 85.0 or precip_mm >= 25.0 or wmo_code in (96, 99):
            return 5  # Severe storm / hail / hurricane-force gusts
        if wind_kmh >= 60.0 or precip_mm >= 12.0 or wmo_code >= 95:
            return 4  # Gale winds or thunderstorm
        if wind_kmh >= 40.0 or precip_mm >= 5.0 or wmo_code in (65, 75, 82):
            return 3  # Heavy rain/snow or strong winds slowing crane ops
        if wind_kmh >= 25.0 or precip_mm >= 1.0:
            return 2  # Moderate advisory
        return 1

    def to_canonical(self, hub: SupplyChainHub) -> CanonicalDisruptionEvent:
        """Map validated weather telemetry to a CanonicalDisruptionEvent tagged to the hub."""
        occurred_at = datetime.fromtimestamp(self.current.time, tz=UTC)
        severity = self._compute_severity(
            wind_kmh=self.current.wind_speed_10m,
            precip_mm=self.current.precipitation,
            wmo_code=self.current.weather_code,
        )
        event_id = f"{hub.hub_code}:{self.current.time}"
        idem_key = CanonicalDisruptionEvent.build_idempotency_key(
            source=EventSource.OPEN_METEO,
            event_id=event_id,
            revision_token=str(self.current.time),
        )

        return CanonicalDisruptionEvent(
            event_id=event_id,
            idempotency_key=idem_key,
            source=EventSource.OPEN_METEO,
            category=DisruptionCategory.WEATHER,
            severity=severity,
            title=(
                f"{hub.name} weather: wind={self.current.wind_speed_10m:.1f} km/h, "
                f"precip={self.current.precipitation:.1f} mm, wmo={self.current.weather_code}"
            ),
            occurred_at=occurred_at,
            latitude=hub.latitude,
            longitude=hub.longitude,
            country_code=hub.country_code,
            attributes={
                "hub_code": hub.hub_code,
                "hub_name": hub.name,
                "temperature_c": self.current.temperature_2m,
                "wind_speed_kmh": self.current.wind_speed_10m,
                "precipitation_mm": self.current.precipitation,
                "wmo_weather_code": self.current.weather_code,
                "grid_latitude": self.latitude,
                "grid_longitude": self.longitude,
            },
        )
