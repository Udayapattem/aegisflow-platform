"""Deterministic simulator generating Tier-1 suppliers and live freight GPS telemetry."""

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from aegisflow.contracts.enterprise import ActiveShipment, ShipmentStatus, SupplierNode


@dataclass(frozen=True)
class EnterpriseSnapshot:
    """Consistent point-in-time snapshot of enterprise suppliers and active shipments."""

    suppliers: list[SupplierNode]
    shipments: list[ActiveShipment]


def generate_enterprise_snapshot(
    *,
    reference_time: datetime | None = None,
    seed: int = 42,
    shipments_per_supplier: int = 3,
) -> EnterpriseSnapshot:
    """Build deterministic enterprise suppliers and in-transit shipments near global chokepoints."""
    rng = random.Random(seed)
    now = (reference_time or datetime.now(UTC)).astimezone(UTC)

    suppliers = [
        SupplierNode(
            supplier_id="SUP-101",
            name="Yangtze Precision Semiconductors",
            hub_code="CNSHA",
            country_code="CN",
            latitude=31.2304,
            longitude=121.4737,
            criticality_tier=1,
            vendor_software="SAP S/4HANA",
        ),
        SupplierNode(
            supplier_id="SUP-102",
            name="Hualien Wafer Foundry",
            hub_code="TWHUN",
            country_code="TW",
            latitude=23.9872,
            longitude=121.6015,
            criticality_tier=1,
            vendor_software="Palo Alto PAN-OS",
        ),
        SupplierNode(
            supplier_id="SUP-103",
            name="Straits Maritime Logistics",
            hub_code="SGSIN",
            country_code="SG",
            latitude=1.2644,
            longitude=103.8220,
            criticality_tier=2,
            vendor_software="Oracle NetSuite",
        ),
        SupplierNode(
            supplier_id="SUP-104",
            name="Rhine Industrial Valves",
            hub_code="NLRTM",
            country_code="NL",
            latitude=51.9244,
            longitude=4.4777,
            criticality_tier=2,
            vendor_software="Fortinet FortiGate",
        ),
        SupplierNode(
            supplier_id="SUP-105",
            name="Pacific Aerospace Composites",
            hub_code="USLAX",
            country_code="US",
            latitude=33.7405,
            longitude=-118.2720,
            criticality_tier=1,
            vendor_software="Cisco IOS XE",
        ),
        SupplierNode(
            supplier_id="SUP-106",
            name="Red Sea Container Transit",
            hub_code="EGSCN",
            country_code="EG",
            latitude=30.5852,
            longitude=32.2654,
            criticality_tier=1,
            vendor_software="Microsoft Exchange Server",
        ),
    ]

    destinations = ["USLAX", "NLRTM", "USMEM", "DEHAM", "JPYOK"]
    shipments: list[ActiveShipment] = []
    seq = 1001

    for supplier in suppliers:
        for _ in range(shipments_per_supplier):
            # Jitter ship position within ~30-90 km of hub corridor
            lat = max(-89.0, min(89.0, supplier.latitude + rng.uniform(-0.6, 0.6)))
            lon = max(-179.0, min(179.0, supplier.longitude + rng.uniform(-0.6, 0.6)))
            cargo_value = round(rng.uniform(250_000.0, 4_500_000.0), 2)
            sla_hours = rng.randint(12, 120)
            status = rng.choice([ShipmentStatus.IN_TRANSIT, ShipmentStatus.AT_PORT])

            shipments.append(
                ActiveShipment(
                    shipment_id=f"SHP-{seq}",
                    supplier_id=supplier.supplier_id,
                    origin_hub=supplier.hub_code,
                    destination_hub=rng.choice(destinations),
                    cargo_value_usd=cargo_value,
                    sla_deadline_at=now + timedelta(hours=sla_hours),
                    observed_at=now - timedelta(minutes=rng.randint(1, 25)),
                    latitude=round(lat, 5),
                    longitude=round(lon, 5),
                    status=status,
                )
            )
            seq += 1

    return EnterpriseSnapshot(suppliers=suppliers, shipments=shipments)
