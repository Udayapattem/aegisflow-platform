"""Unit tests for H3 grid_disk Gold spatial joins, cyber BOM exposure, and hub scoring."""

from datetime import UTC, datetime, timedelta

import h3
from pyspark.sql import SparkSession

from aegisflow.batch.gold_job import (
    build_gold_cyber_exposure,
    build_gold_hub_risk_scores,
    build_gold_shipment_exposure,
    compute_h3_grid_disk,
)


def _local_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("AegisFlow-Gold-UnitTest")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_compute_h3_grid_disk_returns_19_cells_for_k2() -> None:
    """H3 grid_disk at k=2 must return 1 + 3*2*3 = 19 cells, or [] for None."""
    shanghai_res3 = h3.latlng_to_cell(31.2304, 121.4737, 3)
    disk = compute_h3_grid_disk(shanghai_res3, k=2)
    assert len(disk) == 19
    assert shanghai_res3 in disk
    assert compute_h3_grid_disk(None, k=2) == []


def test_gold_marts_spatial_cyber_and_hub_risk_scoring() -> None:
    """Verify H3 spatial pruning + Haversine refinement, cyber BOM join, and hub aggregation."""
    spark = _local_spark()
    try:
        now = datetime(2026, 12, 4, 22, 0, tzinfo=UTC)
        shanghai_res3 = h3.latlng_to_cell(31.2304, 121.4737, 3)
        rotterdam_res3 = h3.latlng_to_cell(51.9244, 4.4777, 3)

        silver_df = spark.createDataFrame(
            [
                (
                    "eq_shanghai",
                    "usgs_earthquake",
                    "seismic",
                    5,
                    "Major Quake near Shanghai",
                    now,
                    31.30,
                    121.50,
                    shanghai_res3,
                    "{}",
                ),
                (
                    "CVE-2026-8888",
                    "cisa_kev",
                    "cyber",
                    5,
                    "SAP S/4HANA RCE",
                    now,
                    None,
                    None,
                    None,
                    '{"vendor": "SAP", "product": "S/4HANA"}',
                ),
            ],
            schema="event_id STRING, source STRING, category STRING, severity INT, "
            "title STRING, occurred_at_ts TIMESTAMP, latitude DOUBLE, longitude DOUBLE, "
            "h3_res3 STRING, attributes_json STRING",
        )

        suppliers_df = spark.createDataFrame(
            [
                ("SUP-101", "Yangtze Semi", "CNSHA", "CN", 1, "SAP S/4HANA", shanghai_res3),
                ("SUP-104", "Rhine Valves", "NLRTM", "NL", 2, "Fortinet FortiGate", rotterdam_res3),
            ],
            schema="supplier_id STRING, name STRING, hub_code STRING, country_code STRING, "
            "criticality_tier INT, vendor_software STRING, h3_res3 STRING",
        )

        shipments_df = spark.createDataFrame(
            [
                (
                    "SHP-1001",
                    "SUP-101",
                    "CNSHA",
                    "USLAX",
                    1_000_000.0,
                    now + timedelta(hours=12),  # <= 24h -> 2.0x SLA urgency
                    31.25,
                    121.48,
                    "in_transit",
                    shanghai_res3,
                ),
                (
                    "SHP-1002",
                    "SUP-104",
                    "NLRTM",
                    "USLAX",
                    500_000.0,
                    now + timedelta(hours=96),
                    51.92,
                    4.48,
                    "in_transit",
                    rotterdam_res3,
                ),
            ],
            schema="shipment_id STRING, supplier_id STRING, origin_hub STRING, "
            "destination_hub STRING, cargo_value_usd DOUBLE, sla_deadline_at TIMESTAMP, "
            "latitude DOUBLE, longitude DOUBLE, status STRING, h3_res3 STRING",
        )

        ship_exp = build_gold_shipment_exposure(silver_df, shipments_df, suppliers_df)
        ship_rows = ship_exp.collect()
        assert len(ship_rows) == 1
        assert ship_rows[0]["shipment_id"] == "SHP-1001"
        assert ship_rows[0]["sla_urgency_multiplier"] == 2.0
        assert ship_rows[0]["financial_risk_usd"] == 2_000_000.0

        cyber_exp = build_gold_cyber_exposure(silver_df, suppliers_df)
        cyber_rows = cyber_exp.collect()
        assert len(cyber_rows) == 1
        assert cyber_rows[0]["supplier_id"] == "SUP-101"
        assert cyber_rows[0]["cve_id"] == "CVE-2026-8888"

        hub_scores = build_gold_hub_risk_scores(suppliers_df, shipments_df, ship_exp, cyber_exp)
        score_rows = {r["hub_code"]: r for r in hub_scores.collect()}
        assert score_rows["CNSHA"]["exposed_shipments"] == 1
        assert score_rows["CNSHA"]["cyber_advisory_count"] == 1
        assert score_rows["CNSHA"]["hub_risk_index"] > score_rows["NLRTM"]["hub_risk_index"]
    finally:
        spark.stop()
