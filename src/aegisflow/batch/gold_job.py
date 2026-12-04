"""Batch Gold Lakehouse job: H3 grid_disk spatial joins, cyber BOM exposure, and hub scores."""

from pathlib import Path

import h3
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from aegisflow.ingestion.erp_simulator import generate_enterprise_snapshot
from aegisflow.serving.duckdb_store import DuckDBLandingStore
from aegisflow.streaming.spark_session import create_lakehouse_spark_session
from aegisflow.streaming.storage import ObjectStorageConfig, ensure_bucket_exists


def compute_h3_grid_disk(cell: str | None, k: int = 2) -> list[str]:
    """Return H3 neighbor disk cells (19 cells at k=2) for O(1) spatial hash joins."""
    if not cell:
        return []
    return list(h3.grid_disk(cell, k))


def sync_enterprise_reference_tables(
    spark: SparkSession,
    storage_config: ObjectStorageConfig,
) -> tuple[DataFrame, DataFrame]:
    """Write H3-indexed supplier and shipment reference DataFrames into Silver Delta tables."""
    snapshot = generate_enterprise_snapshot()
    h3_res3_udf = F.udf(
        lambda lat, lon: h3.latlng_to_cell(lat, lon, 3) if lat is not None else None,
        StringType(),
    )
    h3_res5_udf = F.udf(
        lambda lat, lon: h3.latlng_to_cell(lat, lon, 5) if lat is not None else None,
        StringType(),
    )

    sup_rows = [s.model_dump() for s in snapshot.suppliers]
    suppliers_df = (
        spark.createDataFrame(sup_rows)
        .withColumn("h3_res3", h3_res3_udf(F.col("latitude"), F.col("longitude")))
        .withColumn("h3_res5", h3_res5_udf(F.col("latitude"), F.col("longitude")))
    )

    ship_rows = [{**sh.model_dump(), "status": sh.status.value} for sh in snapshot.shipments]
    shipments_df = (
        spark.createDataFrame(ship_rows)
        .withColumn("h3_res3", h3_res3_udf(F.col("latitude"), F.col("longitude")))
        .withColumn("h3_res5", h3_res5_udf(F.col("latitude"), F.col("longitude")))
    )

    suppliers_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        storage_config.silver_suppliers_uri()
    )
    shipments_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        storage_config.silver_shipments_uri()
    )

    return (
        spark.read.format("delta").load(storage_config.silver_suppliers_uri()),
        spark.read.format("delta").load(storage_config.silver_shipments_uri()),
    )


def build_gold_shipment_exposure(
    silver_events_df: DataFrame,
    shipments_df: DataFrame,
    suppliers_df: DataFrame,
    *,
    radius_km: float = 250.0,
    disk_k: int = 2,
) -> DataFrame:
    """Coarse-to-fine spatial join: H3 res3 grid_disk equi-join followed by Haversine filter."""
    disk_udf = F.udf(lambda cell: compute_h3_grid_disk(cell, disk_k), ArrayType(StringType()))

    geo_events = (
        silver_events_df.filter(
            F.col("h3_res3").isNotNull()
            & F.col("latitude").isNotNull()
            & F.col("longitude").isNotNull()
        )
        .withColumn("candidate_h3_res3", F.explode(disk_udf(F.col("h3_res3"))))
        .select(
            F.col("event_id").alias("disruption_event_id"),
            F.col("source").alias("disruption_source"),
            F.col("category").alias("disruption_category"),
            F.col("severity").alias("disruption_severity"),
            F.col("title").alias("disruption_title"),
            F.col("occurred_at_ts").alias("disruption_occurred_at"),
            F.col("latitude").alias("d_lat"),
            F.col("longitude").alias("d_lon"),
            F.col("candidate_h3_res3"),
        )
    )

    active_shipments = shipments_df.filter(F.col("status") != "delivered").alias("sh")
    joined = active_shipments.join(
        geo_events.alias("ev"),
        F.col("sh.h3_res3") == F.col("ev.candidate_h3_res3"),
        how="inner",
    ).join(
        F.broadcast(suppliers_df).alias("sup"),
        F.col("sh.supplier_id") == F.col("sup.supplier_id"),
        how="inner",
    )

    # Exact spherical refinement removes hexagon-corner overreach outside radius_km
    d_lat_r = F.radians(F.col("ev.d_lat") - F.col("sh.latitude"))
    d_lon_r = F.radians(F.col("ev.d_lon") - F.col("sh.longitude"))
    a_expr = F.pow(F.sin(d_lat_r / 2.0), 2) + (
        F.cos(F.radians(F.col("sh.latitude")))
        * F.cos(F.radians(F.col("ev.d_lat")))
        * F.pow(F.sin(d_lon_r / 2.0), 2)
    )
    haversine_km = 2.0 * 6371.0 * F.asin(F.sqrt(F.least(F.lit(1.0), a_expr)))

    hours_to_sla = (
        F.unix_timestamp(F.col("sh.sla_deadline_at")) - F.unix_timestamp(F.current_timestamp())
    ) / 3600.0
    sla_multiplier = (
        F.when(hours_to_sla <= 24.0, F.lit(2.0))
        .when(hours_to_sla <= 72.0, F.lit(1.5))
        .otherwise(F.lit(1.0))
    )

    return (
        joined.withColumn("distance_km", F.round(haversine_km, 2))
        .filter(F.col("distance_km") <= radius_km)
        .withColumn("sla_urgency_multiplier", sla_multiplier)
        .withColumn(
            "financial_risk_usd",
            F.round(
                F.col("sh.cargo_value_usd")
                * (F.col("ev.disruption_severity") / 5.0)
                * F.col("sla_urgency_multiplier"),
                2,
            ),
        )
        .select(
            F.col("sh.shipment_id"),
            F.col("sh.supplier_id"),
            F.col("sup.name").alias("supplier_name"),
            F.col("sh.origin_hub"),
            F.col("sh.destination_hub"),
            F.col("sh.cargo_value_usd"),
            F.col("sh.sla_deadline_at"),
            F.col("ev.disruption_event_id"),
            F.col("ev.disruption_source"),
            F.col("ev.disruption_category"),
            F.col("ev.disruption_severity"),
            F.col("ev.disruption_title"),
            F.col("ev.disruption_occurred_at"),
            "distance_km",
            "sla_urgency_multiplier",
            "financial_risk_usd",
            F.current_timestamp().alias("gold_computed_at"),
        )
    )


def build_gold_cyber_exposure(silver_events_df: DataFrame, suppliers_df: DataFrame) -> DataFrame:
    """Correlate CISA KEV cyber advisories against Tier-1 supplier software stacks."""
    cyber_events = (
        silver_events_df.filter(F.col("category") == "cyber")
        .withColumn("cve_vendor", F.get_json_object(F.col("attributes_json"), "$.vendor"))
        .withColumn("cve_product", F.get_json_object(F.col("attributes_json"), "$.product"))
        .filter(F.length(F.coalesce(F.col("cve_vendor"), F.lit(""))) >= 3)
    )

    matched = (
        F.broadcast(suppliers_df)
        .alias("sup")
        .join(
            cyber_events.alias("ev"),
            F.lower(F.col("sup.vendor_software")).contains(F.lower(F.col("ev.cve_vendor")))
            | (
                (F.length(F.coalesce(F.col("ev.cve_product"), F.lit(""))) >= 3)
                & F.lower(F.col("sup.vendor_software")).contains(F.lower(F.col("ev.cve_product")))
            ),
            how="inner",
        )
    )

    return matched.select(
        F.col("sup.supplier_id"),
        F.col("sup.name").alias("supplier_name"),
        F.col("sup.hub_code"),
        F.col("sup.criticality_tier"),
        F.col("sup.vendor_software"),
        F.col("ev.event_id").alias("cve_id"),
        F.col("ev.severity"),
        F.col("ev.title").alias("advisory_title"),
        F.col("ev.occurred_at_ts").alias("advisory_date"),
        F.current_timestamp().alias("gold_computed_at"),
    )


def build_gold_hub_risk_scores(
    suppliers_df: DataFrame,
    shipments_df: DataFrame,
    shipment_exposure_df: DataFrame,
    cyber_exposure_df: DataFrame,
) -> DataFrame:
    """Compute composite 0-100 risk score and financial exposure per global supply-chain hub."""
    hub_base = (
        suppliers_df.alias("sup")
        .join(shipments_df.alias("sh"), "supplier_id", "left")
        .groupBy(F.col("sup.hub_code"), F.col("sup.country_code"))
        .agg(
            F.countDistinct("sup.supplier_id").alias("supplier_count"),
            F.countDistinct("sh.shipment_id").alias("total_active_shipments"),
            F.coalesce(F.sum("sh.cargo_value_usd"), F.lit(0.0)).alias("total_hub_cargo_usd"),
        )
    )

    spatial_agg = shipment_exposure_df.groupBy(F.col("origin_hub").alias("hub_code")).agg(
        F.countDistinct("shipment_id").alias("exposed_shipments"),
        F.countDistinct("disruption_event_id").alias("spatial_disruption_count"),
        F.max("disruption_severity").alias("max_spatial_severity"),
        F.round(F.sum("financial_risk_usd"), 2).alias("total_financial_risk_usd"),
    )

    cyber_agg = cyber_exposure_df.groupBy("hub_code").agg(
        F.countDistinct("cve_id").alias("cyber_advisory_count"),
        F.max("severity").alias("max_cyber_severity"),
    )

    joined = (
        hub_base.join(spatial_agg, "hub_code", "left")
        .join(cyber_agg, "hub_code", "left")
        .fillna(
            {
                "exposed_shipments": 0,
                "spatial_disruption_count": 0,
                "max_spatial_severity": 0,
                "total_financial_risk_usd": 0.0,
                "cyber_advisory_count": 0,
                "max_cyber_severity": 0,
            }
        )
    )

    max_sev = F.greatest(F.col("max_spatial_severity"), F.col("max_cyber_severity"))
    exposure_ratio = F.when(
        F.col("total_active_shipments") > 0,
        F.col("exposed_shipments") / F.col("total_active_shipments"),
    ).otherwise(F.lit(0.0))

    raw_index = (max_sev * 12.0) + (exposure_ratio * 25.0) + (F.col("cyber_advisory_count") * 8.0)

    return (
        joined.withColumn("max_severity", max_sev)
        .withColumn("hub_risk_index", F.round(F.least(F.lit(100.0), raw_index), 1))
        .withColumn("gold_computed_at", F.current_timestamp())
        .orderBy(F.col("hub_risk_index").desc(), F.col("total_financial_risk_usd").desc())
    )


def run_gold_pipeline(
    spark: SparkSession,
    *,
    storage_config: ObjectStorageConfig | None = None,
    export_dir: Path = Path("data/gold_exports"),
    duckdb_path: Path = Path("data/aegisflow.duckdb"),
) -> dict[str, int]:
    """Execute end-to-end Silver -> Gold Delta pipeline, Parquet export, and DuckDB sync."""
    cfg = storage_config or ObjectStorageConfig.from_env()
    ensure_bucket_exists(cfg)

    silver_events = spark.read.format("delta").load(cfg.silver_disruptions_uri())
    suppliers_df, shipments_df = sync_enterprise_reference_tables(spark, cfg)

    ship_exposure = build_gold_shipment_exposure(silver_events, shipments_df, suppliers_df).cache()
    cyber_exposure = build_gold_cyber_exposure(silver_events, suppliers_df).cache()
    hub_scores = build_gold_hub_risk_scores(
        suppliers_df, shipments_df, ship_exposure, cyber_exposure
    ).cache()

    marts = {
        "shipment_exposure": (ship_exposure, cfg.gold_shipment_exposure_uri()),
        "cyber_exposure": (cyber_exposure, cfg.gold_cyber_exposure_uri()),
        "hub_risk_scores": (hub_scores, cfg.gold_hub_risk_uri()),
    }

    try:
        for mart_name, (df, delta_uri) in marts.items():
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
                delta_uri
            )
            local_target = (export_dir / mart_name).resolve()
            local_target.mkdir(parents=True, exist_ok=True)
            df.coalesce(1).write.mode("overwrite").parquet(local_target.as_uri())

        duck_store = DuckDBLandingStore(db_path=duckdb_path)
        return duck_store.sync_gold_parquet_marts(export_dir=export_dir)
    finally:
        ship_exposure.unpersist()
        cyber_exposure.unpersist()
        hub_scores.unpersist()


if __name__ == "__main__":
    cfg = ObjectStorageConfig.from_env()
    spark_session = create_lakehouse_spark_session("AegisFlow-Gold-Batch", storage_config=cfg)
    spark_session.sparkContext.setLogLevel("WARN")
    try:
        counts = run_gold_pipeline(spark_session, storage_config=cfg)
        print(f"Gold Marts synced to Delta (RustFS) + DuckDB: {counts}")
        spark_session.read.format("delta").load(cfg.gold_hub_risk_uri()).show(truncate=False)
    finally:
        spark_session.stop()
