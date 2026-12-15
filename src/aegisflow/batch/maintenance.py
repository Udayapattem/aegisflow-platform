"""Delta Lake storage maintenance: OPTIMIZE compaction, Z-ORDER clustering, VACUUM & Time Travel."""

from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from aegisflow.observability.logging import get_structured_logger
from aegisflow.streaming.spark_session import create_lakehouse_spark_session
from aegisflow.streaming.storage import ObjectStorageConfig

MIN_SAFE_RETENTION_HOURS = 168.0  # 7 days preserves Time Travel & active long-running readers


@dataclass(frozen=True)
class MaintenanceOutcome:
    """Summary of compaction, Z-Ordering, and vacuum actions on one Delta table."""

    table_name: str
    uri: str
    files_added: int
    files_removed: int
    zorder_columns: tuple[str, ...]
    vacuumed: bool


def validate_retention_hours(retention_hours: float) -> float:
    """Enforce Delta's 7-day minimum retention guardrail unless explicitly overridden."""
    if retention_hours < MIN_SAFE_RETENTION_HOURS:
        raise ValueError(
            f"Unsafe VACUUM retention ({retention_hours}h). "
            f"Minimum allowed is {MIN_SAFE_RETENTION_HOURS}h (7 days) to protect Time Travel."
        )
    return retention_hours


def maintain_delta_table(
    spark: SparkSession,
    *,
    table_name: str,
    uri: str,
    zorder_columns: tuple[str, ...] = (),
    run_vacuum: bool = True,
    retention_hours: float = MIN_SAFE_RETENTION_HOURS,
) -> MaintenanceOutcome | None:
    """Compact small Parquet files, optionally Z-Order, and safely vacuum obsolete files."""
    if not DeltaTable.isDeltaTable(spark, uri):
        return None

    delta_table = DeltaTable.forPath(spark, uri)
    optimize_builder = delta_table.optimize()
    metrics_df = (
        optimize_builder.executeZOrderBy(*zorder_columns)
        if zorder_columns
        else optimize_builder.executeCompaction()
    )
    row = metrics_df.select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
    files_added = int(row["numFilesAdded"]) if row and row["numFilesAdded"] is not None else 0
    files_removed = int(row["numFilesRemoved"]) if row and row["numFilesRemoved"] is not None else 0

    vacuumed = False
    if run_vacuum:
        safe_hours = validate_retention_hours(retention_hours)
        delta_table.vacuum(safe_hours)
        vacuumed = True

    return MaintenanceOutcome(
        table_name=table_name,
        uri=uri,
        files_added=files_added,
        files_removed=files_removed,
        zorder_columns=zorder_columns,
        vacuumed=vacuumed,
    )


def run_lakehouse_maintenance(
    spark: SparkSession,
    *,
    storage_config: ObjectStorageConfig | None = None,
    run_vacuum: bool = True,
) -> list[MaintenanceOutcome]:
    """Run compaction, Z-Ordering, and safe vacuum across Bronze, Silver, and Gold tables."""
    cfg = storage_config or ObjectStorageConfig.from_env()
    logger = get_structured_logger("aegisflow.maintenance")

    targets: list[tuple[str, str, tuple[str, ...]]] = [
        ("bronze_disruptions", cfg.bronze_disruptions_uri(), ()),
        ("silver_disruptions", cfg.silver_disruptions_uri(), ("source", "event_id")),
        ("gold_shipment_exposure", cfg.gold_shipment_exposure_uri(), ()),
        ("gold_hub_risk_scores", cfg.gold_hub_risk_uri(), ()),
    ]

    outcomes: list[MaintenanceOutcome] = []
    for name, uri, zorder_cols in targets:
        outcome = maintain_delta_table(
            spark,
            table_name=name,
            uri=uri,
            zorder_columns=zorder_cols,
            run_vacuum=run_vacuum,
        )
        if outcome is not None:
            outcomes.append(outcome)
            logger.info(
                f"delta_maintenance_complete: {name}",
                extra={
                    "context": {
                        "files_added": outcome.files_added,
                        "files_removed": outcome.files_removed,
                        "zorder": list(outcome.zorder_columns),
                        "vacuumed": outcome.vacuumed,
                    }
                },
            )
    return outcomes


def inspect_silver_time_travel(
    spark: SparkSession,
    storage_config: ObjectStorageConfig,
) -> tuple[int, int]:
    """Demonstrate Delta Lake audit history and Time Travel comparison (v0 vs latest)."""
    silver_uri = storage_config.silver_disruptions_uri()
    dt = DeltaTable.forPath(spark, silver_uri)
    print("\n--- Silver Delta Transaction Log History (Latest 5 Commits) ---")
    dt.history(5).select("version", "timestamp", "operation").show(truncate=False)

    v0_count = spark.read.format("delta").option("versionAsOf", 0).load(silver_uri).count()
    latest_count = spark.read.format("delta").load(silver_uri).count()
    return v0_count, latest_count


if __name__ == "__main__":
    cfg = ObjectStorageConfig.from_env()
    spark_session = create_lakehouse_spark_session(
        "AegisFlow-Delta-Maintenance", storage_config=cfg
    )
    spark_session.sparkContext.setLogLevel("WARN")
    try:
        results = run_lakehouse_maintenance(spark_session, storage_config=cfg)
        for res in results:
            print(
                f"  {res.table_name:<24} added={res.files_added} removed={res.files_removed} "
                f"zorder={res.zorder_columns} vacuumed={res.vacuumed}"
            )
        v0, latest = inspect_silver_time_travel(spark_session, cfg)
        print(f"Silver Time Travel check -> versionAsOf=0 rows={v0}, latest rows={latest}")
    finally:
        spark_session.stop()
