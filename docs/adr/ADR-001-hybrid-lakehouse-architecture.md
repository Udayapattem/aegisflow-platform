# ADR-001: Hybrid Local-Lakehouse + Serverless Cloud Architecture

- **Status:** Accepted
- **Date:** 2026-11-27
- **Author:** Lead Data Engineer (AegisFlow)

## 1. Context & Constraints
We are building **AegisFlow**, an Autonomous Global Supply Chain & Disruption Risk Intelligence Platform that correlates real-time external disruption feeds with simulated internal enterprise ERP/logistics telemetry.

Constraints:
- **Zero Budget ($0):** No paid cloud compute, paid Kafka clusters, or commercial API subscriptions.
- **Databricks Free Edition Reality:** Legacy Community Edition was retired in Jan 2026. Databricks Free Edition is serverless-only, enforces daily quotas and outbound internet restrictions, and does not expose the classic Spark UI or allow continuous local Kafka streaming.
- **2026 Ecosystem Reality:** MinIO Community Edition was archived in 2026; NewsAPI free tier enforces a 24-hour delay and localhost limits.

## 2. Decision
We adopt a **Hybrid Lakehouse Architecture**:
1. **Local Distributed Streaming & Lakehouse Engine:** Docker Compose running **Redpanda** (Kafka-compatible broker + Schema Registry), **RustFS** (Apache 2.0 S3-compatible object storage), **Apache Spark + Delta Lake** (for Structured Streaming, watermarking, ACID transactions, and Spark UI debugging), and **DuckDB** (fast local OLAP over Gold tables).
2. **Cloud Serverless Analytical Governance:** **Databricks Free Edition** receives curated Gold snapshots for serverless SQL Warehousing, BI dashboards, and Unity Catalog governance modeling.
3. **Zero-Cost Live External APIs:** USGS Earthquakes (GeoJSON), Open-Meteo & NOAA NWS (Weather/Alerts), CISA KEV (Cyber Advisories), and GDELT DOC 2.0 (Global News, 15-min refresh)—paired with a local Python generator for enterprise ERP orders, supplier BOMs, and shipment GPS telemetry.
4. **FinOps-Constrained AI Layer:** Google AI Studio (**Gemini Flash / Flash-Lite** free tier) strictly gated behind deterministic pre-filtering, batching, and circuit breakers.

## 3. Alternatives Considered
1. **100% Databricks Free Edition:** Rejected because continuous streaming from local brokers and low-level Spark UI executor/shuffle tuning are unavailable in the serverless free tier.
2. **Simple Python + PostgreSQL Cron Pipeline:** Rejected because it fails to simulate distributed streaming replayability (Kafka offsets), S3 storage-compute decoupling, schema evolution in Lakehouse formats, or petabyte-scale partitioning patterns.

## 4. Consequences & Trade-offs
- **Pros:** 100% $0 cost; full visibility into Spark UI, Kafka consumer lag, and S3 object storage mechanics; realistic hybrid cloud/on-prem governance.
- **Cons / Risks:** Local RAM/CPU limits require careful container sizing (mitigated by choosing lightweight C++/Rust tools like Redpanda and RustFS over heavy JVM ZooKeeper + MinIO stacks). Requires an explicit sync boundary between local Gold Delta/Parquet and Databricks.