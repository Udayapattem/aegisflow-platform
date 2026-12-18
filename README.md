# AegisFlow — Autonomous Global Supply Chain & Disruption Intelligence Platform

A zero-budget (**$0**), production-grade Hybrid Lakehouse and FinOps-gated AI platform correlating real-time global disruptions (**USGS Earthquakes, CISA KEV Cyber Advisories, Open-Meteo Maritime Chokepoint Weather, GDELT News**) against enterprise suppliers and live freight telemetry.

## Why This Project Exists & What Problem It Solves

Global supply chains fail silently when external risk signals (earthquakes near ports, severe maritime weather, geopolitical news, zero-day vendor CVEs) sit isolated from internal ERP supplier and shipment data. AegisFlow bridges that gap on a **$0 local + serverless stack** while solving five real production data engineering problems:

1. **Silent Schema Drift & Bad Payloads:** Upstream APIs break without warning. Strict Pydantic v2 boundary contracts quarantine malformed records into a **Dead Letter Queue (DLQ)** before they poison Lakehouse tables.
2. **Duplicate & Late-Arriving Streaming Events:** Re-runs, retries, and out-of-order feeds create duplicate exposure metrics. Idempotent Kafka producers, Spark `foreachBatch` `txnAppId`/`txnVersion`, `dropDuplicatesWithinWatermark`, and Delta ACID `MERGE` guarantee exactly-once state.
3. **Slow Spatial Proximity Joins:** Naive `O(N × M)` Haversine cross-joins collapse at scale. **Uber H3** (`grid_disk`) coarse-to-fine indexing narrows candidates in `O(N + M)` before exact distance scoring.
4. **Post-Hoc / Heavyweight Quality Checks:** Replaces heavy Great Expectations setups with inline declarative quality circuit breakers (`pipeline_quality_runs`) covering freshness, volume, null rate, bounds, and DLQ drift spikes.
5. **Runaway LLM Costs & Hallucinations:** Restricts **Gemini (`google-genai`)** to cached classification and SQL-grounded RAG Root Cause Analysis, hard-gated by `TokenBudgetGuard` (`ai_finops_ledger`) and healthy quality gates.

## Architecture Overview

- **Ingestion & Contracts (`contracts/`, `ingestion/`):** Async `httpx` + `tenacity` jittered backoff + 3-state `CircuitBreaker` + HTTP `ETag`/`304` conditional polling + strict Pydantic v2 boundary/canonical contracts with DLQ isolation.
- **Streaming Backbone (`streaming/`):** **Redpanda** (Kafka API, `acks=all`, `enable.idempotence=True`, manual consumer offset commits) + **Apache Spark Structured Streaming** writing immutable Bronze Delta tables to **RustFS** (Apache 2.0 S3 object storage).
- **Silver & Gold Lakehouse (`streaming/`, `batch/`):** **Delta Lake** (`foreachBatch` + `txnAppId`/`txnVersion` + ACID `MERGE`, 3-hour `dropDuplicatesWithinWatermark`, **Uber H3** `grid_disk` coarse-to-fine spatial joins, CISA Cyber BOM matching, `OPTIMIZE` / `Z-ORDER` / `VACUUM`, AQE).
- **Cloud Governance & Serving (`serving/`):** **DuckDB** (`read_only=True` serving layer), **Databricks Free Edition** (Unity Catalog Serverless SQL sync), and a 4-tab **Streamlit Executive Command Center**.
- **Quality, Observability & FinOps AI (`quality/`, `observability/`, `ai_layer/`):** Declarative Quality Circuit Breakers (`pipeline_quality_runs`), structured JSON logs, **Prometheus + Pushgateway + Grafana**, and **Gemini (`google-genai`)** structured classification + SQL-grounded RAG RCA gated by `TokenBudgetGuard`.

## End-to-End Repo Workflow

Running `make run-dag` executes `PipelineDAGRunner` (`src/aegisflow/batch/pipeline_dag.py`) fail-fast across 6 stages:

```text
1. 1_ingest_apis_and_publish_kafka   -> Fetch USGS, CISA KEV, Open-Meteo, GDELT + ERP simulator -> DuckDB + Redpanda
2. 2_spark_bronze_delta_stream       -> Structured Streaming from Redpanda -> immutable Bronze Delta on RustFS S3
3. 3_spark_silver_merge_h3           -> Watermarked dedup + quarantine routing + Uber H3 indexing -> Silver Delta MERGE
4. 4_spark_gold_marts_and_duckdb     -> Coarse-to-fine H3 spatial join + CISA cyber BOM + hub scores -> Gold Delta & DuckDB
5. 5_quality_gates_and_prometheus    -> Evaluate 7 quality circuit breakers -> structured JSON logs + Pushgateway metrics
6. 6_delta_optimize_zorder_vacuum    -> Delta OPTIMIZE, Z-ORDER, and safe VACUUM (>= 168h retention)
```

Downstream, `src/aegisflow/ai_layer/` enriches uncached GDELT news and powers the **Streamlit Command Center** (`src/aegisflow/serving/dashboard.py`), where operators inspect risk maps, shipment/cyber exposures, quality/FinOps ledgers, and run live SQL-grounded Gemini RCA.

### Repository Layout

```text
src/aegisflow/
├── contracts/       # Pydantic v2 external/canonical/DLQ contracts & JSON Schema exporter
├── ingestion/       # Async collectors, tenacity retries, CircuitBreaker, ERP simulator, DAG runner
├── streaming/       # Redpanda producer/topics, RustFS S3 storage, Spark Bronze & Silver jobs
├── batch/           # Gold risk marts, Delta maintenance (OPTIMIZE/Z-ORDER/VACUUM), PipelineDAGRunner
├── quality/         # Declarative DuckDB quality circuit breakers & CLI runner
├── observability/   # Structured JSON logging & Prometheus Pushgateway metrics publisher
├── ai_layer/        # FinOps TokenBudgetGuard, cached GDELT classifier, SQL-grounded Gemini RAG RCA
└── serving/         # Idempotent DuckDB landing/serving store, read-only queries, Streamlit dashboard
tests/
├── unit/            # Fast offline unit tests across all domains
└── chaos/           # Chaos drills: schema drift -> DLQ/AI block, late watermarks, duplicates, 50x bursts
infra/docker/        # Redpanda, Redpanda Console, RustFS S3, Pushgateway, Prometheus, Grafana
docs/                # Architecture Decision Records (ADRs) & Mermaid system architecture diagrams
```

## Skills & Technologies Covered

- **Data Engineering & Lakehouse:** Medallion architecture (Bronze/Silver/Gold), ACID `MERGE`, Delta Lake `OPTIMIZE`/`Z-ORDER`/`VACUUM`, Spark Structured Streaming, Adaptive Query Execution (AQE), idempotency (`txnAppId`/`txnVersion`, `acks=all`).
- **Geospatial & Analytical SQL:** Uber **H3** hierarchical indexing (`grid_disk`), Haversine blast-radius scoring, **DuckDB** columnar OLAP & Parquet marts, **Databricks Free Edition** Gold sync.
- **Reliability & Data Quality:** Pydantic v2 Data Contracts, JSON Schema generation, Dead Letter Queues (DLQ), `tenacity` jittered backoff, circuit breakers, HTTP `ETag`/`304` polling, chaos testing.
- **Observability & FinOps AI:** Prometheus, Pushgateway, Grafana provisioning, structured JSON logging, `google-genai` structured outputs, SQL-grounded RAG, daily token-budget guardrails.
- **Tooling & DevOps:** Python 3.11 (`src/` layout, strict type hints), `uv` + `uv.lock`, Docker Compose, `Makefile`, Ruff lint/format, Pytest, GitHub Actions CI.

## Quickstart (Local Mac / Linux)

```bash
# 1. Install pinned Python 3.11 toolchain & dependencies
uv sync

# 2. Start Redpanda, RustFS S3, Pushgateway, Prometheus & Grafana
make up

# 3. Run full end-to-end Lakehouse DAG (Ingest -> Bronze -> Silver -> Gold -> Quality -> Delta Optimize)
make run-dag

# 4. Launch Streamlit Executive Command Center (http://localhost:8501)
make ui

# Optional: Run linter, formatter check, and full unit + chaos test suite
make lint
make test
```

## Service Consoles

- **Streamlit Command Center:** http://localhost:8501
- **Grafana Observability:** http://localhost:3000 (`admin` / `admin`)
- **Redpanda Console:** http://localhost:8080
- **RustFS S3 Console:** http://localhost:9001 (`aegisflow_dev_key` / `aegisflow_dev_secret_2026`)

## Documentation

- [ADR-001: Hybrid Local-Lakehouse + Serverless Cloud Architecture](docs/adr/ADR-001-hybrid-lakehouse-architecture.md)
- [ADR-002: Package Structure, Declarative Quality Gates, H3 Coarse-to-Fine Joins, and FinOps AI](docs/adr/ADR-002-quality-gates-h3-and-finops-ai.md)
- [System Architecture Diagram](docs/diagrams/system-architecture.md)
