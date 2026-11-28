# AegisFlow System Architecture

```mermaid
flowchart LR
    subgraph Sources["1. Data Producers ($0)"]
        EXT["External Real-Time APIs<br/>(USGS, Open-Meteo, NOAA, CISA KEV, GDELT)"]
        INT["Simulated Enterprise Telemetry<br/>(ERP Orders, BOMs, GPS Shipments)"]
    end

    subgraph Gateway["2. Ingestion & Contracts"]
        COL["Async Python Collectors<br/>+ Circuit Breakers"]
        SCH["Data Contract Validation<br/>(Pydantic / Schema Registry)"]
        DLQ["Dead Letter Queue (DLQ)<br/>+ Drift Alerts"]
    end

    subgraph Stream["3. Event Backbone"]
        RP["Redpanda (Kafka API)"]
    end

    subgraph Lakehouse["4. Local Lakehouse (RustFS S3 + Spark + Delta Lake)"]
        BR["Bronze Layer<br/>(Immutable Raw JSON + Metadata)"]
        SI["Silver Layer<br/>(Deduped, Watermarked, Geo-Enriched)"]
        GO["Gold Layer<br/>(Risk Scores, SLA Exposure Marts)"]
    end

    subgraph BatchCloud["5. Orchestration & Cloud Lakehouse"]
        AF["Airflow (Batch Sync, Backfills, OPTIMIZE)"]
        DBX["Databricks Free Edition<br/>(Unity Catalog Model + Serverless SQL)"]
    end

    subgraph Intelligence["6. Quality, Observability & AI"]
        OBS["Great Expectations + Prometheus + Grafana"]
        AI["Gemini Flash / Flash-Lite<br/>(Classification, Summarization, RAG RCA)"]
        UI["Streamlit Command Center<br/>(Querying Gold via DuckDB)"]
    end

    EXT --> COL --> SCH
    INT --> SCH
    SCH -->|Valid| RP
    SCH -->|Invalid / Drift| DLQ
    RP --> BR --> SI --> GO
    AF --> SI
    AF --> GO
    GO -->|Curated Sync| DBX
    GO --> OBS
    GO --> AI --> UI
    GO --> UI