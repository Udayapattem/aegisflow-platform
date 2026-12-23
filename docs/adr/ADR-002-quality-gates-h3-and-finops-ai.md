# ADR-002: Package Structure, Declarative Quality Gates, H3 Coarse-to-Fine Joins, and FinOps AI

- **Status:** Accepted
- **Date:** 2026-12-18
- **Author:** Lead Data Engineer (AegisFlow)

## 1. Context
During implementation of AegisFlow (Days 2–15), four architectural trade-offs emerged beyond `ADR-001`:
1. Packaging flat domain directories cleanly for Spark/CI imports.
2. Enforcing data quality without heavy Great Expectations dependency bloat.
3. Scaling spatial proximity joins without `O(N x M)` Haversine cross-joins.
4. Controlling LLM costs and hallucination risk on live operational streams.

## 2. Decisions
1. **`src/aegisflow/` PEP-621 Packaging + `uv.lock`:** Migrated code under `src/aegisflow/` pinned to Python 3.11 (`>=3.11,<3.12`) for Spark/Delta/H3 wheel stability.
2. **Declarative Quality Circuit Breakers + DLQ:** Replaced Great Expectations with inline Pydantic boundary contracts (`extra="ignore"` externally, `extra="forbid"` internally) plus DuckDB-backed SLI gates (`pipeline_quality_runs`) covering freshness, volume, null rate, bounds, and DLQ drift spikes.
3. **Coarse-to-Fine Uber `H3` Spatial Joins:** Indexed Silver events and shipments at `H3` resolution 3 and 5; Gold performs `O(N + M)` `grid_disk(k=2)` hash equi-joins followed by exact Haversine filtering only on candidate matches.
4. **FinOps-Gated Gemini + SQL-Grounded RAG:** Restricted Gemini (`gemini-3.5-flash-lite`) to cached GDELT classification and Gold-table RAG Root Cause Analysis, guarded by `TokenBudgetGuard` (`ai_finops_ledger`) and `assert_quality_gate_healthy()`.

## 3. Consequences
- Zero external SaaS dependencies; all unit + chaos tests run offline in < 10 seconds in GitHub Actions CI.
- Requires periodic Delta `OPTIMIZE` / `Z-ORDER` / `VACUUM (>= 168h)` maintenance (automated via `pipeline_dag.py --with-maintenance`).
