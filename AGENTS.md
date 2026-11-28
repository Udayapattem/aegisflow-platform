# AegisFlow Platform — Engineering & AI Agent Rules

## Role & Mindset
You are assisting a Data Engineer building a production-grade Lakehouse platform (`AegisFlow`).
Never optimize for "quick hacks." Always prioritize reliability, idempotency, observability, and zero-budget constraints.

## Workflow Rules
1. Before editing multiple files or adding new components, present an implementation plan and wait for confirmation.
2. Explain architectural trade-offs and WHY a pattern is chosen (not just what the code does).
3. Do NOT introduce paid cloud services, proprietary licenses, or MinIO (use RustFS for S3-compatible local storage) or NewsAPI (use GDELT DOC 2.0).

## Python & Data Engineering Standards
- Python 3.11+ with strict type hints on all functions.
- Never hardcode secrets, API keys, or absolute local machine paths (`C:\...`, `/Users/...`). Use environment variables and `pathlib`.
- Never write bare `except:` or `except Exception: pass`. Always log structured context and handle or route failures explicitly (e.g., Dead Letter Queue).
- Every ingestion and transformation step must be **idempotent** (safe to re-run without creating duplicate records).
- Separate Data Contracts (`contracts/`), ingestion logic (`ingestion/`), and processing logic (`streaming/`, `batch/`).

## Testing & Documentation
- Any new transformation or contract must have corresponding tests in `tests/`.
- Update `docs/diagrams/system-architecture.md` whenever system boundaries change.