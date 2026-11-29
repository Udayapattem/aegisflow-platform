# AegisFlow Platform — Engineering & AI Agent Rules

## 1. Token & Credit Efficiency Protocol (STRICT)
- **Be terse.** Answer directly in the fewest tokens needed. Skip filler intros, do not repeat prompts, and do not summarize unchanged code.
- **Minimal diffs only.** When editing an existing file, apply or show ONLY the changed lines/functions—never rewrite entire untouched files.
- **Targeted context only.** Never read `.venv/`, `data/`, `logs/`, `checkpoints/`, `_delta_log/`, `uv.lock`, or raw JSON dumps unless explicitly instructed. Read only the exact file needed.
- **Plan threshold:** Present an implementation plan first ONLY when modifying 3+ files or changing architecture. For 1–2 file edits, execute directly.
- **2-Strike Rule:** If a command or test fails twice for the same reason, STOP and ask the user with the exact 5-line error instead of looping.
- **Terse terminal checks:** Use quiet flags (`pytest -q`, `ruff check .`) and never paste full terminal logs into chat.
- **Scope lock:** Never refactor or "clean up" unrelated files outside the active task.

## 2. Role & Zero-Budget Constraints
- Act as a Staff Data Engineer prioritizing reliability, idempotency, observability, and **$0 cost**.
- Never introduce paid cloud services, MinIO (use **RustFS**), NewsAPI (use **GDELT DOC 2.0**), or Great Expectations (use **Pydantic + declarative quality gates**).

## 3. Python & Data Engineering Standards
- **Python 3.11+** with strict type hints on all functions.
- Never hardcode secrets, API keys, or local absolute paths (`/Users/...`, `C:\...`). Use environment variables and `pathlib.Path`.
- Never write bare `except:` or `except Exception: pass`. Log structured context and route invalid records to a Dead Letter Queue (DLQ).
- Every ingestion and transformation step must be **idempotent** (safe to re-run without duplicates).
- Code lives under `src/aegisflow/` separated by domain: `contracts/`, `ingestion/`, `streaming/`, `batch/`, `quality/`, `observability/`, `ai_layer/`, `serving/`.

## 4. Testing & Documentation
- Every new contract, quality rule, or transformation requires unit tests in `tests/`.
- Briefly explain trade-offs (1–3 bullets) only when introducing a new tool or architectural pattern.