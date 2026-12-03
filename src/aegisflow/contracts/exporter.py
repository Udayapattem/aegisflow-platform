"""Export versioned Pydantic data contracts to portable JSON Schema files."""

import json
from pathlib import Path

from pydantic import BaseModel

from aegisflow.contracts.base import CanonicalDisruptionEvent, DeadLetterEvent

SCHEMA_DIR = Path(__file__).resolve().parent / "schemas"


def export_contract_schemas(output_dir: Path = SCHEMA_DIR) -> list[Path]:
    """Write deterministic JSON Schema artifacts for platform contracts."""
    output_dir.mkdir(parents=True, exist_ok=True)
    contracts: dict[str, type[BaseModel]] = {
        "canonical_disruption_v1.json": CanonicalDisruptionEvent,
        "dead_letter_v1.json": DeadLetterEvent,
    }
    written_paths: list[Path] = []
    for filename, model in contracts.items():
        target = output_dir / filename
        schema_dict = model.model_json_schema()
        target.write_text(
            json.dumps(schema_dict, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        written_paths.append(target)
    return written_paths


if __name__ == "__main__":
    paths = export_contract_schemas()
    for path in paths:
        print(f"Exported schema: {path.name}")
