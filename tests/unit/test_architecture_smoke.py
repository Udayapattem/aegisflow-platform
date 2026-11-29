"""Smoke tests validating AegisFlow package layout and runtime guarantees."""

import sys
from pathlib import Path

import aegisflow


def test_runtime_is_python_3_11() -> None:
    """Enforce Python 3.11 for downstream Spark/Delta compatibility."""
    assert sys.version_info[:2] == (3, 11)


def test_aegisflow_package_resolves_from_src() -> None:
    """Verify editable src-layout installation resolves inside src/aegisflow."""
    pkg_path = Path(aegisflow.__file__).resolve()
    assert pkg_path.parts[-3:] == ("src", "aegisflow", "__init__.py")


def test_domain_subpackages_exist() -> None:
    """Ensure core architectural boundaries are intact."""
    pkg_root = Path(aegisflow.__file__).resolve().parent
    expected_domains = [
        "contracts",
        "ingestion",
        "streaming",
        "batch",
        "quality",
        "observability",
        "ai_layer",
        "serving",
    ]
    for domain in expected_domains:
        assert (pkg_root / domain / "__init__.py").is_file(), f"Missing domain: {domain}"
