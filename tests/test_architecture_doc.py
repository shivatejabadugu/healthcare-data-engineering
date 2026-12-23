"""Architecture doc stays honest: every diagrammed component is a real
file, every Mermaid block is well-formed enough to render, and the
grains/keys the narrative claims match the code.

An architecture diagram that names modules that do not exist is worse
than no diagram. These tests pin docs/architecture.md to the repo.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOC = (ROOT / "docs" / "architecture.md").read_text(encoding="utf-8")


def _mermaid_blocks():
    return re.findall(r"```mermaid\n(.*?)```", DOC, flags=re.DOTALL)


def test_mermaid_diagrams_cover_context_batch_streaming_model_deployment():
    blocks = _mermaid_blocks()
    assert len(blocks) >= 5
    kinds = [block.strip().splitlines()[0].strip() for block in blocks]
    assert sum(kind.startswith("flowchart") for kind in kinds) >= 3
    assert any(kind.startswith("sequenceDiagram") for kind in kinds)
    assert any(kind.startswith("erDiagram") for kind in kinds)
    for block in blocks:
        # Balanced brackets/quotes: the usual way a hand-edited Mermaid
        # block silently stops rendering on GitHub.
        assert block.count("[") == block.count("]"), block[:80]
        assert block.count("(") == block.count(")"), block[:80]
        assert block.count('"') % 2 == 0, block[:80]


def test_every_referenced_repo_path_exists():
    referenced = set(
        re.findall(
            r"`((?:src|notebooks|dags|dbt|docs|tests)/[^`\s]+)`", DOC
        )
    )
    assert referenced, "component map should reference repo paths"
    for rel in sorted(referenced):
        # Directory references (dbt/models/marts/) check as directories.
        assert (ROOT / rel).exists(), rel


def test_component_map_names_every_python_module():
    modules = sorted(
        p.name
        for p in (ROOT / "src" / "healthcare_de").glob("*.py")
        if p.name != "__init__.py"
    )
    assert modules
    for module in modules:
        assert f"src/healthcare_de/{module}" in DOC, module


def test_diagram_tables_match_notebook_table_names():
    notebooks = "\n".join(
        p.read_text(encoding="utf-8")
        for p in sorted((ROOT / "notebooks").glob("*.py"))
    )
    for table in (
        "bronze_fhir_resources",
        "dim_patient",
        "quarantine_patient",
        "quarantine_fact",
        "patient_360",
        "pmpm",
        "readmissions",
    ):
        assert table in notebooks, table
        assert table in DOC, table


def test_key_invariants_are_stated():
    # The guarantees the rest of the repo is built on; if the doc stops
    # stating them, the diagram has drifted from the design.
    for phrase in (
        "(record_type, natural_key, payload_hash)",
        "quarantine, don't drop",
        "member denominator",
        "exactly-once effect",
        "logical date",
        "scd type 2",
        "synthetic data only",
    ):
        assert phrase in DOC.lower(), phrase


def test_doc_has_no_real_endpoints_or_credentials():
    lowered = DOC.lower()
    for forbidden in ("password", "api_key", "client_secret", "https://"):
        assert forbidden not in lowered, forbidden
    assert "placeholder" in lowered
    # Unbuilt work is labelled as such, not diagrammed as existing.
    assert "what is not built yet" in lowered
