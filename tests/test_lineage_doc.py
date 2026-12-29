"""Pin docs/lineage.md to the code so lineage cannot drift silently.

Every Delta table declared in sql/delta, every data contract, every
notebook, and every dbt model/source must appear in the lineage doc,
and the core source-to-gold edges must stay in the graph.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = (ROOT / "docs" / "lineage.md").read_text(encoding="utf-8")


def test_every_delta_table_is_in_lineage_doc():
    tables = set()
    for sql in (ROOT / "sql" / "delta").glob("*.sql"):
        tables.update(
            re.findall(
                r"CREATE TABLE IF NOT EXISTS (healthcare\.[a-z_]+\.[a-z_]+)",
                sql.read_text(encoding="utf-8"),
            )
        )
    assert len(tables) == 7, tables
    for table in sorted(tables):
        assert table in DOC, f"{table} missing from docs/lineage.md"


def test_every_contract_is_in_lineage_doc():
    contract_ids = set()
    for contract in (ROOT / "contracts").glob("*.yaml"):
        match = re.search(
            r"^contract_id:\s*(\S+)", contract.read_text(encoding="utf-8"), re.M
        )
        assert match, contract
        contract_ids.add(match.group(1))
    assert len(contract_ids) == 10, contract_ids
    for contract_id in sorted(contract_ids):
        assert contract_id in DOC, f"{contract_id} missing from lineage doc"


def test_every_notebook_and_dbt_model_is_in_lineage_doc():
    for notebook in sorted((ROOT / "notebooks").glob("*.py")):
        assert notebook.name in DOC, f"{notebook.name} missing from lineage doc"
    for model in sorted((ROOT / "dbt" / "models").rglob("*.sql")):
        assert model.stem in DOC, f"dbt model {model.stem} missing from lineage doc"
    sources = (ROOT / "dbt" / "models" / "sources.yml").read_text(encoding="utf-8")
    # Table entries sit at 6-space indent; columns are deeper.
    for source_table in re.findall(r"^      - name: (\w+)", sources, re.M):
        assert source_table in DOC, f"dbt source {source_table} missing"


def test_core_edges_and_merge_keys_documented():
    for needle in (
        "```mermaid",
        "(record_type, natural_key, payload_hash)",
        "patient_key",
        "service_month",
        "readmission_encounter_id",
        "days_since_discharge",
        "member_months",
        "quarantine_patient",
        "quarantine_fact",
        "system.access.table_lineage",
        "system.access.column_lineage",
        "healthcare_de.quality.build_reconciliation",
        "docs/powerbi.md",
        "sql/governance/01_phi_masks_and_row_filters.sql",
    ):
        assert needle in DOC, needle


def test_lineage_doc_has_no_secrets_or_real_endpoints():
    lowered = DOC.lower()
    for banned in ("password", "secret_key", "access_key", "adb-", "azuredatabricks.net"):
        assert banned not in lowered, banned
    assert "synthetic data only" in lowered
