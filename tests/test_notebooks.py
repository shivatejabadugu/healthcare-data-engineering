"""Static checks for the Databricks notebooks (no Spark required).

Notebooks are Databricks source-format .py files. These tests import the
pure helpers, verify the notebook structure markers, and guard the
placeholders-only rule: no credentials, account ids, or real endpoints.
"""

import importlib.util
import re
from pathlib import Path

import pytest

NOTEBOOKS = Path(__file__).resolve().parents[1] / "notebooks"
BRONZE = NOTEBOOKS / "01_bronze_ingestion.py"
SILVER = NOTEBOOKS / "02_silver_conformance.py"


def _load(path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_bronze_notebook_is_databricks_source_format():
    text = BRONZE.read_text(encoding="utf-8")
    assert text.startswith("# Databricks notebook source")
    assert "# COMMAND ----------" in text
    assert "# MAGIC %md" in text
    compile(text, str(BRONZE), "exec")  # valid Python, MAGIC lines are comments


def test_qualified_table_validates_identifiers():
    nb = _load(BRONZE)
    assert nb.qualified_table("healthcare", "bronze") == (
        "healthcare.bronze.bronze_fhir_resources"
    )
    for bad in ("health-care", "bronze; DROP TABLE x", "", "1abc", "a b"):
        with pytest.raises(ValueError):
            nb.qualified_table(bad, "bronze")


def test_merge_condition_keys_on_replay_identity():
    nb = _load(BRONZE)
    condition = nb.merge_condition()
    for column in ("record_type", "natural_key", "payload_hash"):
        assert f"target.{column} = source.{column}" in condition


def test_bronze_columns_cover_ingestion_metadata():
    nb = _load(BRONZE)
    assert nb.BRONZE_COLUMNS == [
        "batch_id", "source_system", "ingested_at", "ingested_date",
        "record_type", "natural_key", "payload_hash", "payload",
    ]


def test_silver_notebook_is_databricks_source_format():
    text = SILVER.read_text(encoding="utf-8")
    assert text.startswith("# Databricks notebook source")
    assert "# COMMAND ----------" in text
    assert "# MAGIC %md" in text
    compile(text, str(SILVER), "exec")


def test_silver_qualified_tables_and_merge_keys():
    nb = _load(SILVER)
    assert nb.qualified_table("healthcare", "silver", nb.DIM_PATIENT_TABLE) == (
        "healthcare.silver.dim_patient"
    )
    assert nb.qualified_table(
        "healthcare", "silver", nb.QUARANTINE_TABLE
    ) == "healthcare.silver.quarantine_patient"
    for bad in ("silver; DROP TABLE x", "", "a b"):
        with pytest.raises(ValueError):
            nb.qualified_table("healthcare", bad, nb.DIM_PATIENT_TABLE)
    assert nb.dim_patient_merge_condition() == (
        "target.patient_key = source.patient_key"
    )
    condition = nb.quarantine_merge_condition()
    for column in ("record_type", "natural_key", "payload_hash"):
        assert f"target.{column} = source.{column}" in condition


def test_silver_rules_match_python_module():
    """Notebook validation must not drift from healthcare_de.silver."""
    import sys

    sys.path.insert(0, str(NOTEBOOKS.parent / "src"))
    from healthcare_de import silver

    nb = _load(SILVER)
    assert nb.TRACKED_ATTRIBUTES == silver.TRACKED_ATTRIBUTES
    assert set(nb.VALID_GENDERS) == silver.VALID_GENDERS
    # Same reasons, same first-failure order as _patient_observation.
    assert nb.QUARANTINE_REASONS == (
        "missing_patient_id",
        "missing_patient_name",
        "invalid_birth_date",
        "birth_date_after_ingestion",
        "invalid_gender",
    )
    assert nb.DIM_PATIENT_COLUMNS == [
        "patient_key", "patient_id", "given_name", "family_name",
        "birth_date", "gender", "effective_from", "effective_to",
        "is_current", "source_system",
    ]
    assert nb.QUARANTINE_COLUMNS == [
        "record_type", "natural_key", "payload_hash", "batch_id",
        "source_system", "ingested_at", "reason",
    ]


def test_notebooks_contain_no_secrets_or_real_endpoints():
    secret_patterns = [
        r"AKIA[0-9A-Z]{16}",               # AWS access key id
        r"-----BEGIN [A-Z ]*PRIVATE KEY",  # PEM private key
        r"(?i)(password|secret|token)\s*=\s*['\"][^'\"]+['\"]",
        r"\b\d{12}\b",                     # AWS-account-id-shaped number
        r"https?://(?!example\.)[a-z0-9.-]+\.(com|net|io|cloud)\b",
    ]
    for path in sorted(NOTEBOOKS.glob("*.py")):
        text = path.read_text(encoding="utf-8")
        for pattern in secret_patterns:
            assert not re.search(pattern, text), f"{path.name}: {pattern}"
