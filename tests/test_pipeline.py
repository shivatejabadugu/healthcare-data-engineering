"""Pipeline stage functions, the Airflow DAG wiring, and CI config.

The DAG test stubs ``airflow``/``pendulum`` so the wiring (task ids,
dependency order, schedule, retries) is verified in CI without
installing Airflow; the data logic itself is tested through the same
``healthcare_de.pipeline`` functions the DAG calls.
"""

import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest

from healthcare_de.pipeline import (
    batch_id_for,
    run_bronze,
    run_pipeline,
    run_quality,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
LOGICAL_DATE = "2026-01-15"


def _partition_files(base_dir):
    return {
        str(path.relative_to(base_dir)): path.read_bytes()
        for path in sorted(Path(base_dir).rglob("*"))
        if path.is_file()
    }


def test_batch_id_is_deterministic_and_validates_date():
    assert batch_id_for(LOGICAL_DATE) == "batch-2026-01-15"
    with pytest.raises(ValueError):
        batch_id_for("15-01-2026")


def test_pipeline_end_to_end(tmp_path):
    summary = run_pipeline(LOGICAL_DATE, tmp_path, patient_count=25)

    bronze = summary["bronze"]
    assert bronze["bronze_records"] == (
        bronze["patients"] + bronze["encounters"] + bronze["claims"]
    )
    assert summary["silver"]["current_patients"] == 25
    assert summary["gold"]["patient_360_rows"] == 25
    assert summary["gold"]["claim_facts"] == bronze["claims"]
    assert summary["quality"]["passed"] is True
    assert summary["quality"]["failures"] == []

    # Every stage landed its partition for the logical date.
    files = _partition_files(tmp_path)
    for expected in (
        f"bronze/logical_date={LOGICAL_DATE}/bronze.ndjson",
        f"silver/logical_date={LOGICAL_DATE}/dim_patient.json",
        f"gold/logical_date={LOGICAL_DATE}/mart_patient_360.json",
        f"gold/logical_date={LOGICAL_DATE}/mart_pmpm.json",
        f"gold/logical_date={LOGICAL_DATE}/mart_readmissions.json",
        f"quality/logical_date={LOGICAL_DATE}/reconciliation.json",
        f"quality/logical_date={LOGICAL_DATE}/reconciliation.md",
    ):
        assert expected in files, expected

    # Summaries are XCom-safe: plain JSON, no Decimal/datetime leaks.
    json.dumps(summary)


def test_pipeline_rerun_is_idempotent(tmp_path):
    """A retry/backfill of the same logical date replaces, not appends."""
    first = run_pipeline(LOGICAL_DATE, tmp_path, patient_count=25)
    first_files = _partition_files(tmp_path)
    second = run_pipeline(LOGICAL_DATE, tmp_path, patient_count=25)
    assert second == first
    assert _partition_files(tmp_path) == first_files


def test_quality_gate_fails_the_run_on_unreconciled_data(tmp_path):
    run_bronze(LOGICAL_DATE, tmp_path, patient_count=10)
    bronze_path = (
        tmp_path / "bronze" / f"logical_date={LOGICAL_DATE}" / "bronze.ndjson"
    )
    # Land a record type no layer accounts for: bronze accounting must
    # fail and the gate must raise instead of publishing.
    lines = bronze_path.read_text(encoding="utf-8").splitlines()
    rogue = json.loads(lines[0])
    rogue["record_type"] = "Observation"
    rogue["natural_key"] = "obs-rogue"
    bronze_path.write_text(
        "\n".join(lines + [json.dumps(rogue, sort_keys=True)]) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(RuntimeError, match="data-quality gate failed"):
        run_quality(LOGICAL_DATE, tmp_path)
    # The report is still written for diagnosis before the gate raises.
    report = json.loads(
        (
            tmp_path / "quality" / f"logical_date={LOGICAL_DATE}"
            / "reconciliation.json"
        ).read_text(encoding="utf-8")
    )
    assert report["passed"] is False


def _load_dag_with_stubbed_airflow(monkeypatch):
    """Import the DAG file with fake airflow/pendulum, capturing wiring."""
    captured = {"dag_kwargs": None, "task_order": []}

    def fake_dag(**kwargs):
        captured["dag_kwargs"] = kwargs

        def decorator(func):
            def wrapper():
                return func()

            return wrapper

        return decorator

    def fake_task(task_id):
        def decorator(func):
            def wrapper(*args, **kwargs):
                captured["task_order"].append(task_id)
                return {"logical_date": LOGICAL_DATE}

            return wrapper

        return decorator

    airflow = types.ModuleType("airflow")
    decorators = types.ModuleType("airflow.decorators")
    decorators.dag = fake_dag
    decorators.task = fake_task
    airflow.decorators = decorators
    pendulum = types.ModuleType("pendulum")
    pendulum.datetime = lambda *args, **kwargs: (args, kwargs)
    monkeypatch.setitem(sys.modules, "airflow", airflow)
    monkeypatch.setitem(sys.modules, "airflow.decorators", decorators)
    monkeypatch.setitem(sys.modules, "pendulum", pendulum)

    dag_path = REPO_ROOT / "dags" / "healthcare_medallion_dag.py"
    spec = importlib.util.spec_from_file_location("healthcare_medallion_dag", dag_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return captured


def test_airflow_dag_wiring(monkeypatch):
    captured = _load_dag_with_stubbed_airflow(monkeypatch)
    kwargs = captured["dag_kwargs"]
    assert kwargs["dag_id"] == "healthcare_medallion_daily"
    assert kwargs["schedule"] == "@daily"
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["default_args"]["retries"] == 2
    assert kwargs["default_args"]["depends_on_past"] is False
    # bronze -> silver -> gold -> quality, in that dependency order.
    assert captured["task_order"] == [
        "bronze_ingest",
        "silver_conform",
        "gold_marts",
        "quality_gate",
    ]


def test_ci_workflow_runs_tests_and_pipeline_smoke():
    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    if not ci_path.exists():
        # The workflow is written but cannot be pushed until the GitHub
        # App is granted the `workflows` permission (403 on tree create).
        pytest.skip("ci.yml not yet pushed: GitHub App lacks workflows permission")
    ci = ci_path.read_text(encoding="utf-8")
    assert "python -m pytest" in ci
    assert "python -m healthcare_de.pipeline" in ci
    assert "python -m healthcare_de.quality" in ci
    assert '"3.10"' in ci and '"3.12"' in ci
