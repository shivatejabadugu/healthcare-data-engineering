"""Backfill/replay tooling: planning guards, execution, resume.

The properties that matter operationally: a dry run writes nothing,
a backfill is idempotent per logical date, a replay never touches
bronze, resume only skips dates whose outputs still exist, and a
failure stops the run loudly instead of being averaged away.
"""

import json
from pathlib import Path

import pytest

from healthcare_de.backfill import main, plan_backfill, run_backfill

REPO_ROOT = Path(__file__).resolve().parents[1]
START, END = "2026-01-13", "2026-01-15"


def _files(base_dir):
    return {
        str(path.relative_to(base_dir)): path.read_bytes()
        for path in sorted(Path(base_dir).rglob("*"))
        if path.is_file()
    }


def test_plan_is_inclusive_oldest_first():
    plan = plan_backfill(START, END)
    assert plan["logical_dates"] == ["2026-01-13", "2026-01-14", "2026-01-15"]
    assert plan["days"] == 3
    assert plan["stages"] == ["bronze", "silver", "gold", "quality"]
    assert plan["writes_bronze"] is True


def test_plan_rejects_bad_ranges_and_stage_combinations():
    with pytest.raises(ValueError, match="before start"):
        plan_backfill(END, START)
    with pytest.raises(ValueError, match="over the 366-day cap"):
        plan_backfill("2020-01-01", "2026-01-15")
    # The cap is explicit, not magic: raising it plans the range.
    assert plan_backfill("2020-01-01", "2026-01-15", max_days=3000)["days"] > 366
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        plan_backfill("13-01-2026", END)
    with pytest.raises(ValueError, match="mode must be"):
        plan_backfill(START, END, mode="rerun")
    with pytest.raises(ValueError, match="always starts at bronze"):
        plan_backfill(START, END, from_stage="silver")
    with pytest.raises(ValueError, match="never rewrites bronze"):
        plan_backfill(START, END, mode="replay", from_stage="bronze")


def test_replay_plan_starts_downstream():
    plan = plan_backfill(START, END, mode="replay")
    assert plan["stages"] == ["silver", "gold", "quality"]
    assert plan["writes_bronze"] is False
    gold_only = plan_backfill(START, END, mode="replay", from_stage="gold")
    assert gold_only["stages"] == ["gold", "quality"]


def test_dry_run_writes_nothing(tmp_path):
    report = run_backfill(START, END, tmp_path, dry_run=True, patient_count=10)
    assert report["passed"] is True
    assert report["manifest_path"] is None
    assert report["counts"] == {"planned": 3}
    assert _files(tmp_path) == {}


def test_backfill_runs_every_date_and_writes_manifest(tmp_path):
    report = run_backfill(START, END, tmp_path, patient_count=10)
    assert report["passed"] is True
    assert report["counts"] == {"succeeded": 3}
    for entry in report["dates"]:
        assert entry["completed_stages"] == ["bronze", "silver", "gold", "quality"]
        assert entry["summaries"]["quality"]["passed"] is True
    manifest = json.loads(Path(report["manifest_path"]).read_text(encoding="utf-8"))
    assert manifest["run_id"] == "backfill-2026-01-13_2026-01-15"
    assert manifest["passed"] is True
    assert manifest["parameters"] == {"seed": 42, "patient_count": 10}
    json.dumps(report)  # report is plain JSON, no leaks


def test_backfill_rerun_is_idempotent(tmp_path):
    first = run_backfill(START, END, tmp_path, patient_count=10)
    first_files = _files(tmp_path)
    second = run_backfill(START, END, tmp_path, patient_count=10)
    assert second["counts"] == {"succeeded": 3}
    assert _files(tmp_path) == first_files
    assert first["manifest_path"] == second["manifest_path"]


def test_replay_rebuilds_downstream_without_touching_bronze(tmp_path):
    run_backfill(START, END, tmp_path, patient_count=10)
    bronze_before = {
        name: data for name, data in _files(tmp_path).items()
        if name.startswith("bronze/")
    }
    # Simulate a downstream bug's damage, then replay the fix.
    silver_path = (
        tmp_path / "silver" / f"logical_date={END}" / "dim_patient.json"
    )
    silver_path.write_text("[]\n", encoding="utf-8")

    report = run_backfill(START, END, tmp_path, mode="replay")
    assert report["passed"] is True
    assert report["parameters"] == {"seed": None, "patient_count": None}
    bronze_after = {
        name: data for name, data in _files(tmp_path).items()
        if name.startswith("bronze/")
    }
    assert bronze_after == bronze_before
    assert len(json.loads(silver_path.read_text(encoding="utf-8"))) == 10


def test_replay_without_bronze_fails_loud_and_stops(tmp_path):
    report = run_backfill(START, END, tmp_path, mode="replay")
    assert report["passed"] is False
    assert report["counts"] == {"failed": 1, "not_run": 2}
    failed = report["dates"][0]
    assert failed["status"] == "failed"
    assert failed["completed_stages"] == []
    assert failed["error"]
    # The failure is in the manifest too, for the operator.
    manifest = json.loads(Path(report["manifest_path"]).read_text(encoding="utf-8"))
    assert manifest["passed"] is False


def test_continue_on_error_runs_remaining_dates(tmp_path):
    # Land bronze for the middle date only, then replay all three.
    run_backfill("2026-01-14", "2026-01-14", tmp_path, patient_count=10)
    report = run_backfill(
        START, END, tmp_path, mode="replay", continue_on_error=True
    )
    assert report["passed"] is False
    assert [entry["status"] for entry in report["dates"]] == [
        "failed", "succeeded", "failed",
    ]


def test_resume_skips_succeeded_dates_with_outputs_present(tmp_path):
    run_backfill(START, END, tmp_path, patient_count=10)
    # Damage one date's gold output: resume must re-run that date,
    # not trust the manifest blindly.
    gold_path = (
        tmp_path / "gold" / "logical_date=2026-01-14" / "mart_patient_360.json"
    )
    gold_path.unlink()

    report = run_backfill(START, END, tmp_path, patient_count=10, resume=True)
    assert report["passed"] is True
    assert [entry["status"] for entry in report["dates"]] == [
        "skipped", "succeeded", "skipped",
    ]
    assert gold_path.is_file()

    # A second resume now skips everything (skipped stays resumable).
    again = run_backfill(START, END, tmp_path, patient_count=10, resume=True)
    assert again["counts"] == {"skipped": 3}


def test_resume_refuses_manifest_with_different_parameters(tmp_path):
    run_backfill(START, END, tmp_path, patient_count=10)
    with pytest.raises(ValueError, match="different parameters"):
        run_backfill(START, END, tmp_path, patient_count=25, resume=True)


def test_cli_dry_run_and_failure_exit_codes(tmp_path, capsys):
    assert main([
        "--start", START, "--end", END,
        "--base-dir", str(tmp_path), "--dry-run",
    ]) == 0
    assert json.loads(capsys.readouterr().out)["dry_run"] is True
    assert _files(tmp_path) == {}

    # Replay with no bronze landed: exit 1, report still printed.
    assert main([
        "--start", START, "--end", END,
        "--base-dir", str(tmp_path), "--mode", "replay",
    ]) == 1
    assert json.loads(capsys.readouterr().out)["passed"] is False

    # Invalid range: exit 2 with the reason on stderr.
    assert main([
        "--start", END, "--end", START, "--base-dir", str(tmp_path),
    ]) == 2
    assert "before start" in capsys.readouterr().err


def test_backfill_doc_and_readme_stay_in_sync():
    doc = (REPO_ROOT / "docs" / "backfill.md").read_text(encoding="utf-8")
    for phrase in (
        "healthcare_de.backfill",
        "--dry-run",
        "--resume",
        "--continue-on-error",
        "never rewrites bronze",
        "manifest",
    ):
        assert phrase in doc, phrase
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert "healthcare_de.backfill" in readme
    assert "- [x] Backfill/replay tooling" in readme
