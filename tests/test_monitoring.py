"""Pipeline SLA monitoring: deadlines, durations, order, retries.

The defaults are pinned to the Airflow DAG (task ids, retry count)
and to the README/docs so the SLA table cannot drift from the
pipeline it monitors.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from healthcare_de.monitoring import (
    AIRFLOW_TASK_IDS,
    DEFAULT_STAGE_SLAS,
    EXPECTED_STAGES,
    PipelineSLAConfig,
    StageRun,
    StageSLA,
    evaluate_pipeline_sla,
    load_runs,
    main,
)

ROOT = Path(__file__).resolve().parents[1]
LOGICAL_DATE = "2026-01-15"
AS_OF = datetime(2026, 1, 15, 13, 0, tzinfo=timezone.utc)


def _run(stage, start, finish=None, status="success", attempt=1,
         logical_date=LOGICAL_DATE):
    return StageRun(
        stage=stage,
        logical_date=logical_date,
        started_at=f"2026-01-15T{start}:00+00:00",
        finished_at=f"2026-01-15T{finish}:00+00:00" if finish else None,
        status=status,
        attempt=attempt,
    )


def _healthy_runs():
    return [
        _run("bronze", "00:05", "00:35"),
        _run("silver", "00:40", "01:20"),
        _run("gold", "01:25", "02:10"),
        _run("quality", "02:15", "02:30"),
    ]


def _check(report, name):
    return next(check for check in report.checks if check.name == name)


def test_healthy_run_passes_every_check():
    report = evaluate_pipeline_sla(
        _healthy_runs(), logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert report.passed
    assert report.failures == [] and report.warnings == []
    names = [check.name for check in report.checks]
    assert names == [
        "stage_completeness", "stage_status",
        "bronze_deadline", "bronze_duration",
        "silver_deadline", "silver_duration",
        "gold_deadline", "gold_duration",
        "quality_deadline", "quality_duration",
        "stage_order", "stage_attempts", "pipeline_deadline",
    ]
    assert report.stages["bronze"]["duration_minutes"] == 30
    assert report.stages["quality"]["deadline"] == "2026-01-15T12:00:00+00:00"
    assert report.stages["gold"]["airflow_task_id"] == "gold_marts"
    json.loads(report.to_json())  # JSON-safe, no datetime leaks
    assert "**Overall: PASS**" in report.to_markdown()


def test_missing_stage_warns_before_deadline_and_fails_after():
    runs = _healthy_runs()[:2]  # gold + quality never reported
    early = evaluate_pipeline_sla(
        runs, logical_date=LOGICAL_DATE,
        as_of=datetime(2026, 1, 15, 9, 0, tzinfo=timezone.utc),
    )
    assert early.passed  # warnings only: deadlines still ahead
    assert _check(early, "stage_completeness").status == "warn"
    assert _check(early, "gold_deadline").status == "warn"
    assert _check(early, "pipeline_deadline").status == "warn"

    late = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert not late.passed
    assert _check(late, "stage_completeness").status == "fail"
    assert _check(late, "gold_deadline").status == "fail"
    assert _check(late, "pipeline_deadline").status == "fail"
    assert "| gold | missing |" in late.to_markdown()


def test_failed_and_skipped_stages_fail_status():
    runs = _healthy_runs()
    runs[1] = _run("silver", "00:40", "00:55", status="failed")
    runs[2] = _run("gold", "01:25", "01:25", status="skipped")
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert not report.passed
    assert _check(report, "stage_status").status == "fail"
    assert "silver failed" in _check(report, "stage_status").detail
    assert "gold skipped" in _check(report, "stage_status").detail


def test_late_finish_fails_deadline_and_pipeline_deadline():
    runs = _healthy_runs()
    runs[3] = _run("quality", "11:45", "12:20")  # 20 min past midday
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert _check(report, "quality_deadline").status == "fail"
    assert _check(report, "quality_deadline").metrics[
        "minutes_to_deadline"] == -20
    assert _check(report, "pipeline_deadline").status == "fail"
    assert not report.passed


def test_finish_inside_last_fifth_of_window_warns():
    runs = _healthy_runs()
    # Bronze deadline 06:00; warning zone starts 04:48.
    runs[0] = _run("bronze", "04:40", "05:10")
    runs[1] = _run("silver", "05:15", "05:55")
    runs[2] = _run("gold", "06:00", "06:40")
    runs[3] = _run("quality", "06:45", "07:00")
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert report.passed
    assert _check(report, "bronze_deadline").status == "warn"
    assert "no headroom for a retry" in _check(report, "bronze_deadline").detail


def test_duration_budget_warns_then_fails():
    runs = _healthy_runs()
    runs[0] = _run("bronze", "00:05", "00:55")  # 50 of 60 min: warn
    runs[1] = _run("silver", "01:00", "02:05")  # 65 of 60 min: fail
    runs[2] = _run("gold", "02:10", "02:40")
    runs[3] = _run("quality", "02:45", "03:00")
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert _check(report, "bronze_duration").status == "warn"
    assert _check(report, "silver_duration").status == "fail"
    assert not report.passed


def test_running_stage_judged_on_elapsed_time():
    runs = _healthy_runs()[:3] + [_run("quality", "11:50", status="running")]
    on_time = evaluate_pipeline_sla(
        runs, logical_date=LOGICAL_DATE,
        as_of=datetime(2026, 1, 15, 12, 5, tzinfo=timezone.utc),
    )
    # 15 min elapsed of a 30 min budget, but past the midday deadline.
    assert _check(on_time, "quality_duration").status == "pass"
    assert _check(on_time, "quality_deadline").status == "fail"
    assert _check(on_time, "stage_status").status == "warn"
    assert _check(on_time, "pipeline_deadline").status == "fail"


def test_out_of_order_stages_fail():
    runs = _healthy_runs()
    runs[1] = _run("silver", "00:20", "01:00")  # starts during bronze
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert _check(report, "stage_order").status == "fail"
    assert "silver started before bronze finished" in _check(
        report, "stage_order").detail


def test_retry_warns_and_latest_attempt_is_judged():
    runs = [
        _run("bronze", "00:05", "00:20", status="failed", attempt=1),
        _run("bronze", "00:25", "00:55", attempt=2),
    ] + [
        _run("silver", "01:00", "01:40"),
        _run("gold", "01:45", "02:25"),
        _run("quality", "02:30", "02:45"),
    ]
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert report.passed
    assert _check(report, "stage_status").status == "pass"
    assert _check(report, "stage_attempts").status == "warn"
    assert report.stages["bronze"]["attempt"] == 2
    assert report.stages["bronze"]["attempts_total"] == 2


def test_attempts_beyond_dag_allowance_fail():
    runs = [
        _run("bronze", f"0{hour}:05", f"0{hour}:20",
             status="failed" if hour < 3 else "success", attempt=hour + 1)
        for hour in range(4)
    ] + _healthy_runs()[1:]
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert _check(report, "stage_attempts").status == "fail"
    assert not report.passed


def test_wrong_date_and_unknown_stage_records_fail_loudly():
    runs = _healthy_runs() + [
        _run("bronze", "00:05", "00:35", logical_date="2026-01-14"),
        _run("platinum", "03:00", "03:10"),
    ]
    report = evaluate_pipeline_sla(runs, logical_date=LOGICAL_DATE, as_of=AS_OF)
    assert _check(report, "run_records").status == "fail"
    assert _check(report, "run_records").metrics == {
        "mismatched_logical_date": 1, "unknown_stage": 1,
    }
    assert not report.passed


def test_stage_run_validation():
    with pytest.raises(ValueError, match="timezone"):
        StageRun("bronze", LOGICAL_DATE, "2026-01-15T00:05:00",
                 "2026-01-15T00:35:00+00:00")
    with pytest.raises(ValueError, match="before started_at"):
        _run("bronze", "00:35", "00:05")
    with pytest.raises(ValueError, match="needs finished_at"):
        _run("bronze", "00:05", status="success")
    with pytest.raises(ValueError, match="running but has finished_at"):
        _run("bronze", "00:05", "00:35", status="running")
    with pytest.raises(ValueError, match="status must be one of"):
        _run("bronze", "00:05", "00:35", status="exploded")
    with pytest.raises(ValueError, match="attempt"):
        _run("bronze", "00:05", "00:35", attempt=0)
    # Zulu suffix and non-UTC offsets normalise to UTC.
    run = StageRun("bronze", LOGICAL_DATE, "2026-01-15T05:35:00+05:30",
                   "2026-01-15T00:35:00Z")
    assert run.started_at == datetime(2026, 1, 15, 0, 5, tzinfo=timezone.utc)
    assert run.duration_minutes == 30


def test_config_validation():
    with pytest.raises(ValueError, match="unknown stage"):
        PipelineSLAConfig(stage_slas={"platinum": StageSLA(6, 60)})
    with pytest.raises(ValueError, match="increase in DAG order"):
        PipelineSLAConfig(stage_slas={
            "bronze": StageSLA(8, 60), "silver": StageSLA(6, 60),
        })
    with pytest.raises(ValueError, match="warning_fraction"):
        PipelineSLAConfig(warning_fraction=1.0)
    with pytest.raises(ValueError, match="positive"):
        StageSLA(deadline_hours=0, max_duration_minutes=60)


def test_custom_config_subset_of_stages():
    config = PipelineSLAConfig(stage_slas={
        "bronze": StageSLA(2, 30), "quality": StageSLA(4, 15),
    })
    runs = [_run("bronze", "00:05", "00:20"), _run("quality", "00:25", "00:35")]
    report = evaluate_pipeline_sla(
        runs, logical_date=LOGICAL_DATE, as_of=AS_OF, config=config
    )
    assert report.passed
    assert _check(report, "pipeline_deadline").metrics["deadline"] == (
        "2026-01-15T04:00:00+00:00"
    )


def test_cli_round_trip_and_exit_codes(tmp_path, capsys):
    payload = {"runs": [
        {
            "stage": run.stage, "logical_date": run.logical_date,
            "started_at": run.started_at.isoformat(),
            "finished_at": run.finished_at.isoformat(),
            "status": run.status, "attempt": run.attempt,
        }
        for run in _healthy_runs()
    ]}
    input_path = tmp_path / "runs.json"
    input_path.write_text(json.dumps(payload), encoding="utf-8")
    assert len(load_runs(input_path)) == 4

    out_dir = tmp_path / "out"
    code = main([
        "--input", str(input_path), "--logical-date", LOGICAL_DATE,
        "--as-of", "2026-01-15T13:00:00+00:00",
        "--output-dir", str(out_dir),
    ])
    assert code == 0
    assert json.loads(capsys.readouterr().out)["passed"] is True
    assert (out_dir / "pipeline_sla.json").exists()
    assert (out_dir / "pipeline_sla.md").exists()

    payload["runs"] = payload["runs"][:1]  # rest missing past deadline
    input_path.write_text(json.dumps(payload), encoding="utf-8")
    code = main([
        "--input", str(input_path), "--logical-date", LOGICAL_DATE,
        "--as-of", "2026-01-15T13:00:00+00:00",
    ])
    assert code == 1
    assert json.loads(capsys.readouterr().out)["passed"] is False


def test_defaults_pinned_to_dag_and_docs():
    dag = (ROOT / "dags" / "healthcare_medallion_dag.py").read_text(
        encoding="utf-8")
    for stage in EXPECTED_STAGES:
        assert f'task_id="{AIRFLOW_TASK_IDS[stage]}"' in dag
    # max_attempts = initial try + the DAG's configured retries.
    assert '"retries": 2' in dag
    assert PipelineSLAConfig().max_attempts == 3
    # Deadlines increase along the chain; quality is the midday gate
    # the pipeline's own freshness clock uses.
    deadlines = [DEFAULT_STAGE_SLAS[s].deadline_hours for s in EXPECTED_STAGES]
    assert deadlines == [6, 8, 10, 12]

    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "- [x] Monitoring/alerting: pipeline SLA checks" in readme
    assert "healthcare_de.monitoring" in readme

    doc = (ROOT / "docs" / "monitoring.md").read_text(encoding="utf-8")
    for stage in EXPECTED_STAGES:
        assert AIRFLOW_TASK_IDS[stage] in doc
        sla = DEFAULT_STAGE_SLAS[stage]
        assert f"{sla.deadline_hours:g} h" in doc
        assert f"{sla.max_duration_minutes:g} min" in doc
    # Feed-health/alert layer is built and documented alongside.
    assert "freshness" in doc and "alert payload" in doc
    assert "- [x] Monitoring/alerting: freshness" in readme
