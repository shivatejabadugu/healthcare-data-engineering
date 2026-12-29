"""Pipeline SLA monitoring for the daily medallion run.

The quality gate (``healthcare_de.quality``) answers "is the data
right?"; this module answers the operational question that comes
first: "did every stage run, in order, and finish in time?"  It
evaluates stage-run metadata -- the same four stages the Airflow DAG
schedules (bronze -> silver -> gold -> quality) -- against explicit
SLAs and renders a pass/warn/fail report in the same shape as the
reconciliation report.

Checks, per logical date:

1. **Completeness** -- every expected stage has a run record.  A
   missing stage is a warning while its deadline is still ahead
   (the run may simply not have reached it) and a failure once the
   deadline has passed.
2. **Status** -- the latest attempt of each stage succeeded.  Failed
   or skipped stages fail; a stage still running warns (or fails via
   its deadline check once overdue).
3. **Stage deadlines** -- each stage finishes by its deadline,
   expressed in hours after midnight UTC on the logical date.
   Finishing inside the last 20% of the window warns: the SLA was
   met, but with no headroom left for a retry.
4. **Stage durations** -- each stage's runtime stays within its
   budget; over 80% of budget warns, over budget fails.  A running
   stage is judged on elapsed time so far.
5. **Order** -- stages start in DAG order and a stage never starts
   before its predecessor finished (the DAG is a strict chain).
6. **Attempts** -- retries are visible, not free: any retry warns,
   and more attempts than the DAG allows (initial try + 2 retries)
   fails.
7. **Pipeline deadline** -- the quality gate (the last stage) has
   succeeded by the overall deadline; this is the timestamp
   downstream consumers actually depend on.

Retries: when several attempts of a stage are supplied, the latest
attempt (highest attempt number, then latest start) is the one
judged for status/deadline/duration, and earlier attempts count
toward the attempts check.  Run records for a different logical
date, or for an unknown stage, fail rather than being ignored --
silently dropping them is how a typo'd stage name hides a missing
stage.

The evaluation clock (``as_of``) is always a parameter, never
``now()``, so a report is reproducible for a given input.  Run
metadata carries no patient data: stage names, timestamps, statuses,
and attempt numbers only.

The same module judges the landed data itself
(``evaluate_feed_health``): per-feed freshness against the contract
SLAs (24 h daily batch, 1 h HL7 ADT lateness) and volume anomaly
against the median of prior logical dates, so a feed that ran on
time but landed empty or double-counted still fails loudly.
``build_alert_payload`` turns any non-pass checks from either
report into one vendor-neutral, deduplicated alert payload (no
endpoints or credentials; routing is the caller's job).
Synthetic data only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import statistics
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Mapping

from healthcare_de.quality import FAIL, PASS, WARN, Check

EXPECTED_STAGES = ("bronze", "silver", "gold", "quality")

# Stage name -> Airflow task id in dags/healthcare_medallion_dag.py.
AIRFLOW_TASK_IDS = {
    "bronze": "bronze_ingest",
    "silver": "silver_conform",
    "gold": "gold_marts",
    "quality": "quality_gate",
}

STATUSES = ("success", "failed", "running", "skipped")


@dataclass(frozen=True)
class StageSLA:
    """One stage's deadline and runtime budget.

    ``deadline_hours`` is measured from midnight UTC on the logical
    date; ``max_duration_minutes`` caps a single attempt's runtime.
    """

    deadline_hours: float
    max_duration_minutes: float

    def __post_init__(self) -> None:
        if self.deadline_hours <= 0:
            raise ValueError("deadline_hours must be positive")
        if self.max_duration_minutes <= 0:
            raise ValueError("max_duration_minutes must be positive")


# Bronze lands first and the quality gate is the consumer-facing
# deadline at midday, matching the logical-date clock the pipeline
# itself uses (bronze ingested_at = logical-date midnight, quality
# freshness judged as of midday).  Budgets leave room for the DAG's
# two retries inside each deadline window.
DEFAULT_STAGE_SLAS: dict[str, StageSLA] = {
    "bronze": StageSLA(deadline_hours=6, max_duration_minutes=60),
    "silver": StageSLA(deadline_hours=8, max_duration_minutes=60),
    "gold": StageSLA(deadline_hours=10, max_duration_minutes=60),
    "quality": StageSLA(deadline_hours=12, max_duration_minutes=30),
}


@dataclass(frozen=True)
class PipelineSLAConfig:
    """SLA configuration for one pipeline evaluation."""

    stage_slas: Mapping[str, StageSLA] = field(
        default_factory=lambda: dict(DEFAULT_STAGE_SLAS)
    )
    warning_fraction: float = 0.8
    # Initial try + the DAG's 2 retries (default_args in the DAG).
    max_attempts: int = 3

    def __post_init__(self) -> None:
        if not self.stage_slas:
            raise ValueError("stage_slas must not be empty")
        unknown = sorted(set(self.stage_slas) - set(EXPECTED_STAGES))
        if unknown:
            raise ValueError(f"unknown stage(s) in SLA config: {unknown}")
        deadlines = [
            self.stage_slas[stage].deadline_hours
            for stage in EXPECTED_STAGES
            if stage in self.stage_slas
        ]
        if deadlines != sorted(deadlines):
            raise ValueError("stage deadlines must increase in DAG order")
        if not 0 < self.warning_fraction < 1:
            raise ValueError("warning_fraction must be between 0 and 1")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")

    @property
    def stages(self) -> tuple[str, ...]:
        """Configured stages in DAG order."""
        return tuple(s for s in EXPECTED_STAGES if s in self.stage_slas)


def _parse_timestamp(value: object, field_name: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            raise ValueError(
                f"{field_name} is not an ISO-8601 timestamp: {value!r}"
            ) from None
    else:
        raise ValueError(f"{field_name} must be an ISO-8601 timestamp string")
    if parsed.tzinfo is None:
        raise ValueError(f"{field_name} must carry a timezone offset: {value!r}")
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True)
class StageRun:
    """One attempt of one pipeline stage for one logical date."""

    stage: str
    logical_date: str
    started_at: datetime
    finished_at: datetime | None = None
    status: str = "success"
    attempt: int = 1

    def __post_init__(self) -> None:
        if not isinstance(self.stage, str) or not self.stage.strip():
            raise ValueError("stage must be a non-empty string")
        date.fromisoformat(self.logical_date)  # validate; raises ValueError
        object.__setattr__(
            self, "started_at", _parse_timestamp(self.started_at, "started_at")
        )
        if self.finished_at is not None:
            object.__setattr__(
                self,
                "finished_at",
                _parse_timestamp(self.finished_at, "finished_at"),
            )
            if self.finished_at < self.started_at:
                raise ValueError(
                    f"{self.stage} finished_at is before started_at"
                )
        status = str(self.status).strip().lower()
        if status not in STATUSES:
            raise ValueError(
                f"status must be one of {STATUSES}, got {self.status!r}"
            )
        object.__setattr__(self, "status", status)
        if status in ("success", "failed") and self.finished_at is None:
            raise ValueError(f"{self.stage} status {status!r} needs finished_at")
        if status == "running" and self.finished_at is not None:
            raise ValueError(f"{self.stage} is running but has finished_at")
        if (
            not isinstance(self.attempt, int)
            or isinstance(self.attempt, bool)
            or self.attempt < 1
        ):
            raise ValueError("attempt must be a positive integer")

    @classmethod
    def from_dict(cls, row: Mapping[str, object]) -> "StageRun":
        """Build from a JSON-style mapping (extra keys are ignored)."""
        missing = [key for key in ("stage", "logical_date", "started_at")
                   if key not in row]
        if missing:
            raise ValueError(f"stage run is missing field(s): {missing}")
        return cls(
            stage=row["stage"],  # type: ignore[arg-type]
            logical_date=row["logical_date"],  # type: ignore[arg-type]
            started_at=row["started_at"],  # type: ignore[arg-type]
            finished_at=row.get("finished_at"),  # type: ignore[arg-type]
            status=row.get("status", "success"),  # type: ignore[arg-type]
            attempt=row.get("attempt", 1),  # type: ignore[arg-type]
        )

    @property
    def duration_minutes(self) -> float | None:
        if self.finished_at is None:
            return None
        return (self.finished_at - self.started_at).total_seconds() / 60


@dataclass
class PipelineSLAReport:
    """The SLA verdict for one logical date's pipeline run."""

    logical_date: str
    as_of: datetime
    checks: list[Check] = field(default_factory=list)
    stages: dict = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(check.status != FAIL for check in self.checks)

    @property
    def failures(self) -> list[Check]:
        return [check for check in self.checks if check.status == FAIL]

    @property
    def warnings(self) -> list[Check]:
        return [check for check in self.checks if check.status == WARN]

    def to_dict(self) -> dict:
        return {
            "logical_date": self.logical_date,
            "as_of": self.as_of.isoformat(),
            "passed": self.passed,
            "stages": {stage: self.stages[stage] for stage in sorted(self.stages)},
            "checks": [check.to_dict() for check in self.checks],
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"

    def to_markdown(self) -> str:
        verdict = "PASS" if self.passed else "FAIL"
        lines = [
            "# Pipeline SLA report",
            "",
            f"Logical date **{self.logical_date}**, evaluated as of "
            f"{self.as_of.isoformat()}.",
            "",
            f"**Overall: {verdict}** "
            f"({len(self.failures)} failed, {len(self.warnings)} warnings, "
            f"{len(self.checks)} checks)",
            "",
            "## Stages",
            "",
            "| Stage | Status | Attempt | Duration (min) | Deadline (UTC) |",
            "|---|---|---:|---:|---|",
        ]
        for stage in EXPECTED_STAGES:
            summary = self.stages.get(stage)
            if summary is None:
                lines.append(f"| {stage} | missing | | | |")
                continue
            duration = summary["duration_minutes"]
            lines.append(
                f"| {stage} | {summary['status']} | {summary['attempt']} "
                f"| {'' if duration is None else duration} "
                f"| {summary['deadline']} |"
            )
        lines += ["", "## Checks", "", "| Check | Status | Detail |", "|---|---|---|"]
        lines += [
            f"| {check.name} | {check.status.upper()} | {check.detail} |"
            for check in self.checks
        ]
        return "\n".join(lines) + "\n"

    def write(self, directory: str | Path) -> tuple[Path, Path]:
        """Write ``pipeline_sla.json`` and ``pipeline_sla.md``."""
        target = Path(directory)
        target.mkdir(parents=True, exist_ok=True)
        json_path = target / "pipeline_sla.json"
        md_path = target / "pipeline_sla.md"
        json_path.write_text(self.to_json(), encoding="utf-8")
        md_path.write_text(self.to_markdown(), encoding="utf-8")
        return json_path, md_path


def _deadline(logical_date: str, sla: StageSLA) -> datetime:
    midnight = datetime.combine(
        date.fromisoformat(logical_date), time.min, tzinfo=timezone.utc
    )
    return midnight + timedelta(hours=sla.deadline_hours)


def _minutes(delta: timedelta) -> float:
    return round(delta.total_seconds() / 60, 3)


def evaluate_pipeline_sla(
    runs: list[StageRun],
    *,
    logical_date: str,
    as_of: datetime,
    config: PipelineSLAConfig | None = None,
) -> PipelineSLAReport:
    """Judge one logical date's stage runs against the SLA config."""
    config = config or PipelineSLAConfig()
    date.fromisoformat(logical_date)  # validate; raises ValueError
    as_of = _parse_timestamp(as_of, "as_of")
    report = PipelineSLAReport(logical_date=logical_date, as_of=as_of)

    # Records that cannot belong to this evaluation fail loudly
    # instead of being silently dropped.
    mismatched = [run for run in runs if run.logical_date != logical_date]
    unknown = [
        run for run in runs
        if run.logical_date == logical_date and run.stage not in config.stage_slas
    ]
    usable = [
        run for run in runs
        if run.logical_date == logical_date and run.stage in config.stage_slas
    ]
    if mismatched or unknown:
        problems = [
            f"{run.stage} run for logical date {run.logical_date}"
            for run in mismatched
        ] + [f"unknown stage {run.stage!r}" for run in unknown]
        report.checks.append(Check(
            name="run_records",
            status=FAIL,
            detail="; ".join(problems[:5]),
            metrics={
                "mismatched_logical_date": len(mismatched),
                "unknown_stage": len(unknown),
            },
        ))

    # Latest attempt per stage is judged; earlier attempts are counted.
    attempts: dict[str, list[StageRun]] = {stage: [] for stage in config.stages}
    for run in usable:
        attempts[run.stage].append(run)
    latest: dict[str, StageRun] = {}
    for stage, stage_runs in attempts.items():
        if stage_runs:
            latest[stage] = max(
                stage_runs, key=lambda run: (run.attempt, run.started_at)
            )

    # 1. Completeness.
    missing = [stage for stage in config.stages if stage not in latest]
    overdue_missing = [
        stage for stage in missing
        if as_of > _deadline(logical_date, config.stage_slas[stage])
    ]
    report.checks.append(Check(
        name="stage_completeness",
        status=FAIL if overdue_missing else (WARN if missing else PASS),
        detail=(
            f"missing stage(s) past deadline: {', '.join(overdue_missing)}"
            if overdue_missing
            else f"stage(s) not yet reported: {', '.join(missing)}"
            if missing
            else f"all {len(config.stages)} stages reported"
        ),
        metrics={"missing": missing, "overdue_missing": overdue_missing},
    ))

    # 2. Status of the latest attempt.
    bad = [
        f"{stage} {latest[stage].status}"
        for stage in config.stages
        if stage in latest and latest[stage].status in ("failed", "skipped")
    ]
    running = [
        stage for stage in config.stages
        if stage in latest and latest[stage].status == "running"
    ]
    report.checks.append(Check(
        name="stage_status",
        status=FAIL if bad else (WARN if running or missing else PASS),
        detail=(
            "; ".join(bad)
            if bad
            else f"still running: {', '.join(running)}"
            if running
            else "stage(s) not yet reported"
            if missing
            else "every stage succeeded on its latest attempt"
        ),
        metrics={"failed_or_skipped": bad, "running": running},
    ))

    # 3 + 4. Per-stage deadline and duration.
    for stage in config.stages:
        sla = config.stage_slas[stage]
        deadline = _deadline(logical_date, sla)
        run = latest.get(stage)
        warn_from = deadline - timedelta(
            hours=sla.deadline_hours * (1 - config.warning_fraction)
        )
        if run is None:
            report.checks.append(Check(
                name=f"{stage}_deadline",
                status=FAIL if as_of > deadline else WARN,
                detail=(
                    f"{stage} has not run and its deadline "
                    f"{deadline.isoformat()} has passed"
                    if as_of > deadline
                    else f"{stage} has not run yet; deadline "
                    f"{deadline.isoformat()}"
                ),
                metrics={"deadline": deadline.isoformat()},
            ))
            report.checks.append(Check(
                name=f"{stage}_duration",
                status=WARN,
                detail=f"{stage} duration not evaluated: no run record",
                metrics={"budget_minutes": sla.max_duration_minutes},
            ))
            continue

        finished = run.finished_at
        judged_at = finished if finished is not None else as_of
        late_minutes = _minutes(judged_at - deadline)
        if judged_at > deadline:
            deadline_status = FAIL
            deadline_detail = (
                f"{stage} {'finished' if finished else 'still running'} "
                f"{late_minutes:g} min after its deadline "
                f"{deadline.isoformat()}"
            )
        elif judged_at > warn_from:
            deadline_status = WARN
            deadline_detail = (
                f"{stage} {'finished' if finished else 'is running'} inside "
                f"the last {round((1 - config.warning_fraction) * 100):g}% "
                f"of its window (deadline {deadline.isoformat()}); "
                "no headroom for a retry"
            )
        else:
            deadline_status = PASS
            deadline_detail = (
                f"{stage} {'finished' if finished else 'is running'} "
                f"{-late_minutes:g} min before its deadline "
                f"{deadline.isoformat()}"
            )
        report.checks.append(Check(
            name=f"{stage}_deadline",
            status=deadline_status,
            detail=deadline_detail,
            metrics={
                "deadline": deadline.isoformat(),
                "minutes_to_deadline": -late_minutes,
            },
        ))

        duration = (
            run.duration_minutes
            if finished is not None
            else _minutes(as_of - run.started_at)
        )
        assert duration is not None  # finished or running, never neither
        if duration > sla.max_duration_minutes:
            duration_status = FAIL
        elif duration > sla.max_duration_minutes * config.warning_fraction:
            duration_status = WARN
        else:
            duration_status = PASS
        report.checks.append(Check(
            name=f"{stage}_duration",
            status=duration_status,
            detail=(
                f"{stage} {'ran' if finished else 'has been running'} "
                f"{duration:g} min against a "
                f"{sla.max_duration_minutes:g} min budget"
            ),
            metrics={
                "duration_minutes": round(duration, 3),
                "budget_minutes": sla.max_duration_minutes,
            },
        ))

        report.stages[stage] = {
            "status": run.status,
            "attempt": run.attempt,
            "attempts_total": len(attempts[stage]),
            "airflow_task_id": AIRFLOW_TASK_IDS[stage],
            "started_at": run.started_at.isoformat(),
            "finished_at": finished.isoformat() if finished else None,
            "duration_minutes": round(duration, 3),
            "deadline": deadline.isoformat(),
            "minutes_to_deadline": -late_minutes,
        }

    # 5. Order: strict chain, no stage starts before its predecessor
    # finished (or, while it runs, before it started).
    order_problems = []
    present = [stage for stage in config.stages if stage in latest]
    for earlier_stage, later_stage in zip(present, present[1:]):
        earlier, later = latest[earlier_stage], latest[later_stage]
        earlier_end = earlier.finished_at or earlier.started_at
        if later.started_at < earlier_end:
            order_problems.append(
                f"{later_stage} started before {earlier_stage} finished"
            )
    report.checks.append(Check(
        name="stage_order",
        status=FAIL if order_problems else PASS,
        detail=(
            "; ".join(order_problems)
            if order_problems
            else "stages ran in DAG order without overlap"
        ),
        metrics={"problems": len(order_problems)},
    ))

    # 6. Attempts: retries warn, exceeding the DAG's allowance fails.
    over = [
        stage for stage in config.stages
        if len(attempts[stage]) > config.max_attempts
        or (stage in latest and latest[stage].attempt > config.max_attempts)
    ]
    retried = [
        stage for stage in config.stages
        if stage not in over
        and (len(attempts[stage]) > 1
             or (stage in latest and latest[stage].attempt > 1))
    ]
    report.checks.append(Check(
        name="stage_attempts",
        status=FAIL if over else (WARN if retried else PASS),
        detail=(
            f"stage(s) exceeded {config.max_attempts} attempts: "
            f"{', '.join(over)}"
            if over
            else f"stage(s) needed a retry: {', '.join(retried)}"
            if retried
            else "every stage succeeded without a retry"
            if not missing
            else "no retries recorded so far"
        ),
        metrics={
            "attempts": {
                stage: len(attempts[stage]) for stage in config.stages
            },
            "max_attempts": config.max_attempts,
        },
    ))

    # 7. Pipeline deadline: the last stage is the consumer contract.
    final_stage = config.stages[-1]
    final_deadline = _deadline(logical_date, config.stage_slas[final_stage])
    final_run = latest.get(final_stage)
    if final_run is not None and final_run.status == "success":
        assert final_run.finished_at is not None
        pipeline_status = (
            FAIL if final_run.finished_at > final_deadline else PASS
        )
        pipeline_detail = (
            f"pipeline published at {final_run.finished_at.isoformat()} "
            f"against a {final_deadline.isoformat()} deadline"
        )
    elif as_of > final_deadline:
        pipeline_status = FAIL
        pipeline_detail = (
            f"pipeline has not published by its "
            f"{final_deadline.isoformat()} deadline "
            f"({final_stage}: "
            f"{final_run.status if final_run else 'missing'})"
        )
    else:
        pipeline_status = WARN
        pipeline_detail = (
            f"pipeline not yet published; deadline "
            f"{final_deadline.isoformat()}"
        )
    report.checks.append(Check(
        name="pipeline_deadline",
        status=pipeline_status,
        detail=pipeline_detail,
        metrics={"deadline": final_deadline.isoformat()},
    ))

    return report


# --- Feed freshness + volume anomaly checks -------------------------
#
# Freshness SLAs mirror contracts/: daily FHIR batch feeds land
# within 24 h, the streaming HL7 ADT feed within 1 h lateness.
EXPECTED_FEEDS = (
    "Patient", "Encounter", "Claim", "Condition", "Observation",
    "MedicationRequest", "Procedure", "DiagnosticReport", "Coverage",
    "Practitioner",
    "HL7 ADT",
)
DEFAULT_FEED_FRESHNESS_SLA_HOURS: dict[str, float] = {
    feed: (1.0 if feed == "HL7 ADT" else 24.0) for feed in EXPECTED_FEEDS
}


@dataclass(frozen=True)
class FeedHealthConfig:
    """Thresholds for freshness and volume-anomaly evaluation."""

    freshness_sla_hours: Mapping[str, float] = field(
        default_factory=lambda: dict(DEFAULT_FEED_FRESHNESS_SLA_HOURS)
    )
    warning_fraction: float = 0.8
    # Volume: current / median(prior dates). Outside warn band warns,
    # outside fail band fails. Median (not mean) so one past spike or
    # outage does not move the baseline it is judged against.
    volume_warn_ratio: tuple[float, float] = (0.7, 1.3)
    volume_fail_ratio: tuple[float, float] = (0.4, 1.6)
    min_history_days: int = 3
    # Latest-record timestamps slightly ahead of as_of are clock skew;
    # beyond this they are bad metadata, not fresh data.
    max_future_skew_minutes: float = 5.0

    def __post_init__(self) -> None:
        if not self.freshness_sla_hours:
            raise ValueError("freshness_sla_hours must not be empty")
        unknown = sorted(set(self.freshness_sla_hours) - set(EXPECTED_FEEDS))
        if unknown:
            raise ValueError(f"unknown feed(s) in config: {unknown}")
        if any(v <= 0 for v in self.freshness_sla_hours.values()):
            raise ValueError("freshness SLA hours must be positive")
        if not 0 < self.warning_fraction < 1:
            raise ValueError("warning_fraction must be between 0 and 1")
        warn_lo, warn_hi = self.volume_warn_ratio
        fail_lo, fail_hi = self.volume_fail_ratio
        if not 0 < fail_lo < warn_lo < 1 < warn_hi < fail_hi:
            raise ValueError(
                "volume ratios must satisfy 0 < fail_lo < warn_lo < 1 "
                "< warn_hi < fail_hi"
            )
        if self.min_history_days < 1:
            raise ValueError("min_history_days must be at least 1")
        if self.max_future_skew_minutes < 0:
            raise ValueError("max_future_skew_minutes must not be negative")

    @property
    def feeds(self) -> tuple[str, ...]:
        return tuple(f for f in EXPECTED_FEEDS if f in self.freshness_sla_hours)


@dataclass(frozen=True)
class FeedObservation:
    """One feed's landed volume + newest record for one logical date."""

    feed: str
    logical_date: str
    row_count: int
    latest_record_at: datetime | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.feed, str) or not self.feed.strip():
            raise ValueError("feed must be a non-empty string")
        date.fromisoformat(self.logical_date)
        if (
            not isinstance(self.row_count, int)
            or isinstance(self.row_count, bool)
            or self.row_count < 0
        ):
            raise ValueError("row_count must be a non-negative integer")
        if self.latest_record_at is not None:
            object.__setattr__(
                self, "latest_record_at",
                _parse_timestamp(self.latest_record_at, "latest_record_at"),
            )
        if self.row_count > 0 and self.latest_record_at is None:
            raise ValueError(
                f"{self.feed} has rows but no latest_record_at: "
                "freshness would be unjudgeable"
            )

    @classmethod
    def from_dict(cls, row: Mapping[str, object]) -> "FeedObservation":
        missing = [k for k in ("feed", "logical_date", "row_count")
                   if k not in row]
        if missing:
            raise ValueError(f"feed observation is missing field(s): {missing}")
        return cls(
            feed=row["feed"],  # type: ignore[arg-type]
            logical_date=row["logical_date"],  # type: ignore[arg-type]
            row_count=row["row_count"],  # type: ignore[arg-type]
            latest_record_at=row.get("latest_record_at"),  # type: ignore[arg-type]
        )


@dataclass
class FeedHealthReport:
    """Freshness + volume verdict for one logical date's feeds."""

    logical_date: str
    as_of: datetime
    checks: list[Check] = field(default_factory=list)
    feeds: dict = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(check.status != FAIL for check in self.checks)

    @property
    def failures(self) -> list[Check]:
        return [c for c in self.checks if c.status == FAIL]

    @property
    def warnings(self) -> list[Check]:
        return [c for c in self.checks if c.status == WARN]

    def to_dict(self) -> dict:
        return {
            "logical_date": self.logical_date,
            "as_of": self.as_of.isoformat(),
            "passed": self.passed,
            "feeds": {f: self.feeds[f] for f in sorted(self.feeds)},
            "checks": [check.to_dict() for check in self.checks],
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"

    def to_markdown(self) -> str:
        verdict = "PASS" if self.passed else "FAIL"
        lines = [
            "# Feed health report", "",
            f"Logical date **{self.logical_date}**, evaluated as of "
            f"{self.as_of.isoformat()}.", "",
            f"**Overall: {verdict}** ({len(self.failures)} failed, "
            f"{len(self.warnings)} warnings, {len(self.checks)} checks)",
            "", "## Feeds", "",
            "| Feed | Rows | Baseline median | Ratio | Age (h) | SLA (h) |",
            "|---|---:|---:|---:|---:|---:|",
        ]
        for feed in EXPECTED_FEEDS:
            s = self.feeds.get(feed)
            if s is None:
                lines.append(f"| {feed} | missing | | | | |")
                continue
            fmt = lambda v: "" if v is None else f"{v:g}"  # noqa: E731
            lines.append(
                f"| {feed} | {s['row_count']} | {fmt(s['baseline_median'])} "
                f"| {fmt(s['volume_ratio'])} | {fmt(s['age_hours'])} "
                f"| {s['freshness_sla_hours']:g} |"
            )
        lines += ["", "## Checks", "", "| Check | Status | Detail |",
                  "|---|---|---|"]
        lines += [
            f"| {c.name} | {c.status.upper()} | {c.detail} |"
            for c in self.checks
        ]
        return "\n".join(lines) + "\n"

    def write(self, directory: str | Path) -> tuple[Path, Path]:
        target = Path(directory)
        target.mkdir(parents=True, exist_ok=True)
        json_path = target / "feed_health.json"
        md_path = target / "feed_health.md"
        json_path.write_text(self.to_json(), encoding="utf-8")
        md_path.write_text(self.to_markdown(), encoding="utf-8")
        return json_path, md_path


def _feed_check_name(feed: str, kind: str) -> str:
    slug = feed.lower().replace(" ", "_")
    return f"{slug}_{kind}"


def evaluate_feed_health(
    observations: list[FeedObservation],
    *,
    logical_date: str,
    as_of: datetime,
    config: FeedHealthConfig | None = None,
) -> FeedHealthReport:
    """Judge one logical date's feeds; earlier dates form the baseline.

    Observations after ``logical_date`` or for unknown feeds, and
    duplicate (feed, logical_date) rows, fail loudly instead of
    being dropped or double-counted into the baseline.
    """
    config = config or FeedHealthConfig()
    date.fromisoformat(logical_date)
    as_of = _parse_timestamp(as_of, "as_of")
    report = FeedHealthReport(logical_date=logical_date, as_of=as_of)

    problems: list[str] = []
    seen: set[tuple[str, str]] = set()
    current: dict[str, FeedObservation] = {}
    history: dict[str, list[int]] = {f: [] for f in config.feeds}
    for obs in observations:
        key = (obs.feed, obs.logical_date)
        if obs.feed not in config.freshness_sla_hours:
            problems.append(f"unknown feed {obs.feed!r}")
        elif obs.logical_date > logical_date:
            problems.append(
                f"{obs.feed} observation for future logical date "
                f"{obs.logical_date}"
            )
        elif key in seen:
            problems.append(f"duplicate {obs.feed} for {obs.logical_date}")
        elif obs.logical_date == logical_date:
            current[obs.feed] = obs
        else:
            history[obs.feed].append(obs.row_count)
        seen.add(key)
    if problems:
        report.checks.append(Check(
            name="feed_records", status=FAIL,
            detail="; ".join(problems[:5]),
            metrics={"problems": len(problems)},
        ))

    missing = [f for f in config.feeds if f not in current]
    report.checks.append(Check(
        name="feed_completeness",
        status=FAIL if missing else PASS,
        detail=(
            f"feed(s) not landed: {', '.join(missing)}" if missing
            else f"all {len(config.feeds)} feeds landed"
        ),
        metrics={"missing": missing},
    ))

    for feed in config.feeds:
        sla_hours = config.freshness_sla_hours[feed]
        obs = current.get(feed)
        if obs is None:
            for kind in ("freshness", "volume"):
                report.checks.append(Check(
                    name=_feed_check_name(feed, kind), status=FAIL,
                    detail=f"{feed} did not land for {logical_date}",
                    metrics={"freshness_sla_hours": sla_hours},
                ))
            continue

        # Freshness: age of the newest landed record at as_of.
        age_hours = None
        if obs.latest_record_at is None:  # zero rows landed
            fresh_status, fresh_detail = FAIL, (
                f"{feed} landed 0 rows; nothing to be fresh"
            )
        else:
            age_hours = round(
                (as_of - obs.latest_record_at).total_seconds() / 3600, 3
            )
            if age_hours < -config.max_future_skew_minutes / 60:
                fresh_status, fresh_detail = FAIL, (
                    f"{feed} latest record {obs.latest_record_at.isoformat()} "
                    f"is {-age_hours:g} h after as_of: bad metadata, "
                    "not fresh data"
                )
            elif age_hours > sla_hours:
                fresh_status, fresh_detail = FAIL, (
                    f"{feed} newest record is {age_hours:g} h old at as_of "
                    f"(SLA {sla_hours:g} h)"
                )
            elif age_hours > sla_hours * config.warning_fraction:
                fresh_status, fresh_detail = WARN, (
                    f"{feed} newest record is {age_hours:g} h old, inside "
                    f"the last {round((1 - config.warning_fraction) * 100):g}% "
                    f"of its {sla_hours:g} h SLA"
                )
            else:
                fresh_status, fresh_detail = PASS, (
                    f"{feed} newest record is {max(age_hours, 0):g} h old "
                    f"(SLA {sla_hours:g} h)"
                )
        report.checks.append(Check(
            name=_feed_check_name(feed, "freshness"),
            status=fresh_status, detail=fresh_detail,
            metrics={"age_hours": age_hours, "freshness_sla_hours": sla_hours},
        ))

        # Volume: ratio to the median of prior logical dates.
        baseline = history[feed]
        median = statistics.median(baseline) if baseline else None
        ratio = (
            round(obs.row_count / median, 3)
            if median else None
        )
        warn_lo, warn_hi = config.volume_warn_ratio
        fail_lo, fail_hi = config.volume_fail_ratio
        if obs.row_count == 0:
            vol_status, vol_detail = FAIL, f"{feed} landed 0 rows"
        elif len(baseline) < config.min_history_days or not median:
            vol_status, vol_detail = WARN, (
                f"{feed} volume not judged: {len(baseline)} prior day(s), "
                f"need {config.min_history_days} with a non-zero median"
            )
        elif ratio < fail_lo or ratio > fail_hi:
            vol_status, vol_detail = FAIL, (
                f"{feed} landed {obs.row_count} rows, {ratio:g}x the "
                f"{median:g}-row median of {len(baseline)} prior day(s) "
                f"(fail outside {fail_lo:g}-{fail_hi:g}x): empty-feed or "
                "double-load territory"
            )
        elif ratio < warn_lo or ratio > warn_hi:
            vol_status, vol_detail = WARN, (
                f"{feed} landed {obs.row_count} rows, {ratio:g}x the "
                f"{median:g}-row median of {len(baseline)} prior day(s) "
                f"(warn outside {warn_lo:g}-{warn_hi:g}x)"
            )
        else:
            vol_status, vol_detail = PASS, (
                f"{feed} landed {obs.row_count} rows, {ratio:g}x the "
                f"{median:g}-row median of {len(baseline)} prior day(s)"
            )
        report.checks.append(Check(
            name=_feed_check_name(feed, "volume"),
            status=vol_status, detail=vol_detail,
            metrics={
                "row_count": obs.row_count,
                "baseline_median": median,
                "baseline_days": len(baseline),
                "volume_ratio": ratio,
            },
        ))
        report.feeds[feed] = {
            "row_count": obs.row_count,
            "latest_record_at": (
                obs.latest_record_at.isoformat()
                if obs.latest_record_at else None
            ),
            "age_hours": age_hours,
            "freshness_sla_hours": sla_hours,
            "baseline_median": median,
            "baseline_days": len(baseline),
            "volume_ratio": ratio,
        }
    return report


def load_feed_observations(path: str | Path) -> list[FeedObservation]:
    """Load feed observations: a list, or ``{"observations": [...]}``."""
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    rows = payload.get("observations") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        raise ValueError(
            "input must be a JSON list or an object with 'observations'"
        )
    return [FeedObservation.from_dict(row) for row in rows]


# --- Alert payloads ---------------------------------------------------
#
# One vendor-neutral payload per evaluation, aggregating every
# non-pass check. Severity maps fail -> critical (page), warn ->
# warning (ticket). The dedupe key is a deterministic hash of the
# logical date + alerting check names/statuses, so a re-evaluation
# of the same breach deduplicates in whatever system receives it,
# while a new breach (different checks) alerts afresh. No routing
# endpoints or credentials live here; delivery is the caller's job.

ALERT_SCHEMA_VERSION = 1


def build_alert_payload(
    checks: list[Check],
    *,
    logical_date: str,
    as_of: datetime,
    source: str = "healthcare-data-engineering",
) -> dict | None:
    """Alert payload for non-pass checks, or ``None`` when all pass."""
    date.fromisoformat(logical_date)
    as_of = _parse_timestamp(as_of, "as_of")
    alerting = [c for c in checks if c.status != PASS]
    if not alerting:
        return None
    failures = [c for c in alerting if c.status == FAIL]
    severity = "critical" if failures else "warning"
    fingerprint = "|".join(
        [logical_date] + sorted(f"{c.name}:{c.status}" for c in alerting)
    )
    dedupe_key = hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:16]
    return {
        "schema_version": ALERT_SCHEMA_VERSION,
        "source": source,
        "severity": severity,
        "dedupe_key": dedupe_key,
        "logical_date": logical_date,
        "generated_at": as_of.isoformat(),
        "title": (
            f"[{severity}] healthcare pipeline {logical_date}: "
            f"{len(failures)} failed, "
            f"{len(alerting) - len(failures)} warning check(s)"
        ),
        "summary": "; ".join(
            f"{c.name} {c.status}" for c in alerting[:5]
        ) + ("; ..." if len(alerting) > 5 else ""),
        "alerts": [
            {
                "check": c.name,
                "status": c.status,
                "severity": "critical" if c.status == FAIL else "warning",
                "detail": c.detail,
                "metrics": c.to_dict()["metrics"],
            }
            for c in alerting
        ],
    }


def alert_payload_for_reports(
    *reports: PipelineSLAReport | FeedHealthReport,
    source: str = "healthcare-data-engineering",
) -> dict | None:
    """Combine SLA + feed-health reports into a single alert payload."""
    if not reports:
        raise ValueError("at least one report is required")
    logical_dates = {r.logical_date for r in reports}
    if len(logical_dates) != 1:
        raise ValueError(
            f"reports cover different logical dates: {sorted(logical_dates)}"
        )
    checks = [check for report in reports for check in report.checks]
    return build_alert_payload(
        checks,
        logical_date=reports[0].logical_date,
        as_of=max(r.as_of for r in reports),
        source=source,
    )


def load_runs(path: str | Path) -> list[StageRun]:
    """Load stage runs from JSON: a list, or ``{"runs": [...]}``."""
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    rows = payload.get("runs") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        raise ValueError("input must be a JSON list or an object with 'runs'")
    return [StageRun.from_dict(row) for row in rows]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Evaluate pipeline stage runs against their SLAs."
    )
    parser.add_argument(
        "--input", required=True,
        help="JSON file of stage runs (list, or object with 'runs')",
    )
    parser.add_argument(
        "--logical-date", required=True, help="logical date YYYY-MM-DD"
    )
    parser.add_argument(
        "--as-of", required=True,
        help="evaluation clock, ISO-8601 with timezone (never now())",
    )
    parser.add_argument(
        "--feed-input",
        help="optional JSON file of feed observations (list, or object "
             "with 'observations'; prior dates form the volume baseline)",
    )
    parser.add_argument(
        "--output-dir",
        help="also write pipeline_sla.json/.md (plus feed_health.json/.md "
             "and alert.json when --feed-input is given) into this directory",
    )
    args = parser.parse_args(argv)
    as_of = _parse_timestamp(args.as_of, "as_of")
    report = evaluate_pipeline_sla(
        load_runs(args.input),
        logical_date=args.logical_date,
        as_of=as_of,
    )
    if not args.feed_input:
        if args.output_dir:
            report.write(args.output_dir)
        print(report.to_json(), end="")
        return 0 if report.passed else 1

    feed_report = evaluate_feed_health(
        load_feed_observations(args.feed_input),
        logical_date=args.logical_date,
        as_of=as_of,
    )
    alert = alert_payload_for_reports(report, feed_report)
    if args.output_dir:
        report.write(args.output_dir)
        feed_report.write(args.output_dir)
        alert_path = Path(args.output_dir) / "alert.json"
        alert_path.write_text(
            json.dumps(alert, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    print(json.dumps({
        "pipeline_sla": report.to_dict(),
        "feed_health": feed_report.to_dict(),
        "alert": alert,
    }, indent=2, sort_keys=True))
    return 0 if report.passed and feed_report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
