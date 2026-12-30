"""Backfill / replay tooling over logical-date partitions.

Two operations, deliberately distinct:

- **Backfill** re-runs the full pipeline (bronze -> silver -> gold ->
  quality) for a range of logical dates. Use it when a day never ran
  or its bronze partition is missing/wrong. Because every stage is
  idempotent by logical date, a backfill replaces each day's
  partitions instead of duplicating rows.
- **Replay** re-runs only downstream stages (silver onwards, or gold /
  quality onwards) from the bronze already landed. Use it after a
  transform or quality-rule fix: bronze is the immutable record of
  what the source sent, so replay never needs the source system and
  never rewrites bronze.

Safety rules, because backfills are how pipelines get hurt:

1. **Explicit range, oldest first, sequential.** Dates run in logical
   order so SCD2 / readmission logic sees history in the order it
   happened. There is no parallelism knob: correctness over speed,
   and the daily DAG already caps itself at one active run.
2. **Range cap.** A plan over ``max_days`` (default 366) is refused
   unless the caller raises the cap explicitly, so a typo'd year
   cannot quietly reprocess a decade.
3. **Dry run first.** ``dry_run=True`` returns the plan and writes
   nothing -- no partitions, no manifest.
4. **Manifest after every date.** Each run records a JSON manifest
   under ``<base_dir>/backfill/`` as dates complete, so a crashed or
   interrupted backfill can ``resume``: dates already succeeded (and
   whose output partitions still exist) are skipped, the rest run.
   A manifest whose parameters differ from the request is refused
   rather than silently trusted.
5. **Fail loud, stop by default.** The first failed date stops the
   run and later dates are marked ``not_run``; ``continue_on_error``
   is opt-in for independent-date repairs. Either way the report's
   ``passed`` is false and the CLI exits non-zero.

Synthetic data only; the manifest carries counts and paths, never
patient-level records.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from pathlib import Path

from healthcare_de.pipeline import (
    DEFAULT_PATIENT_COUNT,
    DEFAULT_SEED,
    run_bronze,
    run_gold,
    run_quality,
    run_silver,
)

STAGES = ("bronze", "silver", "gold", "quality")
MODES = ("backfill", "replay")
DEFAULT_MAX_DAYS = 366

# One sentinel file per stage partition, used to verify a resumed
# date's outputs still exist before skipping it.
_STAGE_SENTINELS = {
    "bronze": ("bronze", "bronze.ndjson"),
    "silver": ("silver", "dim_patient.json"),
    "gold": ("gold", "mart_patient_360.json"),
    "quality": ("quality", "reconciliation.json"),
}


def _parse_date(value: str, name: str) -> date:
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be YYYY-MM-DD, got {value!r}") from exc


def plan_backfill(
    start: str,
    end: str,
    *,
    mode: str = "backfill",
    from_stage: str | None = None,
    max_days: int = DEFAULT_MAX_DAYS,
) -> dict:
    """Validate a backfill/replay request and return the plan.

    The plan is plain JSON data: the inclusive logical dates in run
    order and the stages each date will execute. Raises ValueError
    for a reversed/oversized range, an unknown mode, or a stage
    combination that does not make sense (a backfill always starts
    at bronze; a replay never rewrites bronze).
    """
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    if max_days < 1:
        raise ValueError(f"max_days must be >= 1, got {max_days}")
    first = _parse_date(start, "start")
    last = _parse_date(end, "end")
    if last < first:
        raise ValueError(f"end {end} is before start {start}")
    days = (last - first).days + 1
    if days > max_days:
        raise ValueError(
            f"range is {days} days, over the {max_days}-day cap; "
            "split it into chunks or raise max_days explicitly"
        )

    if mode == "backfill":
        if from_stage not in (None, "bronze"):
            raise ValueError(
                "backfill always starts at bronze; "
                "use mode='replay' to start downstream"
            )
        stages = list(STAGES)
    else:
        start_stage = from_stage or "silver"
        if start_stage == "bronze":
            raise ValueError(
                "replay never rewrites bronze; use mode='backfill' "
                "to regenerate bronze"
            )
        if start_stage not in STAGES:
            raise ValueError(
                f"from_stage must be one of {STAGES[1:]}, got {from_stage!r}"
            )
        stages = list(STAGES[STAGES.index(start_stage):])

    return {
        "mode": mode,
        "start": first.isoformat(),
        "end": last.isoformat(),
        "days": days,
        "stages": stages,
        "writes_bronze": "bronze" in stages,
        "logical_dates": [
            (first + timedelta(days=offset)).isoformat() for offset in range(days)
        ],
    }


def _run_id(plan: dict) -> str:
    suffix = "" if plan["mode"] == "backfill" else f"-from-{plan['stages'][0]}"
    return f"{plan['mode']}-{plan['start']}_{plan['end']}{suffix}"


def _manifest_path(base_dir: str | Path, plan: dict) -> Path:
    return Path(base_dir) / "backfill" / f"{_run_id(plan)}.json"


def _write_manifest(path: Path, manifest: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    tmp.replace(path)


def _outputs_exist(base_dir: str | Path, logical_date: str, stages: list) -> bool:
    for stage in stages:
        layer, filename = _STAGE_SENTINELS[stage]
        partition = Path(base_dir) / layer / f"logical_date={logical_date}"
        if not (partition / filename).is_file():
            return False
    return True


def _load_resumable(
    path: Path, plan: dict, parameters: dict
) -> dict[str, dict]:
    """Prior per-date results safe to skip, keyed by logical date."""
    if not path.is_file():
        return {}
    try:
        prior = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"existing manifest {path} is not valid JSON") from exc
    if prior.get("plan") != plan or prior.get("parameters") != parameters:
        raise ValueError(
            f"existing manifest {path} was written for different "
            "parameters; refusing to resume from it"
        )
    return {
        entry["logical_date"]: entry
        for entry in prior.get("dates", [])
        if entry.get("status") in ("succeeded", "skipped")
    }


def _run_stages(
    logical_date: str,
    base_dir: str | Path,
    stages: list,
    *,
    seed: int,
    patient_count: int,
    completed: list | None = None,
) -> tuple[dict, list]:
    """Run one date's stages; return (summaries, completed stages).

    On failure the exception propagates with the completed-stage list
    tracked in the caller's list, so the manifest shows exactly how far
    the date got.
    """
    runners = {
        "bronze": lambda: run_bronze(
            logical_date, base_dir, seed=seed, patient_count=patient_count
        ),
        "silver": lambda: run_silver(logical_date, base_dir),
        "gold": lambda: run_gold(logical_date, base_dir),
        "quality": lambda: run_quality(logical_date, base_dir),
    }
    summaries: dict = {}
    completed: list = completed if completed is not None else []
    for stage in stages:
        summaries[stage] = runners[stage]()
        completed.append(stage)
    return summaries, completed


def run_backfill(
    start: str,
    end: str,
    base_dir: str | Path,
    *,
    mode: str = "backfill",
    from_stage: str | None = None,
    seed: int = DEFAULT_SEED,
    patient_count: int = DEFAULT_PATIENT_COUNT,
    dry_run: bool = False,
    resume: bool = False,
    continue_on_error: bool = False,
    max_days: int = DEFAULT_MAX_DAYS,
) -> dict:
    """Execute (or, with ``dry_run``, only plan) a backfill/replay.

    Returns a JSON-serialisable report. ``passed`` is true only when
    every date succeeded or was verifiably skipped on resume. A
    failed date stops the run unless ``continue_on_error``; unrun
    dates are reported, never silently dropped.
    """
    if patient_count < 1:
        raise ValueError(f"patient_count must be >= 1, got {patient_count}")
    plan = plan_backfill(
        start, end, mode=mode, from_stage=from_stage, max_days=max_days
    )
    # Replay reads landed bronze, so generation parameters do not
    # apply and must not make two replays look like different runs.
    parameters = (
        {"seed": seed, "patient_count": patient_count}
        if plan["writes_bronze"]
        else {"seed": None, "patient_count": None}
    )
    manifest_path = _manifest_path(base_dir, plan)

    if dry_run:
        return {
            "run_id": _run_id(plan),
            "plan": plan,
            "parameters": parameters,
            "dry_run": True,
            "manifest_path": None,
            "passed": True,
            "counts": {"planned": plan["days"]},
            "dates": [
                {"logical_date": day, "status": "planned"}
                for day in plan["logical_dates"]
            ],
        }

    resumable = (
        _load_resumable(manifest_path, plan, parameters) if resume else {}
    )
    manifest: dict = {
        "run_id": _run_id(plan),
        "plan": plan,
        "parameters": parameters,
        "dates": [],
    }
    entries: list[dict] = manifest["dates"]
    stopped = False

    for logical_date in plan["logical_dates"]:
        if stopped:
            entries.append({"logical_date": logical_date, "status": "not_run"})
            continue
        prior = resumable.get(logical_date)
        if prior is not None and _outputs_exist(
            base_dir, logical_date, plan["stages"]
        ):
            entries.append(
                {
                    "logical_date": logical_date,
                    "status": "skipped",
                    "reason": "already succeeded in prior run; outputs present",
                    "summaries": prior.get("summaries", {}),
                }
            )
            _write_manifest(manifest_path, manifest)
            continue

        completed: list = []
        try:
            summaries, completed = _run_stages(
                logical_date,
                base_dir,
                plan["stages"],
                seed=seed,
                patient_count=patient_count,
                completed=completed,
            )
        except Exception as exc:  # recorded, then stop or continue
            entries.append(
                {
                    "logical_date": logical_date,
                    "status": "failed",
                    "completed_stages": completed,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                }
            )
            _write_manifest(manifest_path, manifest)
            if not continue_on_error:
                stopped = True
            continue
        entries.append(
            {
                "logical_date": logical_date,
                "status": "succeeded",
                "completed_stages": completed,
                "summaries": summaries,
            }
        )
        _write_manifest(manifest_path, manifest)

    counts: dict[str, int] = {}
    for entry in entries:
        counts[entry["status"]] = counts.get(entry["status"], 0) + 1
    manifest["counts"] = counts
    manifest["passed"] = counts.get("failed", 0) == 0 and (
        counts.get("not_run", 0) == 0
    )
    _write_manifest(manifest_path, manifest)
    return {
        "run_id": manifest["run_id"],
        "plan": plan,
        "parameters": parameters,
        "dry_run": False,
        "manifest_path": str(manifest_path),
        "passed": manifest["passed"],
        "counts": counts,
        "dates": entries,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Backfill (full pipeline) or replay (downstream only, "
            "bronze untouched) a range of logical dates."
        )
    )
    parser.add_argument("--start", required=True, help="first logical date YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="last logical date YYYY-MM-DD (inclusive)")
    parser.add_argument("--base-dir", default="data/pipeline")
    parser.add_argument("--mode", choices=MODES, default="backfill")
    parser.add_argument("--from-stage", choices=STAGES[1:], default=None,
                        help="replay only: first stage to re-run (default silver)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--patients", type=int, default=DEFAULT_PATIENT_COUNT)
    parser.add_argument("--dry-run", action="store_true",
                        help="print the plan, write nothing")
    parser.add_argument("--resume", action="store_true",
                        help="skip dates already succeeded in the manifest")
    parser.add_argument("--continue-on-error", action="store_true",
                        help="keep going past a failed date (default: stop)")
    parser.add_argument("--max-days", type=int, default=DEFAULT_MAX_DAYS)
    args = parser.parse_args(argv)
    try:
        report = run_backfill(
            args.start,
            args.end,
            args.base_dir,
            mode=args.mode,
            from_stage=args.from_stage,
            seed=args.seed,
            patient_count=args.patients,
            dry_run=args.dry_run,
            resume=args.resume,
            continue_on_error=args.continue_on_error,
            max_days=args.max_days,
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
