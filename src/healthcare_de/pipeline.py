"""Pipeline task functions: the unit of work the Airflow DAG schedules.

Each function is one medallion stage, written so it can run three ways
with identical behaviour: as an Airflow task (see
``dags/healthcare_medallion_dag.py``), from CI as a smoke test, or by
hand via ``python -m healthcare_de.pipeline``.

Design rules the DAG relies on:

1. **Idempotent by logical date.** The batch id and every output path are
   derived from the logical date alone, and each stage overwrites its
   own partition. Re-running a day (Airflow retry, backfill, manual
   rerun) replaces that day's outputs instead of appending duplicates.
2. **Stages communicate through files, summaries through return values.**
   A stage reads the previous stage's partition from disk and returns a
   small JSON-serialisable summary dict -- exactly what Airflow pushes to
   XCom. No stage depends on in-memory state from another task.
3. **Fail loud, in the stage that owns the problem.** Silver and gold
   raise if their row accounting does not reconcile; the quality stage
   raises if any reconciliation check fails, so a bad batch fails the
   DAG run instead of quietly publishing marts.
4. **Deterministic.** Synthetic generation is seeded and ingestion
   timestamps derive from the logical date, so the same logical date
   always produces byte-identical partitions. Synthetic data only.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from healthcare_de.bronze import (
    ingest_fhir_bundle,
    read_bronze_ndjson,
    write_bronze_ndjson,
)
from healthcare_de.gold import conform_facts, patient_360, pmpm, readmissions
from healthcare_de.quality import build_reconciliation
from healthcare_de.silver import PatientVersion, conform_patients
from healthcare_de.synthetic import (
    generate_claims,
    generate_encounters,
    generate_patients,
)

DEFAULT_SEED = 42
DEFAULT_PATIENT_COUNT = 40


def batch_id_for(logical_date: str) -> str:
    """Deterministic batch id for a logical date (``YYYY-MM-DD``)."""
    date.fromisoformat(logical_date)  # validate; raises ValueError if bad
    return f"batch-{logical_date}"


def _partition(base_dir: str | Path, layer: str, logical_date: str) -> Path:
    return Path(base_dir) / layer / f"logical_date={logical_date}"


def _write_json(rows: object, path: Path) -> Path:
    """Write JSON deterministically; money stays exact as strings."""
    path.parent.mkdir(parents=True, exist_ok=True)

    def default(value: object) -> str:
        if isinstance(value, Decimal):
            return str(value)
        raise TypeError(f"not JSON serialisable: {type(value)!r}")

    path.write_text(
        json.dumps(rows, indent=2, sort_keys=True, default=default) + "\n",
        encoding="utf-8",
    )
    return path


def run_bronze(
    logical_date: str,
    base_dir: str | Path,
    *,
    seed: int = DEFAULT_SEED,
    patient_count: int = DEFAULT_PATIENT_COUNT,
) -> dict:
    """Generate the day's synthetic FHIR bundle and land it in bronze."""
    patients = generate_patients(patient_count, seed=seed)
    encounters = generate_encounters(patients, seed=seed)
    claims = generate_claims(encounters, seed=seed)
    ingested_at = datetime.combine(
        date.fromisoformat(logical_date), time.min, tzinfo=timezone.utc
    ).isoformat()
    records = ingest_fhir_bundle(
        {
            "resourceType": "Bundle",
            "entry": [
                {"resource": resource}
                for resource in [p.to_fhir() for p in patients] + encounters + claims
            ],
        },
        source_system="synthetic-ehr",
        batch_id=batch_id_for(logical_date),
        ingested_at=ingested_at,
    )
    path = _partition(base_dir, "bronze", logical_date) / "bronze.ndjson"
    path.parent.mkdir(parents=True, exist_ok=True)
    # Bronze landing is append-only within a batch; the pipeline owns the
    # logical-date partition, so a rerun replaces that partition first
    # instead of appending a second copy of the same day.
    path.unlink(missing_ok=True)
    written = write_bronze_ndjson(records, path)
    return {
        "logical_date": logical_date,
        "batch_id": batch_id_for(logical_date),
        "bronze_path": str(path),
        "bronze_records": written,
        "patients": len(patients),
        "encounters": len(encounters),
        "claims": len(claims),
    }


def _patient_records(records: list[dict]) -> list[dict]:
    return [
        r for r in records
        if r["record_type"] == "Patient" or r["record_type"].startswith("HL7:ADT")
    ]


def _fact_records(records: list[dict]) -> list[dict]:
    return [r for r in records if r["record_type"] in ("Encounter", "Claim")]


def run_silver(logical_date: str, base_dir: str | Path) -> dict:
    """Conform patients into the SCD2 dimension + quarantine partition."""
    bronze_path = _partition(base_dir, "bronze", logical_date) / "bronze.ndjson"
    records = read_bronze_ndjson(bronze_path)
    result = conform_patients(_patient_records(records))
    if not result.reconciles():
        raise RuntimeError(f"silver accounting does not reconcile: {result.stats}")
    out = _partition(base_dir, "silver", logical_date)
    dim_path = _write_json(
        [asdict(row) for row in result.dim_patient], out / "dim_patient.json"
    )
    quarantine_path = _write_json(
        [asdict(row) for row in result.quarantine], out / "quarantine_patient.json"
    )
    return {
        "logical_date": logical_date,
        "dim_patient_path": str(dim_path),
        "quarantine_path": str(quarantine_path),
        "dim_patient_rows": len(result.dim_patient),
        "current_patients": result.stats["current_patients"],
        "quarantined": len(result.quarantine),
        "duplicates_removed": result.stats["duplicates_removed"],
    }


def _load_dim_patient(logical_date: str, base_dir: str | Path) -> list[PatientVersion]:
    path = _partition(base_dir, "silver", logical_date) / "dim_patient.json"
    rows = json.loads(path.read_text(encoding="utf-8"))
    return [PatientVersion(**row) for row in rows]


def run_gold(logical_date: str, base_dir: str | Path) -> dict:
    """Build patient 360, PMPM and readmission marts for the day."""
    bronze_path = _partition(base_dir, "bronze", logical_date) / "bronze.ndjson"
    records = read_bronze_ndjson(bronze_path)
    dim_patient = _load_dim_patient(logical_date, base_dir)
    facts = conform_facts(_fact_records(records))
    if not facts.reconciles():
        raise RuntimeError(f"gold fact accounting does not reconcile: {facts.stats}")
    member_count = sum(1 for row in dim_patient if row.is_current)
    marts = {
        "patient_360": patient_360(dim_patient, facts.encounters, facts.claims),
        "pmpm": pmpm(facts.claims, member_count),
        "readmissions": readmissions(facts.encounters),
    }
    out = _partition(base_dir, "gold", logical_date)
    paths = {
        name: str(_write_json(rows, out / f"mart_{name}.json"))
        for name, rows in marts.items()
    }
    quarantine_path = _write_json(
        [asdict(row) for row in facts.quarantine], out / "quarantine_facts.json"
    )
    return {
        "logical_date": logical_date,
        "mart_paths": paths,
        "quarantine_path": str(quarantine_path),
        "patient_360_rows": len(marts["patient_360"]),
        "pmpm_rows": len(marts["pmpm"]),
        "readmission_rows": len(marts["readmissions"]),
        "encounter_facts": len(facts.encounters),
        "claim_facts": len(facts.claims),
        "quarantined": len(facts.quarantine),
    }


def run_quality(logical_date: str, base_dir: str | Path) -> dict:
    """Reconcile bronze -> silver -> gold; raise (fail the run) on FAIL.

    Freshness is judged as of midday on the logical date, matching the
    bronze ingestion timestamp, so a backfill of an old date is audited
    against its own day's SLA rather than wall-clock now.
    """
    bronze_path = _partition(base_dir, "bronze", logical_date) / "bronze.ndjson"
    records = read_bronze_ndjson(bronze_path)
    as_of = datetime.combine(
        date.fromisoformat(logical_date), time(12), tzinfo=timezone.utc
    )
    report = build_reconciliation(records, as_of=as_of)
    out = _partition(base_dir, "quality", logical_date)
    json_path, md_path = report.write(out)
    summary = {
        "logical_date": logical_date,
        "report_json_path": str(json_path),
        "report_markdown_path": str(md_path),
        "passed": report.passed,
        "checks": len(report.checks),
        "failures": [check.name for check in report.failures],
        "warnings": [check.name for check in report.warnings],
    }
    if not report.passed:
        raise RuntimeError(
            "data-quality gate failed: " + ", ".join(summary["failures"])
        )
    return summary


def run_pipeline(
    logical_date: str,
    base_dir: str | Path,
    *,
    seed: int = DEFAULT_SEED,
    patient_count: int = DEFAULT_PATIENT_COUNT,
) -> dict:
    """Run bronze -> silver -> gold -> quality for one logical date.

    This is the same sequence (and the same functions) the Airflow DAG
    schedules; CI runs it as an end-to-end smoke test.
    """
    return {
        "bronze": run_bronze(
            logical_date, base_dir, seed=seed, patient_count=patient_count
        ),
        "silver": run_silver(logical_date, base_dir),
        "gold": run_gold(logical_date, base_dir),
        "quality": run_quality(logical_date, base_dir),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the medallion pipeline for one logical date."
    )
    parser.add_argument(
        "--logical-date",
        default=(date.today() - timedelta(days=1)).isoformat(),
        help="logical date YYYY-MM-DD (default: yesterday)",
    )
    parser.add_argument(
        "--base-dir",
        default="data/pipeline",
        help="root directory for bronze/silver/gold/quality partitions",
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--patients", type=int, default=DEFAULT_PATIENT_COUNT)
    args = parser.parse_args(argv)
    summary = run_pipeline(
        args.logical_date, args.base_dir, seed=args.seed, patient_count=args.patients
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
