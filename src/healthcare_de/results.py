"""Reproducible run results for the README.

The README "Results" section is generated, not hand-typed: this module
runs the full medallion pipeline plus the Condition / Observation /
MedicationRequest silver conformance over a fixed synthetic population
(seed 42, 200 patients) and renders the metrics as Markdown. Tests pin
the README section to this output verbatim, so the published numbers
can never drift from what the code actually produces.

Usage:
    python -m healthcare_de.results              # print the section
    python -m healthcare_de.results --update-readme README.md

Synthetic data only; every figure below is a property of the seeded
generator, not of any real population.
"""

from __future__ import annotations

import argparse
import json
import tempfile
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.conditions import condition_prevalence, conform_conditions
from healthcare_de.medications import conform_medication_requests
from healthcare_de.observations import conform_observations
from healthcare_de.pipeline import run_pipeline
from healthcare_de.synthetic import (
    generate_conditions,
    generate_medication_requests,
    generate_observations,
    generate_patients,
)

RESULTS_SEED = 42
RESULTS_PATIENT_COUNT = 200
RESULTS_LOGICAL_DATE = "2026-01-15"

START_MARKER = "<!-- results:start -->"
END_MARKER = "<!-- results:end -->"


def _bronze(resources: list[dict], logical_date: str) -> list:
    return ingest_fhir_bundle(
        {
            "resourceType": "Bundle",
            "entry": [{"resource": resource} for resource in resources],
        },
        source_system="synthetic-ehr",
        batch_id=f"batch-{logical_date}",
        ingested_at=f"{logical_date}T00:00:00+00:00",
    )


def _read_json(path: str) -> list[dict]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def collect_results(
    seed: int = RESULTS_SEED,
    patient_count: int = RESULTS_PATIENT_COUNT,
    logical_date: str = RESULTS_LOGICAL_DATE,
) -> dict:
    """Run everything once and return the metrics dict (JSON-safe)."""
    with tempfile.TemporaryDirectory() as base_dir:
        summary = run_pipeline(
            logical_date, base_dir, seed=seed, patient_count=patient_count
        )
        patient_360 = _read_json(summary["gold"]["mart_paths"]["patient_360"])
        pmpm_rows = _read_json(summary["gold"]["mart_paths"]["pmpm"])
        readmission_rows = _read_json(
            summary["gold"]["mart_paths"]["readmissions"]
        )
        quality = json.loads(
            Path(summary["quality"]["report_json_path"]).read_text(
                encoding="utf-8"
            )
        )

    patients = generate_patients(patient_count, seed=seed)
    conditions = conform_conditions(
        _bronze(generate_conditions(patients, seed=seed), logical_date)
    )
    observations = conform_observations(
        _bronze(generate_observations(patients, seed=seed), logical_date)
    )
    medications = conform_medication_requests(
        _bronze(
            generate_medication_requests(patients, seed=seed), logical_date
        )
    )
    for name, result in (
        ("conditions", conditions),
        ("observations", observations),
        ("medications", medications),
    ):
        if not result.reconciles():
            raise RuntimeError(f"{name} accounting does not reconcile")

    total_claim_cost = sum(
        (Decimal(row["total_cost"]) for row in pmpm_rows), Decimal("0.00")
    )
    member_months = sum(row["member_months"] for row in pmpm_rows)
    inpatient_encounters = sum(
        row["inpatient_count"] for row in patient_360
    )
    # Matured-discharge denominator, matching docs/powerbi.md: only
    # discharges with a full 30-day observation window count, so recent
    # discharges cannot dilute the rate. The synthetic encounter window
    # ends at the latest last_encounter_date across the population.
    latest_encounter = max(
        (row["last_encounter_date"] for row in patient_360
         if row["last_encounter_date"]),
        default=None,
    )
    prevalence = condition_prevalence(
        conditions.fact_condition, summary["silver"]["current_patients"]
    )
    check_statuses = Counter(check["status"] for check in quality["checks"])

    return {
        "seed": seed,
        "patient_count": patient_count,
        "logical_date": logical_date,
        "bronze": {
            "records": summary["bronze"]["bronze_records"],
            "patients": summary["bronze"]["patients"],
            "encounters": summary["bronze"]["encounters"],
            "claims": summary["bronze"]["claims"],
        },
        "silver": {
            "dim_patient_rows": summary["silver"]["dim_patient_rows"],
            "current_patients": summary["silver"]["current_patients"],
            "quarantined_patients": summary["silver"]["quarantined"],
            "duplicates_removed": summary["silver"]["duplicates_removed"],
            "condition_rows": conditions.stats["fact_condition_rows"],
            "active_chronic_rows": conditions.stats["active_chronic_rows"],
            "observation_rows": observations.stats["fact_observation_rows"],
            "abnormal_observations": observations.stats["abnormal_rows"],
            "medication_rows": medications.stats["fact_medication_rows"],
            "active_medication_rows": medications.stats[
                "active_medication_rows"
            ],
            "polypharmacy_patients": medications.stats[
                "polypharmacy_patients"
            ],
        },
        "gold": {
            "patient_360_rows": summary["gold"]["patient_360_rows"],
            "encounter_facts": summary["gold"]["encounter_facts"],
            "claim_facts": summary["gold"]["claim_facts"],
            "quarantined_facts": summary["gold"]["quarantined"],
            "inpatient_encounters": inpatient_encounters,
            "total_claim_cost": str(total_claim_cost),
            "pmpm_months": len(pmpm_rows),
            "member_months": member_months,
            "pmpm_overall": str(
                (total_claim_cost / member_months).quantize(Decimal("0.01"))
            ),
            "pmpm_min_month": min(
                pmpm_rows, key=lambda row: Decimal(row["pmpm"])
            )["service_month"],
            "pmpm_min": str(
                min(Decimal(row["pmpm"]) for row in pmpm_rows)
            ),
            "pmpm_max_month": max(
                pmpm_rows, key=lambda row: Decimal(row["pmpm"])
            )["service_month"],
            "pmpm_max": str(
                max(Decimal(row["pmpm"]) for row in pmpm_rows)
            ),
            "readmissions_30d": len(readmission_rows),
            "latest_encounter_date": latest_encounter,
            "maturity_cutoff": (
                date.fromisoformat(latest_encounter) - timedelta(days=30)
            ).isoformat() if latest_encounter else None,
        },
        "prevalence_top5": prevalence[:5],
        "quality": {
            "passed": summary["quality"]["passed"],
            "checks": summary["quality"]["checks"],
            "statuses": dict(sorted(check_statuses.items())),
            "warnings": summary["quality"]["warnings"],
            "failures": summary["quality"]["failures"],
        },
    }


def _money(value: str) -> str:
    return f"${Decimal(value):,.2f}"


def render_results_markdown(results: dict) -> str:
    """Render the metrics dict as the README Results section body."""
    bronze, silver, gold, quality = (
        results["bronze"], results["silver"], results["gold"],
        results["quality"],
    )
    abnormal_pct = (
        100.0 * silver["abnormal_observations"] / silver["observation_rows"]
        if silver["observation_rows"] else 0.0
    )
    readmission_pct = (
        100.0 * gold["readmissions_30d"] / gold["inpatient_encounters"]
        if gold["inpatient_encounters"] else 0.0
    )
    statuses = ", ".join(
        f"{count} {status}" for status, count in quality["statuses"].items()
    )
    lines = [
        f"Generated by `python -m healthcare_de.results` from a seeded "
        f"synthetic run (seed {results['seed']}, "
        f"{results['patient_count']} patients, logical date "
        f"{results['logical_date']}). Tests pin this section to the "
        f"code, so these numbers are what the pipeline actually "
        f"produces today — synthetic data only, no real patients.",
        "",
        "| Layer | Result |",
        "| --- | --- |",
        f"| Bronze | {bronze['records']:,} records landed "
        f"({bronze['patients']} Patient, {bronze['encounters']:,} "
        f"Encounter, {bronze['claims']:,} Claim) |",
        f"| Silver patients | {silver['dim_patient_rows']} SCD2 rows, "
        f"{silver['current_patients']} current, "
        f"{silver['quarantined_patients']} quarantined, "
        f"{silver['duplicates_removed']} duplicates removed |",
        f"| Silver conditions | {silver['condition_rows']:,} "
        f"(patient, ICD-10) rows, {silver['active_chronic_rows']:,} "
        f"active chronic |",
        f"| Silver observations | {silver['observation_rows']:,} rows, "
        f"{silver['abnormal_observations']:,} abnormal "
        f"({abnormal_pct:.1f}%) |",
        f"| Silver medications | {silver['medication_rows']:,} current "
        f"(patient, RxNorm) rows, {silver['active_medication_rows']:,} "
        f"active, {silver['polypharmacy_patients']} polypharmacy "
        f"(≥5 active) patients |",
        f"| Gold facts | {gold['encounter_facts']:,} encounter facts "
        f"({gold['inpatient_encounters']:,} inpatient), "
        f"{gold['claim_facts']:,} claim facts, "
        f"{gold['quarantined_facts']} quarantined |",
        f"| Gold marts | patient 360: {gold['patient_360_rows']} rows; "
        f"PMPM: {gold['pmpm_months']} service months; "
        f"readmissions: {gold['readmissions_30d']} rows |",
        f"| Quality gate | {'PASS' if quality['passed'] else 'FAIL'} — "
        f"{quality['checks']} reconciliation checks ({statuses}) |",
        "",
        f"**Cost.** Total claim cost {_money(gold['total_claim_cost'])} "
        f"over {gold['member_months']:,} member-months = "
        f"{_money(gold['pmpm_overall'])} PMPM overall; monthly PMPM "
        f"ranges {_money(gold['pmpm_min'])} "
        f"({gold['pmpm_min_month']}) to {_money(gold['pmpm_max'])} "
        f"({gold['pmpm_max_month']}). PMPM is a ratio of sums with the "
        f"member denominator, per `docs/powerbi.md`.",
        "",
        f"**Readmissions.** {gold['readmissions_30d']} inpatient "
        f"readmissions within 30 days of a prior discharge "
        f"({readmission_pct:.1f}% of {gold['inpatient_encounters']:,} "
        f"inpatient encounters; same-day transfers excluded). The "
        f"Power BI rate additionally restricts the denominator to "
        f"discharges matured by {gold['maturity_cutoff']} (30 days "
        f"before the latest encounter, "
        f"{gold['latest_encounter_date']}).",
        "",
        "**Most prevalent active conditions** (distinct patients):",
        "",
        "| ICD-10 | Condition | Patients | Prevalence |",
        "| --- | --- | ---: | ---: |",
    ]
    for row in results["prevalence_top5"]:
        lines.append(
            f"| {row['icd10_code']} | {row['display']} | "
            f"{row['patients']} | {row['prevalence_pct']:.2f}% |"
        )
    return "\n".join(lines) + "\n"


def splice_readme(readme_text: str, section_body: str) -> str:
    """Replace the marked Results section body in README text."""
    start = readme_text.index(START_MARKER) + len(START_MARKER)
    end = readme_text.index(END_MARKER)
    if end < start:
        raise ValueError("results markers are out of order")
    return (
        readme_text[:start] + "\n\n" + section_body + "\n"
        + readme_text[end:]
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Print or splice the generated README Results section."
    )
    parser.add_argument(
        "--update-readme",
        metavar="PATH",
        help="rewrite the marked Results section in this README in place",
    )
    args = parser.parse_args(argv)
    section = render_results_markdown(collect_results())
    if args.update_readme:
        path = Path(args.update_readme)
        path.write_text(
            splice_readme(path.read_text(encoding="utf-8"), section),
            encoding="utf-8",
        )
        print(f"updated {path}")
    else:
        print(section, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
