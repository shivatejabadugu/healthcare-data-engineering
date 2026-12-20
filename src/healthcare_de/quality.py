"""Data-quality reconciliation report: bronze -> silver -> gold.

Every layer of this platform promises the same contract -- no record is
silently dropped -- and this module is where that promise is audited
end to end instead of trusted. One report runs over a set of bronze
records and checks, in order:

1. **Bronze accounting** -- every input record is routed exactly once:
   patient records (FHIR ``Patient`` + HL7 ADT) to the silver patient
   build, ``Encounter``/``Claim`` to fact conformance, and anything
   else counted as unsupported rather than ignored.
2. **Silver accounting** -- duplicates removed + quarantined +
   conformed observations equals patient input; the same identity for
   encounter/claim facts. Quarantine is broken down by reason so a
   spike in one failure mode is visible, not averaged away.
3. **SCD2 integrity** -- exactly one current row per patient, closed
   rows have ``effective_to > effective_from``, and validity windows
   for a patient never overlap.
4. **Referential integrity** -- every encounter/claim patient exists in
   the patient dimension, and every claim's encounter reference (when
   present) exists among conformed encounters. Orphans are counted and
   sampled: gold marts exclude them by design, so this is the check
   that keeps that exclusion honest.
5. **Gold tie-outs** -- patient 360 has one row per current patient;
   patient-360 claim cost plus orphan claim cost equals total claim
   fact cost to the cent; PMPM monthly totals sum back to the same
   claim total; every flagged readmission sits inside its window and
   references real encounters.
6. **Freshness** -- the newest bronze ``ingested_at`` is within the
   SLA of an explicit ``as_of`` clock. The clock is a parameter, never
   ``now()``, so a report is reproducible for a given input.

Checks report ``pass`` / ``warn`` / ``fail``. A report ``passed`` when
nothing failed; warnings (e.g. a quarantine rate above threshold, or
freshness not evaluated) do not fail the pipeline but stay visible.
Money stays ``Decimal``; JSON rendering serialises it as a string so
no float ever touches a claim total. Synthetic data only.
"""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from healthcare_de.bronze import BronzeRecord
from healthcare_de.gold import (
    ClaimFact,
    EncounterFact,
    conform_facts,
    patient_360,
    pmpm,
    readmissions,
)
from healthcare_de.silver import PatientVersion, conform_patients

PASS, WARN, FAIL = "pass", "warn", "fail"
_SAMPLE_LIMIT = 5


@dataclass(frozen=True)
class Check:
    """One reconciliation check and the evidence behind its verdict."""

    name: str
    status: str  # PASS / WARN / FAIL
    detail: str
    metrics: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "status": self.status,
            "detail": self.detail,
            "metrics": {
                key: str(value) if isinstance(value, Decimal) else value
                for key, value in self.metrics.items()
            },
        }


@dataclass
class ReconciliationReport:
    """The full bronze -> silver -> gold audit for one record set."""

    checks: list[Check] = field(default_factory=list)
    bronze_by_type: dict = field(default_factory=dict)
    quarantine_by_reason: dict = field(default_factory=dict)
    totals: dict = field(default_factory=dict)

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
            "passed": self.passed,
            "bronze_by_type": dict(sorted(self.bronze_by_type.items())),
            "quarantine_by_reason": dict(sorted(self.quarantine_by_reason.items())),
            "totals": {
                key: str(value) if isinstance(value, Decimal) else value
                for key, value in sorted(self.totals.items())
            },
            "checks": [check.to_dict() for check in self.checks],
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"

    def to_markdown(self) -> str:
        verdict = "PASS" if self.passed else "FAIL"
        lines = [
            "# Data-quality reconciliation report",
            "",
            f"**Overall: {verdict}** "
            f"({len(self.failures)} failed, {len(self.warnings)} warnings, "
            f"{len(self.checks)} checks)",
            "",
            "## Bronze volume by record type",
            "",
            "| Record type | Records |",
            "|---|---:|",
        ]
        lines += [
            f"| {record_type} | {count} |"
            for record_type, count in sorted(self.bronze_by_type.items())
        ]
        lines += ["", "## Checks", "", "| Check | Status | Detail |", "|---|---|---|"]
        lines += [
            f"| {check.name} | {check.status.upper()} | {check.detail} |"
            for check in self.checks
        ]
        if self.quarantine_by_reason:
            lines += [
                "", "## Quarantine by reason", "",
                "| Reason | Records |", "|---|---:|",
            ]
            lines += [
                f"| {reason} | {count} |"
                for reason, count in sorted(self.quarantine_by_reason.items())
            ]
        return "\n".join(lines) + "\n"

    def write(self, directory: str | Path) -> tuple[Path, Path]:
        """Write ``reconciliation.json`` and ``reconciliation.md``."""
        target = Path(directory)
        target.mkdir(parents=True, exist_ok=True)
        json_path = target / "reconciliation.json"
        md_path = target / "reconciliation.md"
        json_path.write_text(self.to_json(), encoding="utf-8")
        md_path.write_text(self.to_markdown(), encoding="utf-8")
        return json_path, md_path


# ------------------------------------------------------------ check units ----

def _record_type(record: BronzeRecord | dict) -> str:
    return record.record_type if isinstance(record, BronzeRecord) else record["record_type"]


def _ingested_at(record: BronzeRecord | dict) -> str:
    return record.ingested_at if isinstance(record, BronzeRecord) else record["ingested_at"]


def check_scd2_integrity(dim_patient: list[PatientVersion]) -> Check:
    """One current row per patient; windows ordered and non-overlapping."""
    problems: list[str] = []
    by_patient: dict[str, list[PatientVersion]] = {}
    for row in dim_patient:
        by_patient.setdefault(row.patient_id, []).append(row)
    for patient_id, rows in sorted(by_patient.items()):
        current = [row for row in rows if row.is_current]
        if len(current) != 1:
            problems.append(f"{patient_id}: {len(current)} current rows")
        ordered = sorted(rows, key=lambda row: row.effective_from)
        for row in ordered:
            if row.is_current and row.effective_to is not None:
                problems.append(f"{patient_id}: current row is closed")
            if not row.is_current and (
                row.effective_to is None or row.effective_to <= row.effective_from
            ):
                problems.append(f"{patient_id}: closed row has empty window")
        for earlier, later in zip(ordered, ordered[1:]):
            if earlier.effective_to is None or earlier.effective_to > later.effective_from:
                problems.append(f"{patient_id}: overlapping validity windows")
    return Check(
        name="scd2_integrity",
        status=FAIL if problems else PASS,
        detail=(
            "; ".join(problems[:_SAMPLE_LIMIT])
            if problems
            else f"{len(by_patient)} patients, one current row each, "
            "windows ordered and non-overlapping"
        ),
        metrics={
            "patients": len(by_patient),
            "dim_rows": len(dim_patient),
            "problems": len(problems),
        },
    )


def check_referential_integrity(
    dim_patient: list[PatientVersion],
    encounters: list[EncounterFact],
    claims: list[ClaimFact],
) -> Check:
    """Fact patients exist in the dimension; claim encounters exist."""
    known_patients = {row.patient_id for row in dim_patient}
    known_encounters = {encounter.encounter_id for encounter in encounters}
    orphan_encounters = [e for e in encounters if e.patient_id not in known_patients]
    orphan_claims = [c for c in claims if c.patient_id not in known_patients]
    dangling_claims = [
        c for c in claims
        if c.encounter_id is not None and c.encounter_id not in known_encounters
    ]
    problems = len(orphan_encounters) + len(orphan_claims) + len(dangling_claims)
    samples = (
        [f"encounter {e.encounter_id} -> unknown patient {e.patient_id}"
         for e in orphan_encounters]
        + [f"claim {c.claim_id} -> unknown patient {c.patient_id}"
           for c in orphan_claims]
        + [f"claim {c.claim_id} -> unknown encounter {c.encounter_id}"
           for c in dangling_claims]
    )
    return Check(
        name="referential_integrity",
        status=FAIL if problems else PASS,
        detail=(
            "; ".join(samples[:_SAMPLE_LIMIT])
            if problems
            else "every encounter/claim patient and claim encounter resolves"
        ),
        metrics={
            "orphan_encounters": len(orphan_encounters),
            "orphan_claims": len(orphan_claims),
            "dangling_claim_encounters": len(dangling_claims),
        },
    )


def check_gold_tieouts(
    dim_patient: list[PatientVersion],
    encounters: list[EncounterFact],
    claims: list[ClaimFact],
    *,
    readmission_window_days: int = 30,
) -> list[Check]:
    """Patient 360 / PMPM / readmissions tie back to the conformed facts."""
    current_patients = {row.patient_id for row in dim_patient if row.is_current}
    mart = patient_360(dim_patient, encounters, claims)
    claim_total = sum((claim.total for claim in claims), Decimal("0.00"))
    mart_total = sum((row["total_claim_cost"] for row in mart), Decimal("0.00"))
    orphan_total = sum(
        (claim.total for claim in claims if claim.patient_id not in current_patients),
        Decimal("0.00"),
    )
    checks = [
        Check(
            name="patient_360_coverage",
            status=PASS if len(mart) == len(current_patients) else FAIL,
            detail=(
                f"{len(mart)} patient-360 rows for "
                f"{len(current_patients)} current patients"
            ),
            metrics={
                "patient_360_rows": len(mart),
                "current_patients": len(current_patients),
            },
        ),
        Check(
            name="claim_cost_tieout",
            status=PASS if mart_total + orphan_total == claim_total else FAIL,
            detail=(
                f"patient-360 {mart_total} + orphan claims {orphan_total} "
                f"vs claim facts {claim_total}"
            ),
            metrics={
                "patient_360_cost": mart_total,
                "orphan_claim_cost": orphan_total,
                "claim_fact_cost": claim_total,
            },
        ),
    ]

    if current_patients:
        pmpm_total = sum(
            (row["total_cost"] for row in pmpm(claims, len(current_patients))),
            Decimal("0.00"),
        )
        checks.append(Check(
            name="pmpm_tieout",
            status=PASS if pmpm_total == claim_total else FAIL,
            detail=f"PMPM months sum to {pmpm_total} vs claim facts {claim_total}",
            metrics={"pmpm_total_cost": pmpm_total, "claim_fact_cost": claim_total},
        ))
    else:
        checks.append(Check(
            name="pmpm_tieout",
            status=WARN,
            detail="no current patients: PMPM denominator is zero, not evaluated",
            metrics={"claim_fact_cost": claim_total},
        ))

    flagged = readmissions(encounters, window_days=readmission_window_days)
    known_encounters = {encounter.encounter_id for encounter in encounters}
    bad_flags = [
        row for row in flagged
        if not 1 <= row["days_since_discharge"] <= readmission_window_days
        or row["index_encounter_id"] not in known_encounters
        or row["readmission_encounter_id"] not in known_encounters
    ]
    checks.append(Check(
        name="readmission_window",
        status=FAIL if bad_flags else PASS,
        detail=(
            f"{len(bad_flags)} readmission flags outside the "
            f"1-{readmission_window_days} day window or referencing "
            "unknown encounters"
            if bad_flags
            else f"{len(flagged)} readmissions, all inside the "
            f"1-{readmission_window_days} day window"
        ),
        metrics={"readmissions": len(flagged), "invalid_flags": len(bad_flags)},
    ))
    return checks


def check_freshness(
    records: list[BronzeRecord | dict],
    *,
    as_of: datetime | None,
    sla_hours: float,
) -> Check:
    """Newest bronze landing is within ``sla_hours`` of ``as_of``."""
    if not records:
        return Check(
            name="freshness", status=WARN,
            detail="no bronze records: freshness not evaluated", metrics={},
        )
    newest = max(_ingested_at(record) for record in records)
    if as_of is None:
        return Check(
            name="freshness", status=WARN,
            detail=f"newest bronze record {newest}; no as_of clock supplied, "
            "SLA not evaluated",
            metrics={"newest_ingested_at": newest},
        )
    age_hours = (as_of - datetime.fromisoformat(newest)).total_seconds() / 3600
    return Check(
        name="freshness",
        status=PASS if age_hours <= sla_hours else FAIL,
        detail=(
            f"newest bronze record {newest} is {age_hours:.1f}h old "
            f"at {as_of.isoformat()} (SLA {sla_hours:g}h)"
        ),
        metrics={
            "newest_ingested_at": newest,
            "age_hours": round(age_hours, 2),
            "sla_hours": sla_hours,
        },
    )


# ----------------------------------------------------------------- report ----

def build_reconciliation(
    records: list[BronzeRecord | dict],
    *,
    as_of: datetime | None = None,
    freshness_sla_hours: float = 24.0,
    quarantine_warn_rate: float = 0.05,
    readmission_window_days: int = 30,
) -> ReconciliationReport:
    """Run the full bronze -> silver -> gold audit over bronze records."""
    patient_records = [
        record for record in records
        if _record_type(record) == "Patient"
        or _record_type(record).startswith("HL7:ADT")
    ]
    fact_records = [
        record for record in records
        if _record_type(record) in ("Encounter", "Claim")
    ]
    unsupported = len(records) - len(patient_records) - len(fact_records)

    silver = conform_patients(patient_records)
    facts = conform_facts(fact_records)
    quarantine = silver.quarantine + facts.quarantine
    duplicates = silver.stats["duplicates_removed"] + facts.stats["duplicates_removed"]
    conformed = (
        silver.stats["conformed_observations"]
        + len(facts.encounters) + len(facts.claims)
    )

    report = ReconciliationReport(
        bronze_by_type=dict(Counter(_record_type(r) for r in records)),
        quarantine_by_reason=dict(Counter(q.reason for q in quarantine)),
        totals={
            "bronze_records": len(records),
            "duplicates_removed": duplicates,
            "quarantined": len(quarantine),
            "conformed": conformed,
            "unsupported_records": unsupported,
            "current_patients": silver.stats["current_patients"],
            "encounter_facts": len(facts.encounters),
            "claim_facts": len(facts.claims),
            "claim_fact_cost": sum(
                (claim.total for claim in facts.claims), Decimal("0.00")
            ),
        },
    )

    accounted = duplicates + len(quarantine) + conformed + unsupported
    report.checks.append(Check(
        name="bronze_accounting",
        status=PASS if accounted == len(records) and unsupported == 0 else FAIL,
        detail=(
            f"{len(records)} bronze = {duplicates} duplicates + "
            f"{len(quarantine)} quarantined + {conformed} conformed"
            + (f" + {unsupported} unsupported" if unsupported else "")
        ),
        metrics={
            "bronze_records": len(records),
            "accounted_records": accounted,
            "unsupported_records": unsupported,
        },
    ))
    report.checks.append(Check(
        name="silver_accounting",
        status=PASS if silver.reconciles() else FAIL,
        detail=(
            f"patient input {silver.stats['input_records']} = "
            f"{silver.stats['duplicates_removed']} duplicates + "
            f"{silver.stats['quarantined']} quarantined + "
            f"{silver.stats['conformed_observations']} conformed observations"
        ),
        metrics=dict(silver.stats),
    ))
    report.checks.append(Check(
        name="fact_accounting",
        status=PASS if facts.reconciles() else FAIL,
        detail=(
            f"fact input {facts.stats['input_records']} = "
            f"{facts.stats['duplicates_removed']} duplicates + "
            f"{facts.stats['quarantined']} quarantined + "
            f"{len(facts.encounters)} encounters + {len(facts.claims)} claims"
        ),
        metrics=dict(facts.stats),
    ))

    quarantine_rate = len(quarantine) / len(records) if records else 0.0
    report.checks.append(Check(
        name="quarantine_rate",
        status=WARN if quarantine_rate > quarantine_warn_rate else PASS,
        detail=(
            f"{len(quarantine)} of {len(records)} records quarantined "
            f"({quarantine_rate:.1%}, warn above {quarantine_warn_rate:.0%})"
        ),
        metrics={
            "quarantined": len(quarantine),
            "quarantine_rate": round(quarantine_rate, 4),
        },
    ))

    report.checks.append(check_scd2_integrity(silver.dim_patient))
    report.checks.append(check_referential_integrity(
        silver.dim_patient, facts.encounters, facts.claims
    ))
    report.checks.extend(check_gold_tieouts(
        silver.dim_patient, facts.encounters, facts.claims,
        readmission_window_days=readmission_window_days,
    ))
    report.checks.append(check_freshness(
        records, as_of=as_of, sla_hours=freshness_sla_hours
    ))
    return report


def _demo() -> int:
    """Reconcile a deterministic synthetic pipeline and print the report."""
    from datetime import timezone

    from healthcare_de.bronze import ingest_fhir_bundle
    from healthcare_de.synthetic import (
        generate_claims,
        generate_encounters,
        generate_patients,
    )

    patients = generate_patients(40, seed=42)
    encounters = generate_encounters(patients, seed=42)
    claims = generate_claims(encounters, seed=42)
    ingested_at = "2026-01-15T00:00:00+00:00"
    records = ingest_fhir_bundle(
        {
            "resourceType": "Bundle",
            "entry": [
                {"resource": resource}
                for resource in [p.to_fhir() for p in patients] + encounters + claims
            ],
        },
        source_system="synthetic-ehr",
        batch_id="batch-1",
        ingested_at=ingested_at,
    )
    report = build_reconciliation(
        records,
        as_of=datetime(2026, 1, 15, 12, tzinfo=timezone.utc),
    )
    print(report.to_markdown(), end="")
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(_demo())
