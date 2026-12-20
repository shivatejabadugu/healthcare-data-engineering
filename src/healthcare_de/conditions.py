"""Silver conformance for FHIR Condition resources (the problem list).

Conditions arrive in bronze like every other FHIR resource. This module
turns them into one conformed row per (patient, ICD-10 code) -- the grain
a problem list actually has -- with the same contract as the patient
dimension: exact bronze replays dedupe, invalid records quarantine with
a machine-readable reason instead of dropping, and row counts reconcile
bronze -> silver.

Two conformance decisions worth stating:

1. **Latest observation wins per diagnosis.** The same condition is
   re-sent as its clinical status moves (active -> resolved). Silver
   keeps the most recently ingested version per (patient, code), so a
   resolved acute condition does not linger as active forever.
2. **Chronic classification is derived, not trusted.** Sources rarely
   flag chronicity consistently, so ``is_chronic`` comes from the ICD-10
   code against a stated prefix list, identical for every source system.

Synthetic data only.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

# ICD-10-CM shape: letter, two digits, optional decimal extension.
_ICD10 = re.compile(r"^[A-Z][0-9]{2}(\.[0-9A-Z]{1,4})?$")

VALID_CLINICAL_STATUSES = {"active", "recurrence", "relapse",
                           "inactive", "remission", "resolved"}

# ICD-10 prefixes treated as chronic for cohort/prevalence reporting.
CHRONIC_PREFIXES = ("E11", "I10", "J45", "N18", "I50", "E78", "E66",
                    "F32", "F41", "M19", "G40", "K21")


@dataclass(frozen=True)
class ConditionRow:
    """One conformed problem-list row: one diagnosis for one patient."""

    condition_id: str
    patient_id: str
    icd10_code: str
    display: str
    clinical_status: str
    is_chronic: bool
    onset_date: str  # ISO date
    source_system: str
    ingested_at: str


@dataclass
class ConditionResult:
    fact_condition: list[ConditionRow] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every input record is accounted for exactly once."""
        s = self.stats
        return s["input_records"] == (
            s["duplicates_removed"] + s["quarantined"]
            + s["conformed_observations"]
        )


def is_chronic(icd10_code: str) -> bool:
    return icd10_code.upper().startswith(CHRONIC_PREFIXES)


def _coding(payload: dict, field_name: str) -> dict:
    """First coding entry of a FHIR CodeableConcept field, or {}."""
    concept = payload.get(field_name) or {}
    codings = concept.get("coding") or [{}]
    first = codings[0]
    return first if isinstance(first, dict) else {}


def _condition_observation(record: dict) -> tuple[ConditionRow | None, str | None]:
    if record["record_type"] != "Condition" or not isinstance(record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]

    reference = str((payload.get("subject") or {}).get("reference") or "")
    if not reference.startswith("Patient/") or not reference.split("/", 1)[1]:
        return None, "missing_patient_reference"
    patient_id = reference.split("/", 1)[1]

    code_coding = _coding(payload, "code")
    icd10_code = str(code_coding.get("code") or "").strip().upper()
    if not _ICD10.match(icd10_code):
        return None, "invalid_icd10_code"

    status = str(_coding(payload, "clinicalStatus").get("code") or "").strip().lower()
    if status not in VALID_CLINICAL_STATUSES:
        return None, "invalid_clinical_status"

    onset_raw = str(payload.get("onsetDateTime") or "")[:10]
    try:
        onset = date.fromisoformat(onset_raw)
    except ValueError:
        return None, "invalid_onset_date"
    if onset > date.fromisoformat(record["ingested_at"][:10]):
        return None, "onset_after_ingestion"

    display = str(code_coding.get("display")
                  or (payload.get("code") or {}).get("text") or "").strip()
    return ConditionRow(
        condition_id=str(payload.get("id") or record["natural_key"]),
        patient_id=patient_id,
        icd10_code=icd10_code,
        display=display,
        clinical_status=status,
        is_chronic=is_chronic(icd10_code),
        onset_date=onset.isoformat(),
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_conditions(records: list[BronzeRecord | dict]) -> ConditionResult:
    """Full silver pass for Conditions over bronze records.

    After dedupe/validation, observations collapse to the latest version
    per (patient, ICD-10 code); superseded versions are counted in
    ``stats["superseded_observations"]`` so the collapse is visible, not
    silent.
    """
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[ConditionRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _condition_observation(record)
        if row is None:
            quarantine.append(QuarantineRecord(
                record_type=record["record_type"],
                natural_key=record["natural_key"],
                payload_hash=record["payload_hash"],
                batch_id=record["batch_id"],
                source_system=record["source_system"],
                ingested_at=record["ingested_at"],
                reason=reason or "unknown",
            ))
        else:
            observations.append(row)

    latest: dict[tuple[str, str], ConditionRow] = {}
    for row in sorted(observations, key=lambda r: (r.ingested_at, r.condition_id)):
        latest[(row.patient_id, row.icd10_code)] = row
    fact = sorted(latest.values(),
                  key=lambda r: (r.patient_id, r.icd10_code))

    return ConditionResult(
        fact_condition=fact,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "superseded_observations": len(observations) - len(fact),
            "fact_condition_rows": len(fact),
            "patients_with_conditions": len({r.patient_id for r in fact}),
            "active_chronic_rows": sum(
                1 for r in fact if r.is_chronic and r.clinical_status == "active"
            ),
        },
    )


def condition_prevalence(
    rows: list[ConditionRow], total_patients: int,
) -> list[dict]:
    """Distinct-patient prevalence per ICD-10 code, most prevalent first.

    Counts patients, not rows, and only currently active conditions, so
    a resolved acute episode never inflates a chronic-disease cohort.
    """
    if total_patients <= 0:
        raise ValueError("total_patients must be positive")
    patients_by_code: dict[str, set[str]] = {}
    meta: dict[str, ConditionRow] = {}
    for row in rows:
        if row.clinical_status != "active":
            continue
        patients_by_code.setdefault(row.icd10_code, set()).add(row.patient_id)
        meta[row.icd10_code] = row
    prevalence = [{
        "icd10_code": code,
        "display": meta[code].display,
        "is_chronic": meta[code].is_chronic,
        "patients": len(patient_ids),
        "prevalence_pct": round(100.0 * len(patient_ids) / total_patients, 2),
    } for code, patient_ids in patients_by_code.items()]
    return sorted(prevalence,
                  key=lambda r: (-r["patients"], r["icd10_code"]))
