"""Silver conformance for FHIR Procedure resources.

Procedures are the CPT-coded work done during an encounter
(surgical / diagnostic / therapeutic). This module is the full
silver pass over the Procedure feed, with the same contract as the
other silver modules: exact bronze replays dedupe, invalid records
quarantine with a machine-readable reason instead of dropping, and
row counts reconcile bronze -> silver.

Two conformance decisions worth stating:

1. **Latest version wins per procedure.** A procedure is re-sent as
   it moves preparation -> in-progress -> completed (or not-done).
   Silver keeps the most recently ingested version per procedure
   id, so volume never double-counts a status progression.
   Superseded versions are counted in stats.
2. **A procedure must belong to an encounter, and a completed one
   must say when it was performed.** Procedure volume is reported
   per encounter/month; an orphan procedure (no Encounter
   reference) cannot join throughput or cost, so it quarantines as
   ``missing_encounter_reference`` rather than landing unjoinable.
   ``not-done`` procedures legitimately have no performed period
   (they carry a status reason instead); every other status
   without one quarantines as ``missing_performed_period``.

Not-done / entered-in-error procedures are kept as conformed rows
(they are real feed history) but excluded from every aggregate
here, which counts completed procedures only. Synthetic data only.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

_CPT = re.compile(r"^[0-9]{5}$")
_ICD10 = re.compile(r"^[A-Z][0-9]{2}(\.[0-9A-Z]{1,4})?$")

# FHIR R4 Procedure.status valueset.
VALID_STATUSES = {"preparation", "in-progress", "not-done",
                  "on-hold", "stopped", "completed",
                  "entered-in-error", "unknown"}

# Procedure category buckets this platform contracts for
# (placeholder code system in the synthetic feed).
VALID_CATEGORIES = {"surgical", "diagnostic", "therapeutic"}


@dataclass(frozen=True)
class ProcedureRow:
    """One conformed procedure: latest version per procedure id."""

    procedure_id: str
    patient_id: str
    encounter_id: str
    status: str
    category: str  # surgical / diagnostic / therapeutic
    cpt_code: str
    display: str
    performed_start: str  # ISO date; "" for not-done
    performed_end: str  # ISO date; "" for not-done
    reason_icd10_code: str  # "" for legacy text-only reasonCode
    reason_text: str
    location_id: str
    source_system: str
    ingested_at: str

    @property
    def is_completed(self) -> bool:
        return self.status == "completed"

    @property
    def is_surgical(self) -> bool:
        return self.category == "surgical"


@dataclass
class ProcedureResult:
    fact_procedure: list[ProcedureRow] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every input record is accounted for exactly once."""
        s = self.stats
        return s["input_records"] == (
            s["duplicates_removed"] + s["quarantined"]
            + s["conformed_observations"]
        )


def _coding(concept: object) -> dict:
    """First coding of a FHIR CodeableConcept, or {}."""
    if not isinstance(concept, dict):
        return {}
    codings = concept.get("coding") or [{}]
    first = codings[0] if codings else {}
    return first if isinstance(first, dict) else {}


def _iso_date(value: object) -> date | None:
    try:
        return date.fromisoformat(str(value)[:10])
    except (TypeError, ValueError):
        return None


def _reference_id(payload: dict, field_name: str, prefix: str) -> str:
    reference = str((payload.get(field_name) or {}).get("reference") or "")
    if reference.startswith(prefix) and reference.split("/", 1)[1]:
        return reference.split("/", 1)[1]
    return ""


def _procedure_observation(
    record: dict,
) -> tuple[ProcedureRow | None, str | None]:
    if record["record_type"] != "Procedure" or not isinstance(
            record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]

    procedure_id = str(payload.get("id") or "").strip()
    if not procedure_id:
        return None, "missing_procedure_id"

    patient_id = _reference_id(payload, "subject", "Patient/")
    if not patient_id:
        return None, "missing_patient_reference"

    encounter_id = _reference_id(payload, "encounter", "Encounter/")
    if not encounter_id:
        return None, "missing_encounter_reference"

    status = str(payload.get("status") or "").strip().lower()
    if status not in VALID_STATUSES:
        return None, f"invalid_procedure_status:{status or 'missing'}"

    category = str(_coding(payload.get("category")).get("code")
                   or "").strip().lower()
    if category not in VALID_CATEGORIES:
        return None, f"invalid_procedure_category:{category or 'missing'}"

    code_coding = _coding(payload.get("code"))
    cpt_code = str(code_coding.get("code") or "").strip()
    if not _CPT.match(cpt_code):
        return None, "invalid_cpt_code"

    period = payload.get("performedPeriod") or {}
    performed_start = _iso_date(period.get("start"))
    performed_end = _iso_date(period.get("end")) or performed_start
    if performed_start is None:
        if period.get("start"):
            return None, "invalid_performed_period"
        if status != "not-done":
            return None, "missing_performed_period"
        performed_start = performed_end = None
    else:
        if performed_end is None or performed_end < performed_start:
            return None, "performed_end_before_start"
        if performed_start > date.fromisoformat(record["ingested_at"][:10]):
            return None, "performed_after_ingestion"

    reasons = payload.get("reasonCode") or [{}]
    reason = reasons[0] if reasons and isinstance(reasons[0], dict) else {}
    reason_code = str(_coding(reason).get("code") or "").strip().upper()
    if reason_code and not _ICD10.match(reason_code):
        return None, "invalid_reason_icd10_code"

    return ProcedureRow(
        procedure_id=procedure_id,
        patient_id=patient_id,
        encounter_id=encounter_id,
        status=status,
        category=category,
        cpt_code=cpt_code,
        display=str(code_coding.get("display")
                    or (payload.get("code") or {}).get("text")
                    or "").strip(),
        performed_start=(performed_start.isoformat()
                         if performed_start else ""),
        performed_end=performed_end.isoformat() if performed_end else "",
        reason_icd10_code=reason_code,
        reason_text=str(reason.get("text") or "").strip(),
        location_id=_reference_id(payload, "location", "Location/"),
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_procedures(
    records: list[BronzeRecord | dict],
) -> ProcedureResult:
    """Full silver pass for Procedures over bronze records.

    After dedupe/validation, versions collapse to the latest per
    procedure id; superseded versions are counted in
    ``stats["superseded_observations"]`` so the collapse is visible,
    not silent.
    """
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[ProcedureRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _procedure_observation(record)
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

    latest: dict[str, ProcedureRow] = {}
    for row in sorted(observations,
                      key=lambda r: (r.ingested_at, r.procedure_id)):
        latest[row.procedure_id] = row
    fact = sorted(latest.values(),
                  key=lambda r: (r.performed_start, r.procedure_id))

    completed = [r for r in fact if r.is_completed]
    return ProcedureResult(
        fact_procedure=fact,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "superseded_observations": len(observations) - len(fact),
            "fact_procedure_rows": len(fact),
            "completed_procedures": len(completed),
            "not_done_procedures": sum(
                1 for r in fact if r.status == "not-done"),
            "in_progress_procedures": sum(
                1 for r in fact if r.status == "in-progress"),
            "surgical_procedures": sum(
                1 for r in completed if r.category == "surgical"),
            "diagnostic_procedures": sum(
                1 for r in completed if r.category == "diagnostic"),
            "therapeutic_procedures": sum(
                1 for r in completed if r.category == "therapeutic"),
            "patients_with_procedures": len(
                {r.patient_id for r in completed}),
            "encounters_with_procedures": len(
                {r.encounter_id for r in completed}),
        },
    )


def procedure_volume_by_month(rows: list[ProcedureRow]) -> list[dict]:
    """Completed-procedure volume per performed month and category.

    Not-done / in-progress versions never inflate volume; months
    sort chronologically and every category column is present (zero
    when absent) so downstream charts need no reshaping.
    """
    by_month: dict[str, dict] = {}
    for row in rows:
        if not row.is_completed:
            continue
        month = row.performed_start[:7]
        bucket = by_month.setdefault(month, {
            "service_month": month, "surgical": 0, "diagnostic": 0,
            "therapeutic": 0, "total": 0, "distinct_patients": set(),
            "distinct_encounters": set(),
        })
        bucket[row.category] += 1
        bucket["total"] += 1
        bucket["distinct_patients"].add(row.patient_id)
        bucket["distinct_encounters"].add(row.encounter_id)
    return [{
        **{k: v for k, v in by_month[month].items()
           if not k.startswith("distinct_")},
        "distinct_patients": len(by_month[month]["distinct_patients"]),
        "distinct_encounters": len(by_month[month]["distinct_encounters"]),
    } for month in sorted(by_month)]


def top_procedures(rows: list[ProcedureRow], limit: int = 10) -> list[dict]:
    """Most-performed completed procedures by CPT code.

    The denominator for ``share_pct`` is completed procedures only --
    the population procedure-mix reporting actually describes.
    """
    completed = [r for r in rows if r.is_completed]
    by_code: dict[str, dict] = {}
    for row in completed:
        bucket = by_code.setdefault(row.cpt_code, {
            "cpt_code": row.cpt_code, "display": row.display,
            "category": row.category, "procedures": 0,
            "distinct_patients": set(),
        })
        bucket["procedures"] += 1
        bucket["distinct_patients"].add(row.patient_id)
    total = len(completed)
    ranked = sorted(by_code.values(),
                    key=lambda b: (-b["procedures"], b["cpt_code"]))
    return [{
        "cpt_code": bucket["cpt_code"],
        "display": bucket["display"],
        "category": bucket["category"],
        "procedures": bucket["procedures"],
        "distinct_patients": len(bucket["distinct_patients"]),
        "share_pct": round(100.0 * bucket["procedures"] / total, 2)
        if total else 0.0,
    } for bucket in ranked[:limit]]
