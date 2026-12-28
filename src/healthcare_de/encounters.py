"""Silver conformance for FHIR Encounter resources (expanded).

Encounters were originally conformed only as a thin gold fact (id,
patient, class, period, reason text). This module is the full silver
pass over the expanded Encounter feed: visit/service type, priority,
coded reason (ICD-10), hospitalisation admit source and discharge
disposition, location, and length -- with the same contract as the
other silver modules: exact bronze replays dedupe, invalid records
quarantine with a machine-readable reason instead of dropping, and
row counts reconcile bronze -> silver.

Two conformance decisions worth stating:

1. **Latest version wins per encounter.** An encounter is re-sent as
   it moves planned -> in-progress -> finished (and occasionally
   cancelled). Silver keeps the most recently ingested version per
   encounter id, so throughput and length-of-stay never double-count
   a status progression. Superseded versions are counted in stats.
2. **A finished inpatient stay must say where the patient went.**
   Discharge disposition drives readmission denominators and
   post-acute reporting; a finished IMP encounter without one is a
   data-quality defect, quarantined as
   ``missing_discharge_disposition`` rather than silently bucketed
   as "home". Legacy text-only ``reasonCode`` (no ICD-10 coding) is
   still accepted with an empty code -- the expanded feed always
   sends the coding, and a present-but-invalid coding quarantines.

Cancelled / entered-in-error encounters are kept as conformed rows
(they are real feed history) but excluded from every aggregate here,
which counts finished encounters only. Synthetic data only.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

_ICD10 = re.compile(r"^[A-Z][0-9]{2}(\.[0-9A-Z]{1,4})?$")

# FHIR R4 Encounter.status valueset.
VALID_STATUSES = {"planned", "arrived", "triaged", "in-progress",
                  "onleave", "finished", "cancelled",
                  "entered-in-error", "unknown"}

# Encounter class (v3 ActCode subset this platform contracts for).
VALID_CLASSES = {"IMP", "AMB", "EMER"}

VALID_PRIORITIES = {"elective", "routine", "urgent", "emergent"}

# FHIR admit-source valueset (subset the synthetic feed emits).
VALID_ADMIT_SOURCES = {"hosp-trans", "emd", "outp", "born", "gp",
                       "mp", "nursing", "psych", "rehab", "other"}

# FHIR discharge-disposition valueset (subset the feed emits).
VALID_DISCHARGE_DISPOSITIONS = {"home", "other-hcf", "hosp", "long",
                                "aadvice", "exp", "psy", "rehab",
                                "snf", "oth"}


@dataclass(frozen=True)
class EncounterRow:
    """One conformed encounter: latest version per encounter id."""

    encounter_id: str
    patient_id: str
    status: str
    encounter_class: str  # IMP / AMB / EMER
    service_type: str
    visit_type: str
    priority: str
    start_date: str  # ISO date
    end_date: str  # ISO date; discharge for inpatient stays
    length_of_stay_days: int  # end - start; 0 for same-day visits
    length_hours: float | None  # Encounter.length when sent
    reason_icd10_code: str  # "" for legacy text-only reasonCode
    reason_text: str
    admit_source: str  # "" when not hospitalised / not sent
    discharge_disposition: str  # "" unless finished inpatient
    location_id: str
    source_system: str
    ingested_at: str

    @property
    def is_inpatient(self) -> bool:
        return self.encounter_class == "IMP"

    @property
    def is_emergency(self) -> bool:
        return self.encounter_class == "EMER"

    @property
    def is_finished(self) -> bool:
        return self.status == "finished"


@dataclass
class EncounterResult:
    fact_encounter: list[EncounterRow] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every input record is accounted for exactly once."""
        s = self.stats
        return s["input_records"] == (
            s["duplicates_removed"] + s["quarantined"]
            + s["conformed_observations"]
        )


def _coding_code(concept: object) -> str:
    """First coding code of a FHIR CodeableConcept, or ""."""
    if not isinstance(concept, dict):
        return ""
    codings = concept.get("coding") or [{}]
    first = codings[0] if codings else {}
    if not isinstance(first, dict):
        return ""
    return str(first.get("code") or "").strip()


def _first_coding_code(value: object) -> str:
    """Code from a list-of-CodeableConcept field (e.g. Encounter.type)."""
    if isinstance(value, list) and value:
        return _coding_code(value[0])
    return _coding_code(value)


def _iso_date(value: object) -> date | None:
    try:
        return date.fromisoformat(str(value)[:10])
    except (TypeError, ValueError):
        return None


def _encounter_observation(
    record: dict,
) -> tuple[EncounterRow | None, str | None]:
    if record["record_type"] != "Encounter" or not isinstance(
            record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]

    encounter_id = str(payload.get("id") or "").strip()
    if not encounter_id:
        return None, "missing_encounter_id"

    reference = str((payload.get("subject") or {}).get("reference") or "")
    if not reference.startswith("Patient/") or not reference.split("/", 1)[1]:
        return None, "missing_patient_reference"
    patient_id = reference.split("/", 1)[1]

    status = str(payload.get("status") or "").strip().lower()
    if status not in VALID_STATUSES:
        return None, f"invalid_encounter_status:{status or 'missing'}"

    encounter_class = str(
        (payload.get("class") or {}).get("code") or "").strip().upper()
    if encounter_class not in VALID_CLASSES:
        return None, f"invalid_encounter_class:{encounter_class or 'missing'}"

    period = payload.get("period") or {}
    start = _iso_date(period.get("start"))
    end = _iso_date(period.get("end")) or start
    if start is None or end is None:
        return None, "invalid_encounter_period"
    if end < start:
        return None, "encounter_end_before_start"
    if start > date.fromisoformat(record["ingested_at"][:10]):
        return None, "encounter_start_after_ingestion"

    priority = _coding_code(payload.get("priority")).lower()
    if priority and priority not in VALID_PRIORITIES:
        return None, f"invalid_priority:{priority}"

    reasons = payload.get("reasonCode") or [{}]
    reason = reasons[0] if reasons and isinstance(reasons[0], dict) else {}
    reason_code = _coding_code(reason).upper()
    if reason_code and not _ICD10.match(reason_code):
        return None, "invalid_reason_icd10_code"

    length_hours: float | None = None
    length = payload.get("length")
    if isinstance(length, dict) and length.get("value") is not None:
        try:
            length_hours = float(length["value"])
        except (TypeError, ValueError):
            return None, "invalid_encounter_length"
        if length_hours < 0:
            return None, "invalid_encounter_length"

    hospitalization = payload.get("hospitalization") or {}
    admit_source = _coding_code(
        hospitalization.get("admitSource")).lower()
    if admit_source and admit_source not in VALID_ADMIT_SOURCES:
        return None, f"invalid_admit_source:{admit_source}"
    disposition = _coding_code(
        hospitalization.get("dischargeDisposition")).lower()
    if disposition and disposition not in VALID_DISCHARGE_DISPOSITIONS:
        return None, f"invalid_discharge_disposition:{disposition}"
    if encounter_class == "IMP" and status == "finished" and not disposition:
        return None, "missing_discharge_disposition"

    locations = payload.get("location") or []
    location_id = ""
    if locations and isinstance(locations[0], dict):
        loc_ref = str(
            (locations[0].get("location") or {}).get("reference") or "")
        if loc_ref.startswith("Location/"):
            location_id = loc_ref.split("/", 1)[1]

    return EncounterRow(
        encounter_id=encounter_id,
        patient_id=patient_id,
        status=status,
        encounter_class=encounter_class,
        service_type=_coding_code(payload.get("serviceType")).lower(),
        visit_type=_first_coding_code(payload.get("type")).lower(),
        priority=priority,
        start_date=start.isoformat(),
        end_date=end.isoformat(),
        length_of_stay_days=(end - start).days,
        length_hours=length_hours,
        reason_icd10_code=reason_code,
        reason_text=str(reason.get("text") or "").strip(),
        admit_source=admit_source,
        discharge_disposition=disposition,
        location_id=location_id,
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_encounters(
    records: list[BronzeRecord | dict],
) -> EncounterResult:
    """Full silver pass for Encounters over bronze records.

    After dedupe/validation, versions collapse to the latest per
    encounter id; superseded versions are counted in
    ``stats["superseded_observations"]`` so the collapse is visible,
    not silent.
    """
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[EncounterRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _encounter_observation(record)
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

    latest: dict[str, EncounterRow] = {}
    for row in sorted(observations,
                      key=lambda r: (r.ingested_at, r.encounter_id)):
        latest[row.encounter_id] = row
    fact = sorted(latest.values(),
                  key=lambda r: (r.start_date, r.encounter_id))

    finished = [r for r in fact if r.is_finished]
    inpatient = [r for r in finished if r.is_inpatient]
    return EncounterResult(
        fact_encounter=fact,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "superseded_observations": len(observations) - len(fact),
            "fact_encounter_rows": len(fact),
            "finished_encounters": len(finished),
            "inpatient_encounters": len(inpatient),
            "emergency_encounters": sum(
                1 for r in finished if r.is_emergency),
            "ambulatory_encounters": sum(
                1 for r in finished if r.encounter_class == "AMB"),
            "cancelled_encounters": sum(
                1 for r in fact if r.status == "cancelled"),
            "patients_with_encounters": len(
                {r.patient_id for r in finished}),
            "avg_inpatient_length_of_stay_days": round(
                sum(r.length_of_stay_days for r in inpatient)
                / len(inpatient), 2) if inpatient else 0.0,
        },
    )


def encounter_volume_by_month(rows: list[EncounterRow]) -> list[dict]:
    """Finished-encounter throughput per start month and class.

    Cancelled / in-progress versions never inflate throughput; months
    sort chronologically and every class column is present (zero when
    absent) so downstream charts need no reshaping.
    """
    by_month: dict[str, dict] = {}
    for row in rows:
        if not row.is_finished:
            continue
        month = row.start_date[:7]
        bucket = by_month.setdefault(month, {
            "service_month": month, "IMP": 0, "AMB": 0, "EMER": 0,
            "total": 0, "distinct_patients": set(),
        })
        bucket[row.encounter_class] += 1
        bucket["total"] += 1
        bucket["distinct_patients"].add(row.patient_id)
    return [{
        **{k: v for k, v in by_month[month].items()
           if k != "distinct_patients"},
        "distinct_patients": len(by_month[month]["distinct_patients"]),
    } for month in sorted(by_month)]


def discharge_disposition_mix(rows: list[EncounterRow]) -> list[dict]:
    """Finished-inpatient discharge destinations, most common first.

    The denominator is finished inpatient stays only -- the population
    post-acute and readmission reporting actually describes.
    """
    inpatient = [r for r in rows if r.is_finished and r.is_inpatient]
    counts: dict[str, int] = {}
    for row in inpatient:
        counts[row.discharge_disposition] = (
            counts.get(row.discharge_disposition, 0) + 1)
    total = len(inpatient)
    return [{
        "discharge_disposition": disposition,
        "encounters": count,
        "share_pct": round(100.0 * count / total, 2) if total else 0.0,
    } for disposition, count in sorted(
        counts.items(), key=lambda kv: (-kv[1], kv[0]))]
