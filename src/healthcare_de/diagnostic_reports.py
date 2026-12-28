"""Silver conformance for FHIR DiagnosticReport resources.

DiagnosticReports are the issued lab / radiology / ECG reports for an
encounter: a LOINC-coded panel, an effective (specimen/study) date, an
issued date when the report was released, and -- once final -- a
conclusion. This module is the full silver pass over the
DiagnosticReport feed, with the same contract as the other silver
modules: exact bronze replays dedupe, invalid records quarantine with
a machine-readable reason instead of dropping, and row counts
reconcile bronze -> silver.

Three conformance decisions worth stating:

1. **Latest version wins per report.** A report is re-sent as it moves
   registered -> partial/preliminary -> final (and amended/corrected
   after that). Silver keeps the most recently ingested version per
   report id, so volume never double-counts a status progression.
   Superseded versions are counted in stats.
2. **A report must belong to an encounter.** Report volume and
   turnaround are reported per encounter/month; an orphan report (no
   Encounter reference) cannot join throughput or cost, so it
   quarantines as ``missing_encounter_reference`` rather than landing
   unjoinable -- the same rule as Procedure.
3. **Final means issued, with a conclusion.** The final-family
   statuses (final / amended / corrected / appended) must carry an
   ``issued`` date not before the effective date and a conclusion
   code (normal / abnormal / critical); a "final" report missing
   either is not actually final and quarantines. Cancelled /
   entered-in-error reports legitimately have neither, conform as
   feed history, and are excluded from every aggregate, which counts
   final-family reports only.

Turnaround (issued - effective, whole days) is derived in silver so
lab/radiology SLA reporting does not recompute it per query.
Synthetic data only.
"""

from __future__ import annotations

import re
import statistics
from dataclasses import dataclass, field
from datetime import date

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

# LOINC shape: digits, hyphen, check digit (e.g. 24331-1, 58410-2).
_LOINC = re.compile(r"^[0-9]{1,5}-[0-9]$")

# FHIR R4 DiagnosticReport.status valueset.
VALID_STATUSES = {"registered", "partial", "preliminary", "final",
                  "amended", "corrected", "appended", "cancelled",
                  "entered-in-error", "unknown"}

# Statuses that count as a released, reportable result.
FINAL_STATUSES = {"final", "amended", "corrected", "appended"}

# Diagnostic service sections this platform contracts for
# (HL7 v2-0074 codes in the synthetic feed).
VALID_CATEGORIES = {"LAB", "RAD", "ECG"}

# Conclusion buckets this platform contracts for (placeholder code
# system in the synthetic feed).
VALID_CONCLUSIONS = {"normal", "abnormal", "critical"}


@dataclass(frozen=True)
class DiagnosticReportRow:
    """One conformed report: latest version per report id."""

    report_id: str
    patient_id: str
    encounter_id: str
    status: str
    category: str  # LAB / RAD / ECG
    loinc_code: str
    display: str
    effective_date: str  # ISO date
    issued_date: str  # ISO date; "" when not yet issued
    turnaround_days: int | None  # issued - effective; None unissued
    conclusion_code: str  # normal / abnormal / critical; "" pre-final
    performer_id: str  # Organization id; "" when absent
    source_system: str
    ingested_at: str

    @property
    def is_final(self) -> bool:
        return self.status in FINAL_STATUSES

    @property
    def is_abnormal(self) -> bool:
        return self.conclusion_code in ("abnormal", "critical")


@dataclass
class DiagnosticReportResult:
    fact_diagnostic_report: list[DiagnosticReportRow] = field(
        default_factory=list)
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


def _first_coding(concepts: object) -> dict:
    """First coding of the first CodeableConcept in a list, or {}."""
    if isinstance(concepts, list) and concepts:
        return _coding(concepts[0])
    return {}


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


def _report_observation(
    record: dict,
) -> tuple[DiagnosticReportRow | None, str | None]:
    if record["record_type"] != "DiagnosticReport" or not isinstance(
            record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]
    ingested = date.fromisoformat(record["ingested_at"][:10])

    report_id = str(payload.get("id") or "").strip()
    if not report_id:
        return None, "missing_report_id"

    patient_id = _reference_id(payload, "subject", "Patient/")
    if not patient_id:
        return None, "missing_patient_reference"

    encounter_id = _reference_id(payload, "encounter", "Encounter/")
    if not encounter_id:
        return None, "missing_encounter_reference"

    status = str(payload.get("status") or "").strip().lower()
    if status not in VALID_STATUSES:
        return None, f"invalid_report_status:{status or 'missing'}"

    category = str(_first_coding(payload.get("category")).get("code")
                   or "").strip().upper()
    if category not in VALID_CATEGORIES:
        return None, f"invalid_report_category:{category or 'missing'}"

    code_coding = _coding(payload.get("code"))
    loinc_code = str(code_coding.get("code") or "").strip()
    if not _LOINC.match(loinc_code):
        return None, "invalid_loinc_code"

    effective = _iso_date(payload.get("effectiveDateTime"))
    if effective is None:
        if payload.get("effectiveDateTime"):
            return None, "invalid_effective_date"
        return None, "missing_effective_date"
    if effective > ingested:
        return None, "effective_after_ingestion"

    issued = _iso_date(payload.get("issued"))
    if payload.get("issued") and issued is None:
        return None, "invalid_issued_date"
    if issued is None and status in FINAL_STATUSES:
        return None, "missing_issued_date"
    if issued is not None:
        if issued < effective:
            return None, "issued_before_effective"
        if issued > ingested:
            return None, "issued_after_ingestion"

    conclusion_code = str(
        _first_coding(payload.get("conclusionCode")).get("code")
        or "").strip().lower()
    if conclusion_code and conclusion_code not in VALID_CONCLUSIONS:
        return None, f"invalid_conclusion_code:{conclusion_code}"
    if not conclusion_code and status in FINAL_STATUSES:
        return None, "missing_conclusion_code"

    performers = payload.get("performer") or [{}]
    performer = performers[0] if performers and isinstance(
        performers[0], dict) else {}
    performer_ref = str(performer.get("reference") or "")
    performer_id = (performer_ref.split("/", 1)[1]
                    if performer_ref.startswith("Organization/")
                    and performer_ref.split("/", 1)[1] else "")

    return DiagnosticReportRow(
        report_id=report_id,
        patient_id=patient_id,
        encounter_id=encounter_id,
        status=status,
        category=category,
        loinc_code=loinc_code,
        display=str(code_coding.get("display")
                    or (payload.get("code") or {}).get("text")
                    or "").strip(),
        effective_date=effective.isoformat(),
        issued_date=issued.isoformat() if issued else "",
        turnaround_days=(issued - effective).days if issued else None,
        conclusion_code=conclusion_code,
        performer_id=performer_id,
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_diagnostic_reports(
    records: list[BronzeRecord | dict],
) -> DiagnosticReportResult:
    """Full silver pass for DiagnosticReports over bronze records.

    After dedupe/validation, versions collapse to the latest per
    report id; superseded versions are counted in
    ``stats["superseded_observations"]`` so the collapse is visible,
    not silent.
    """
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[DiagnosticReportRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _report_observation(record)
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

    latest: dict[str, DiagnosticReportRow] = {}
    for row in sorted(observations,
                      key=lambda r: (r.ingested_at, r.report_id)):
        latest[row.report_id] = row
    fact = sorted(latest.values(),
                  key=lambda r: (r.effective_date, r.report_id))

    final = [r for r in fact if r.is_final]
    return DiagnosticReportResult(
        fact_diagnostic_report=fact,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "superseded_observations": len(observations) - len(fact),
            "fact_diagnostic_report_rows": len(fact),
            "final_reports": len(final),
            "preliminary_reports": sum(
                1 for r in fact
                if r.status in ("registered", "partial", "preliminary")),
            "cancelled_reports": sum(
                1 for r in fact
                if r.status in ("cancelled", "entered-in-error")),
            "lab_reports": sum(1 for r in final if r.category == "LAB"),
            "radiology_reports": sum(
                1 for r in final if r.category == "RAD"),
            "ecg_reports": sum(1 for r in final if r.category == "ECG"),
            "abnormal_reports": sum(1 for r in final if r.is_abnormal),
            "critical_reports": sum(
                1 for r in final if r.conclusion_code == "critical"),
            "patients_with_reports": len({r.patient_id for r in final}),
            "encounters_with_reports": len(
                {r.encounter_id for r in final}),
        },
    )


def report_volume_by_month(
    rows: list[DiagnosticReportRow],
) -> list[dict]:
    """Final-report volume per effective month and category.

    Preliminary/cancelled versions never inflate volume; months sort
    chronologically and every category column is present (zero when
    absent) so downstream charts need no reshaping. Abnormal counts
    ride along so an abnormal-rate trend needs no second pass.
    """
    by_month: dict[str, dict] = {}
    for row in rows:
        if not row.is_final:
            continue
        month = row.effective_date[:7]
        bucket = by_month.setdefault(month, {
            "service_month": month, "LAB": 0, "RAD": 0, "ECG": 0,
            "total": 0, "abnormal": 0, "distinct_patients": set(),
            "distinct_encounters": set(),
        })
        bucket[row.category] += 1
        bucket["total"] += 1
        bucket["abnormal"] += 1 if row.is_abnormal else 0
        bucket["distinct_patients"].add(row.patient_id)
        bucket["distinct_encounters"].add(row.encounter_id)
    return [{
        **{k: v for k, v in by_month[month].items()
           if not k.startswith("distinct_")},
        "distinct_patients": len(by_month[month]["distinct_patients"]),
        "distinct_encounters": len(by_month[month]["distinct_encounters"]),
    } for month in sorted(by_month)]


def turnaround_by_category(
    rows: list[DiagnosticReportRow],
) -> list[dict]:
    """Final-report turnaround + abnormal share per category.

    The denominator for ``abnormal_share_pct`` is final reports in
    the category -- the population result reporting actually
    describes. Median turnaround (not mean) so one amended report
    issued weeks later does not move the SLA number.
    """
    by_category: dict[str, list[DiagnosticReportRow]] = {}
    for row in rows:
        if row.is_final:
            by_category.setdefault(row.category, []).append(row)
    result = []
    for category in sorted(by_category):
        reports = by_category[category]
        turnarounds = [r.turnaround_days for r in reports
                       if r.turnaround_days is not None]
        abnormal = sum(1 for r in reports if r.is_abnormal)
        result.append({
            "category": category,
            "final_reports": len(reports),
            "median_turnaround_days": (
                statistics.median(turnarounds) if turnarounds else None),
            "max_turnaround_days": (
                max(turnarounds) if turnarounds else None),
            "abnormal_reports": abnormal,
            "abnormal_share_pct": round(
                100.0 * abnormal / len(reports), 2) if reports else 0.0,
        })
    return result
