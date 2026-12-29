"""Silver conformance for FHIR Coverage resources.

Coverage is the eligibility record behind every claim: who pays, in
what order (primary / secondary), and for what period. It is also
the honest PMPM denominator -- member-months come from active
primary coverage overlapping a service month, not from counting
patients in the dimension. This module is the full silver pass over
the Coverage feed, with the same contract as the other silver
modules: exact bronze replays dedupe, invalid records quarantine
with a machine-readable reason instead of dropping, and row counts
reconcile bronze -> silver.

Three conformance decisions worth stating:

1. **Latest version wins per coverage.** A coverage is re-sent as it
   moves draft -> active -> cancelled (or its period is corrected).
   Silver keeps the most recently ingested version per coverage id,
   so enrollment never double-counts a status progression.
   Superseded versions are counted in stats.
2. **A coverage must name its beneficiary and payor.** Eligibility
   that cannot join a patient, or cannot say who pays, is unusable
   for member-months and coordination of benefits, so it
   quarantines rather than landing unjoinable.
3. **Future period starts are legitimate.** Open enrollment lands
   next plan year's coverage before it takes effect, so unlike
   encounters a period starting after ingestion conforms; only a
   period that ends before it starts quarantines. Cancelled /
   entered-in-error coverages conform as feed history and are
   excluded from every aggregate, which counts active coverage
   only (primary only for member-months: a secondary payer does not
   create a second member-month).

Synthetic data only; payors are placeholder organizations.
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass, field
from datetime import date

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

# FHIR R4 Coverage.status valueset.
VALID_STATUSES = {"active", "cancelled", "draft", "entered-in-error"}

# Coverage type buckets this platform contracts for (placeholder
# code system in the synthetic feed).
VALID_TYPES = {"COMM", "MCARE", "MCAID"}


@dataclass(frozen=True)
class CoverageRow:
    """One conformed coverage: latest version per coverage id."""

    coverage_id: str
    patient_id: str
    status: str
    type_code: str  # COMM / MCARE / MCAID
    type_display: str
    payor_id: str  # Organization id
    payor_display: str
    subscriber_id: str
    order: int  # 1 = primary, 2+ = secondary
    period_start: str  # ISO date
    period_end: str  # ISO date; "" when open-ended
    source_system: str
    ingested_at: str

    @property
    def is_active(self) -> bool:
        return self.status == "active"

    @property
    def is_primary(self) -> bool:
        return self.order == 1

    def overlaps(self, start: date, end: date) -> bool:
        """True when the coverage period intersects [start, end]."""
        period_start = date.fromisoformat(self.period_start)
        period_end = (date.fromisoformat(self.period_end)
                      if self.period_end else date.max)
        return period_start <= end and period_end >= start


@dataclass
class CoverageResult:
    fact_coverage: list[CoverageRow] = field(default_factory=list)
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


def _reference_id(reference: object, prefix: str) -> str:
    reference = str(reference or "")
    if reference.startswith(prefix) and reference.split("/", 1)[1]:
        return reference.split("/", 1)[1]
    return ""


def _coverage_observation(
    record: dict,
) -> tuple[CoverageRow | None, str | None]:
    if record["record_type"] != "Coverage" or not isinstance(
            record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]

    coverage_id = str(payload.get("id") or "").strip()
    if not coverage_id:
        return None, "missing_coverage_id"

    patient_id = _reference_id(
        (payload.get("beneficiary") or {}).get("reference"), "Patient/")
    if not patient_id:
        return None, "missing_beneficiary_reference"

    status = str(payload.get("status") or "").strip().lower()
    if status not in VALID_STATUSES:
        return None, f"invalid_coverage_status:{status or 'missing'}"

    type_coding = _coding(payload.get("type"))
    type_code = str(type_coding.get("code") or "").strip().upper()
    if type_code not in VALID_TYPES:
        return None, f"invalid_coverage_type:{type_code or 'missing'}"

    payors = payload.get("payor") or [{}]
    payor = payors[0] if payors and isinstance(payors[0], dict) else {}
    payor_id = _reference_id(payor.get("reference"), "Organization/")
    if not payor_id:
        return None, "missing_payor_reference"

    subscriber_id = str(payload.get("subscriberId") or "").strip()
    if not subscriber_id:
        return None, "missing_subscriber_id"

    order = payload.get("order")
    if isinstance(order, bool) or not isinstance(order, int) or order < 1:
        return None, "invalid_coverage_order"

    period = payload.get("period") or {}
    period_start = _iso_date(period.get("start"))
    if period_start is None:
        if period.get("start"):
            return None, "invalid_period_start"
        return None, "missing_period_start"
    period_end = _iso_date(period.get("end"))
    if period.get("end") and period_end is None:
        return None, "invalid_period_end"
    if period_end is not None and period_end < period_start:
        return None, "period_end_before_start"

    return CoverageRow(
        coverage_id=coverage_id,
        patient_id=patient_id,
        status=status,
        type_code=type_code,
        type_display=str(type_coding.get("display")
                         or (payload.get("type") or {}).get("text")
                         or "").strip(),
        payor_id=payor_id,
        payor_display=str(payor.get("display") or "").strip(),
        subscriber_id=subscriber_id,
        order=order,
        period_start=period_start.isoformat(),
        period_end=period_end.isoformat() if period_end else "",
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_coverages(
    records: list[BronzeRecord | dict],
) -> CoverageResult:
    """Full silver pass for Coverages over bronze records.

    After dedupe/validation, versions collapse to the latest per
    coverage id; superseded versions are counted in
    ``stats["superseded_observations"]`` so the collapse is visible,
    not silent.
    """
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[CoverageRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _coverage_observation(record)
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

    latest: dict[str, CoverageRow] = {}
    for row in sorted(observations,
                      key=lambda r: (r.ingested_at, r.coverage_id)):
        latest[row.coverage_id] = row
    fact = sorted(latest.values(),
                  key=lambda r: (r.patient_id, r.order, r.coverage_id))

    active = [r for r in fact if r.is_active]
    primary = [r for r in active if r.is_primary]
    return CoverageResult(
        fact_coverage=fact,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "superseded_observations": len(observations) - len(fact),
            "fact_coverage_rows": len(fact),
            "active_coverages": len(active),
            "cancelled_coverages": sum(
                1 for r in fact
                if r.status in ("cancelled", "entered-in-error")),
            "primary_active_coverages": len(primary),
            "secondary_active_coverages": len(active) - len(primary),
            "patients_with_active_coverage": len(
                {r.patient_id for r in active}),
            "patients_with_primary_coverage": len(
                {r.patient_id for r in primary}),
            "active_payors": len({r.payor_id for r in active}),
            "commercial_primary": sum(
                1 for r in primary if r.type_code == "COMM"),
            "medicare_primary": sum(
                1 for r in primary if r.type_code == "MCARE"),
            "medicaid_primary": sum(
                1 for r in primary if r.type_code == "MCAID"),
        },
    )


def member_months_by_month(
    rows: list[CoverageRow], year: int = 2025,
) -> list[dict]:
    """Eligibility member-months per service month of ``year``.

    One member-month is one patient with active *primary* coverage
    overlapping the month -- the PMPM denominator, so secondary
    coverage never creates a second member-month and a patient
    switching primary payors mid-month still counts once overall
    (they may appear in two type columns; the total deduplicates).
    All twelve months are present, zero-filled, so a denominator
    series needs no reshaping and a coverage gap is visible.
    """
    primary = [r for r in rows if r.is_active and r.is_primary]
    result = []
    for month in range(1, 13):
        start = date(year, month, 1)
        end = date(year, month, calendar.monthrange(year, month)[1])
        overlapping = [r for r in primary if r.overlaps(start, end)]
        entry = {
            "service_month": f"{year:04d}-{month:02d}",
            "member_months": len({r.patient_id for r in overlapping}),
        }
        for type_code in sorted(VALID_TYPES):
            entry[type_code] = len({r.patient_id for r in overlapping
                                    if r.type_code == type_code})
        result.append(entry)
    return result


def coverage_mix(rows: list[CoverageRow]) -> list[dict]:
    """Active primary coverage mix by type and payor.

    ``share_pct`` is the payor's share of active primary coverages
    (not patients), so shares sum to 100 across the mix even when a
    patient briefly holds two primaries during a switch.
    """
    primary = [r for r in rows if r.is_active and r.is_primary]
    by_payor: dict[tuple[str, str], list[CoverageRow]] = {}
    for row in primary:
        by_payor.setdefault((row.type_code, row.payor_id), []).append(row)
    result = []
    for (type_code, payor_id), coverages in sorted(by_payor.items()):
        result.append({
            "type_code": type_code,
            "payor_id": payor_id,
            "payor_display": coverages[0].payor_display,
            "active_primary_coverages": len(coverages),
            "distinct_patients": len({r.patient_id for r in coverages}),
            "share_pct": round(
                100.0 * len(coverages) / len(primary), 2)
            if primary else 0.0,
        })
    return result
