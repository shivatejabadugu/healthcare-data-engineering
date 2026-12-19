"""Gold marts: patient 360, PMPM claims cost, 30-day readmissions.

Gold is where the medallion pays off: conformed silver rows become the
three marts analytics actually asks for.

1. **Patient 360** -- one row per current patient (from the silver SCD2
   dimension) with encounter volume, recency, condition mix and claim
   cost rolled up, so a care-management list needs no further joins.
2. **PMPM** -- claim cost per member per month, the standard unit-cost
   trend line. The denominator is enrolled members, not claimants:
   dividing by claimants only would hide utilisation changes.
3. **Readmissions** -- an inpatient admission 1-30 days after a previous
   inpatient discharge, the CMS-style window. Same-day returns are
   transfers, not readmissions, and ambulatory/emergency visits never
   open or close a window.

Encounter and Claim facts are conformed here from bronze with the same
contract silver uses for patients: dedupe replays first, quarantine
invalid records with a machine-readable reason, never silently drop.
Money is ``Decimal`` end to end; floats never touch a claim total.
Synthetic data only.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import PatientVersion, QuarantineRecord, dedupe_bronze

CENT = Decimal("0.01")
VALID_ENCOUNTER_CLASSES = {"IMP", "AMB", "EMER"}


@dataclass(frozen=True)
class EncounterFact:
    encounter_id: str
    patient_id: str
    encounter_class: str  # IMP / AMB / EMER
    start_date: str  # ISO date
    end_date: str  # ISO date, discharge for inpatient stays
    reason: str


@dataclass(frozen=True)
class ClaimFact:
    claim_id: str
    patient_id: str
    encounter_id: str | None
    service_month: str  # YYYY-MM of billablePeriod.start
    total: Decimal


@dataclass
class FactResult:
    encounters: list[EncounterFact] = field(default_factory=list)
    claims: list[ClaimFact] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every input record is accounted for exactly once."""
        s = self.stats
        return s["input_records"] == (
            s["duplicates_removed"] + s["quarantined"]
            + len(self.encounters) + len(self.claims)
        )


def _reference_id(reference: object, resource_type: str) -> str:
    """``Patient/pat-abc`` -> ``pat-abc``; anything else -> ``""``."""
    if not isinstance(reference, dict):
        return ""
    value = str(reference.get("reference") or "")
    prefix = f"{resource_type}/"
    return value[len(prefix):] if value.startswith(prefix) else ""


def _iso_date(value: object) -> str | None:
    try:
        return date.fromisoformat(str(value)[:10]).isoformat()
    except (TypeError, ValueError):
        return None


def _encounter_fact(payload: dict) -> tuple[EncounterFact | None, str | None]:
    patient_id = _reference_id(payload.get("subject"), "Patient")
    if not patient_id:
        return None, "missing_patient_reference"
    encounter_class = str((payload.get("class") or {}).get("code") or "").upper()
    if encounter_class not in VALID_ENCOUNTER_CLASSES:
        return None, f"invalid_encounter_class:{encounter_class or 'missing'}"
    period = payload.get("period") or {}
    start = _iso_date(period.get("start"))
    end = _iso_date(period.get("end")) or start
    if start is None or end is None:
        return None, "invalid_encounter_period"
    if end < start:
        return None, "encounter_end_before_start"
    reasons = payload.get("reasonCode") or [{}]
    reason = str(reasons[0].get("text") or "") if isinstance(reasons[0], dict) else ""
    return EncounterFact(
        encounter_id=str(payload.get("id") or ""),
        patient_id=patient_id,
        encounter_class=encounter_class,
        start_date=start,
        end_date=end,
        reason=reason,
    ), None


def _claim_fact(payload: dict) -> tuple[ClaimFact | None, str | None]:
    patient_id = _reference_id(payload.get("patient"), "Patient")
    if not patient_id:
        return None, "missing_patient_reference"
    period = payload.get("billablePeriod") or {}
    start = _iso_date(period.get("start"))
    if start is None:
        return None, "invalid_billable_period"
    total = (payload.get("total") or {}).get("value")
    try:
        amount = Decimal(str(total)).quantize(CENT, rounding=ROUND_HALF_UP)
    except Exception:
        return None, "invalid_claim_total"
    if amount < 0:
        return None, "negative_claim_total"
    encounter_id = None
    items = payload.get("item") or []
    if items and isinstance(items[0], dict):
        refs = items[0].get("encounter") or []
        if refs:
            encounter_id = _reference_id(refs[0], "Encounter") or None
    return ClaimFact(
        claim_id=str(payload.get("id") or ""),
        patient_id=patient_id,
        encounter_id=encounter_id,
        service_month=start[:7],
        total=amount,
    ), None


def conform_facts(records: list[BronzeRecord | dict]) -> FactResult:
    """Silver-grade conformance for Encounter and Claim bronze records.

    Patient/HL7 records are not this build's input and are ignored here
    (``conform_patients`` owns them); every Encounter/Claim record is
    deduped, conformed, or quarantined with a reason.
    """
    fact_records = [
        r for r in records
        if (r.record_type if isinstance(r, BronzeRecord) else r["record_type"])
        in ("Encounter", "Claim")
    ]
    deduped, duplicates_removed = dedupe_bronze(fact_records)

    result = FactResult()
    for record in deduped:
        payload = record["payload"]
        if not isinstance(payload, dict):
            fact, reason = None, "non_fhir_payload"
        elif record["record_type"] == "Encounter":
            fact, reason = _encounter_fact(payload)
        else:
            fact, reason = _claim_fact(payload)
        if fact is None:
            result.quarantine.append(QuarantineRecord(
                record_type=record["record_type"],
                natural_key=record["natural_key"],
                payload_hash=record["payload_hash"],
                batch_id=record["batch_id"],
                source_system=record["source_system"],
                ingested_at=record["ingested_at"],
                reason=reason or "unknown",
            ))
        elif isinstance(fact, EncounterFact):
            result.encounters.append(fact)
        else:
            result.claims.append(fact)

    result.stats = {
        "input_records": len(fact_records),
        "duplicates_removed": duplicates_removed,
        "quarantined": len(result.quarantine),
        "encounter_facts": len(result.encounters),
        "claim_facts": len(result.claims),
    }
    return result


# ------------------------------------------------------------------ marts ----

def patient_360(
    dim_patient: list[PatientVersion],
    encounters: list[EncounterFact],
    claims: list[ClaimFact],
) -> list[dict]:
    """One row per current patient with utilisation and cost rolled up.

    Facts for patients absent from the dimension do not invent a patient
    row; they surface in reconciliation, not in the mart.
    """
    encounters_by_patient: dict[str, list[EncounterFact]] = {}
    for encounter in encounters:
        encounters_by_patient.setdefault(encounter.patient_id, []).append(encounter)
    claims_by_patient: dict[str, list[ClaimFact]] = {}
    for claim in claims:
        claims_by_patient.setdefault(claim.patient_id, []).append(claim)

    rows = []
    for patient in sorted(
        (p for p in dim_patient if p.is_current), key=lambda p: p.patient_id
    ):
        patient_encounters = encounters_by_patient.get(patient.patient_id, [])
        patient_claims = claims_by_patient.get(patient.patient_id, [])
        total_cost = sum((c.total for c in patient_claims), Decimal("0.00"))
        rows.append({
            "patient_key": patient.patient_key,
            "patient_id": patient.patient_id,
            "given_name": patient.given_name,
            "family_name": patient.family_name,
            "birth_date": patient.birth_date,
            "gender": patient.gender,
            "encounter_count": len(patient_encounters),
            "inpatient_count": sum(
                1 for e in patient_encounters if e.encounter_class == "IMP"
            ),
            "distinct_conditions": len(
                {e.reason for e in patient_encounters if e.reason}
            ),
            "last_encounter_date": max(
                (e.start_date for e in patient_encounters), default=None
            ),
            "claim_count": len(patient_claims),
            "total_claim_cost": total_cost,
            "avg_claim_cost": (
                (total_cost / len(patient_claims)).quantize(CENT)
                if patient_claims else Decimal("0.00")
            ),
        })
    return rows


def pmpm(claims: list[ClaimFact], member_count: int) -> list[dict]:
    """Claim cost per member per month, by service month.

    ``member_count`` is enrolled members for the period (the current
    patient count in this synthetic platform). Months with no claims are
    omitted rather than emitted as misleading zeroes.
    """
    if member_count <= 0:
        raise ValueError("member_count must be positive to compute PMPM")
    by_month: dict[str, list[ClaimFact]] = {}
    for claim in claims:
        by_month.setdefault(claim.service_month, []).append(claim)
    return [
        {
            "service_month": month,
            "claim_count": len(month_claims),
            "total_cost": sum((c.total for c in month_claims), Decimal("0.00")),
            "member_months": member_count,
            "pmpm": (
                sum((c.total for c in month_claims), Decimal("0.00")) / member_count
            ).quantize(CENT, rounding=ROUND_HALF_UP),
        }
        for month, month_claims in sorted(by_month.items())
    ]


def readmissions(
    encounters: list[EncounterFact], window_days: int = 30
) -> list[dict]:
    """Inpatient admissions 1..``window_days`` after a prior discharge.

    Each admission is measured against the most recent prior inpatient
    discharge for the same patient. Same-day returns (0 days) are
    transfers and are not flagged.
    """
    inpatient_by_patient: dict[str, list[EncounterFact]] = {}
    for encounter in encounters:
        if encounter.encounter_class == "IMP":
            inpatient_by_patient.setdefault(encounter.patient_id, []).append(encounter)

    flagged = []
    for patient_id in sorted(inpatient_by_patient):
        stays = sorted(
            inpatient_by_patient[patient_id],
            key=lambda e: (e.start_date, e.encounter_id),
        )
        prior: EncounterFact | None = None
        for stay in stays:
            if prior is not None:
                gap = (
                    date.fromisoformat(stay.start_date)
                    - date.fromisoformat(prior.end_date)
                ).days
                if 1 <= gap <= window_days:
                    flagged.append({
                        "patient_id": patient_id,
                        "index_encounter_id": prior.encounter_id,
                        "readmission_encounter_id": stay.encounter_id,
                        "index_discharge_date": prior.end_date,
                        "readmission_date": stay.start_date,
                        "days_since_discharge": gap,
                    })
            if prior is None or stay.end_date > prior.end_date:
                prior = stay
    return flagged
