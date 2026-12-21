"""Silver conformance for FHIR MedicationRequest resources.

A medication list, like the problem list, has one current row per
(patient, RxNorm code): an order is re-sent as its status moves
(active -> completed/stopped), and silver keeps the most recently
ingested version so a stopped medication does not linger as active.
Exact bronze replays dedupe, invalid records quarantine with a
machine-readable reason, and counts reconcile bronze -> silver.

Polypharmacy (commonly >= 5 concurrent active medications) is reported
from the conformed rows, counting distinct active RxNorm codes per
patient -- the measure care-management programs actually stratify on.

Synthetic data only.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

# RxNorm concept ids are numeric.
_RXNORM = re.compile(r"^[0-9]+$")

VALID_STATUSES = {"active", "on-hold", "completed", "stopped", "cancelled"}

POLYPHARMACY_THRESHOLD = 5


@dataclass(frozen=True)
class MedicationRow:
    """One conformed medication order: one drug for one patient."""

    request_id: str
    patient_id: str
    rxnorm_code: str
    display: str
    status: str
    dosage_text: str
    authored_date: str  # ISO date
    source_system: str
    ingested_at: str


@dataclass
class MedicationResult:
    fact_medication: list[MedicationRow] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every input record is accounted for exactly once."""
        s = self.stats
        return s["input_records"] == (
            s["duplicates_removed"] + s["quarantined"]
            + s["conformed_observations"]
        )


def _medication_observation(record: dict) -> tuple[MedicationRow | None, str | None]:
    if record["record_type"] != "MedicationRequest" or not isinstance(record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]

    reference = str((payload.get("subject") or {}).get("reference") or "")
    if not reference.startswith("Patient/") or not reference.split("/", 1)[1]:
        return None, "missing_patient_reference"
    patient_id = reference.split("/", 1)[1]

    concept = payload.get("medicationCodeableConcept") or {}
    codings = concept.get("coding") or [{}]
    coding = codings[0] if isinstance(codings[0], dict) else {}
    rxnorm_code = str(coding.get("code") or "").strip()
    if not _RXNORM.match(rxnorm_code):
        return None, "invalid_rxnorm_code"

    status = str(payload.get("status") or "").strip().lower()
    if status not in VALID_STATUSES:
        return None, "invalid_status"

    authored_raw = str(payload.get("authoredOn") or "")[:10]
    try:
        authored = date.fromisoformat(authored_raw)
    except ValueError:
        return None, "invalid_authored_date"
    if authored > date.fromisoformat(record["ingested_at"][:10]):
        return None, "authored_after_ingestion"

    dosage = payload.get("dosageInstruction") or [{}]
    dosage_text = str((dosage[0] if isinstance(dosage[0], dict) else {})
                      .get("text") or "").strip()
    display = str(coding.get("display") or concept.get("text") or "").strip()
    return MedicationRow(
        request_id=str(payload.get("id") or record["natural_key"]),
        patient_id=patient_id,
        rxnorm_code=rxnorm_code,
        display=display,
        status=status,
        dosage_text=dosage_text,
        authored_date=authored.isoformat(),
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_medication_requests(
    records: list[BronzeRecord | dict],
) -> MedicationResult:
    """Full silver pass for MedicationRequests over bronze records.

    After dedupe/validation, observations collapse to the latest version
    per (patient, RxNorm code); superseded versions are counted in
    ``stats["superseded_observations"]`` so the collapse is visible.
    """
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[MedicationRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _medication_observation(record)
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

    latest: dict[tuple[str, str], MedicationRow] = {}
    for row in sorted(observations, key=lambda r: (r.ingested_at, r.request_id)):
        latest[(row.patient_id, row.rxnorm_code)] = row
    fact = sorted(latest.values(), key=lambda r: (r.patient_id, r.rxnorm_code))

    active_by_patient: dict[str, int] = {}
    for row in fact:
        if row.status == "active":
            active_by_patient[row.patient_id] = (
                active_by_patient.get(row.patient_id, 0) + 1)

    return MedicationResult(
        fact_medication=fact,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "superseded_observations": len(observations) - len(fact),
            "fact_medication_rows": len(fact),
            "active_medication_rows": sum(active_by_patient.values()),
            "patients_with_active_medications": len(active_by_patient),
            "polypharmacy_patients": sum(
                1 for count in active_by_patient.values()
                if count >= POLYPHARMACY_THRESHOLD),
        },
    )


def active_medications(rows: list[MedicationRow]) -> dict[str, list[MedicationRow]]:
    """Active medication list per patient, sorted by display name."""
    by_patient: dict[str, list[MedicationRow]] = {}
    for row in rows:
        if row.status == "active":
            by_patient.setdefault(row.patient_id, []).append(row)
    return {patient_id: sorted(meds, key=lambda r: r.display)
            for patient_id, meds in sorted(by_patient.items())}
