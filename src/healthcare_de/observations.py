"""Silver conformance for FHIR Observation resources (vitals and labs).

Observations are measurements, not state: unlike the problem list, every
valid result is kept at its own grain (one row per result), because trend
and latest-value logic belongs downstream. The conformance contract is
the same as the rest of silver -- exact bronze replays dedupe, invalid
records quarantine with a machine-readable reason, counts reconcile.

Two decisions worth stating:

1. **Abnormality is derived, not trusted.** Sources send interpretation
   flags inconsistently (or not at all), so ``interpretation`` comes
   from the value against a stated reference range per LOINC code,
   identical for every source system. Codes outside the catalog still
   conform, with ``interpretation="unknown"`` -- an unmapped lab is data,
   not an error.
2. **Units are validated against the catalog.** A glucose in mmol/L
   silently mixed with mg/dL would corrupt every downstream average, so
   a catalogued code arriving in a different UCUM unit quarantines as
   ``unexpected_unit`` instead of being converted by guesswork.

Synthetic data only.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

# LOINC shape: digits, hyphen, check digit (e.g. 4548-4, 39156-5).
_LOINC = re.compile(r"^[0-9]{1,5}-[0-9]$")

VALID_STATUSES = {"final", "amended", "corrected"}

# loinc -> (expected UCUM unit, reference low, reference high). Reference
# ranges are adult screening ranges for flagging, not clinical guidance.
REFERENCE_RANGES = {
    "4548-4": ("%", 4.0, 5.6),        # HbA1c
    "2345-7": ("mg/dL", 70.0, 140.0),  # glucose
    "8480-6": ("mm[Hg]", 90.0, 120.0),  # systolic BP
    "39156-5": ("kg/m2", 18.5, 24.9),  # BMI
    "2160-0": ("mg/dL", 0.5, 1.2),    # creatinine
}


@dataclass(frozen=True)
class ObservationRow:
    """One conformed vitals/lab result."""

    observation_id: str
    patient_id: str
    loinc_code: str
    display: str
    value: float
    unit: str
    interpretation: str  # low | normal | high | unknown
    effective_date: str  # ISO date
    source_system: str
    ingested_at: str


@dataclass
class ObservationResult:
    fact_observation: list[ObservationRow] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every input record is accounted for exactly once."""
        s = self.stats
        return s["input_records"] == (
            s["duplicates_removed"] + s["quarantined"]
            + s["fact_observation_rows"]
        )


def interpret(loinc_code: str, value: float) -> str:
    """Reference-range flag for a value; ``unknown`` for uncatalogued codes."""
    reference = REFERENCE_RANGES.get(loinc_code)
    if reference is None:
        return "unknown"
    _, low, high = reference
    if value < low:
        return "low"
    if value > high:
        return "high"
    return "normal"


def _observation_row(record: dict) -> tuple[ObservationRow | None, str | None]:
    if record["record_type"] != "Observation" or not isinstance(record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]

    reference = str((payload.get("subject") or {}).get("reference") or "")
    if not reference.startswith("Patient/") or not reference.split("/", 1)[1]:
        return None, "missing_patient_reference"
    patient_id = reference.split("/", 1)[1]

    codings = (payload.get("code") or {}).get("coding") or [{}]
    coding = codings[0] if isinstance(codings[0], dict) else {}
    loinc_code = str(coding.get("code") or "").strip()
    if not _LOINC.match(loinc_code):
        return None, "invalid_loinc_code"

    status = str(payload.get("status") or "").strip().lower()
    if status not in VALID_STATUSES:
        return None, "invalid_status"

    quantity = payload.get("valueQuantity") or {}
    value = quantity.get("value")
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None, "missing_value"
    unit = str(quantity.get("code") or quantity.get("unit") or "").strip()
    if not unit:
        return None, "missing_unit"
    expected = REFERENCE_RANGES.get(loinc_code)
    if expected is not None and unit != expected[0]:
        return None, "unexpected_unit"

    effective_raw = str(payload.get("effectiveDateTime") or "")[:10]
    try:
        effective = date.fromisoformat(effective_raw)
    except ValueError:
        return None, "invalid_effective_date"
    if effective > date.fromisoformat(record["ingested_at"][:10]):
        return None, "effective_after_ingestion"

    display = str(coding.get("display")
                  or (payload.get("code") or {}).get("text") or "").strip()
    return ObservationRow(
        observation_id=str(payload.get("id") or record["natural_key"]),
        patient_id=patient_id,
        loinc_code=loinc_code,
        display=display,
        value=float(value),
        unit=unit,
        interpretation=interpret(loinc_code, float(value)),
        effective_date=effective.isoformat(),
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_observations(records: list[BronzeRecord | dict]) -> ObservationResult:
    """Full silver pass for Observations over bronze records."""
    deduped, duplicates_removed = dedupe_bronze(records)

    fact: list[ObservationRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _observation_row(record)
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
            fact.append(row)
    fact.sort(key=lambda r: (r.patient_id, r.loinc_code,
                             r.effective_date, r.observation_id))

    return ObservationResult(
        fact_observation=fact,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "fact_observation_rows": len(fact),
            "patients_with_observations": len({r.patient_id for r in fact}),
            "abnormal_rows": sum(
                1 for r in fact if r.interpretation in ("low", "high")),
        },
    )


def latest_observations(rows: list[ObservationRow]) -> list[ObservationRow]:
    """Most recent result per (patient, LOINC code), for patient-360 style use.

    Ties on effective date break by ingestion time, then id, so the
    result is deterministic regardless of input order.
    """
    latest: dict[tuple[str, str], ObservationRow] = {}
    for row in sorted(rows, key=lambda r: (r.effective_date, r.ingested_at,
                                           r.observation_id)):
        latest[(row.patient_id, row.loinc_code)] = row
    return sorted(latest.values(), key=lambda r: (r.patient_id, r.loinc_code))
