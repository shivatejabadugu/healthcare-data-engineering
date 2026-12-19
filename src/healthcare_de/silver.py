"""Silver conformance: dedupe, quarantine, and the SCD2 patient dimension.

Silver turns append-only bronze records into conformed, analytics-safe
rows. Three things happen here and nowhere else:

1. **Deduplication** -- bronze replays (the same record type, natural key
   and payload hash landed more than once) collapse to the earliest
   landing, so re-running a batch never double-counts a patient.
2. **Quarantine** -- records that fail validation are not dropped and do
   not fail the batch; they land in a quarantine list with a machine-
   readable reason, so bronze -> silver row counts always reconcile.
3. **SCD Type 2 patient dimension** -- every distinct version of a
   patient's tracked attributes (name, birth date, gender) becomes a
   dimension row with ``effective_from`` / ``effective_to`` / ``is_current``,
   so a gold mart can join an encounter to the patient as they were known
   at encounter time, not only as they are known today.

Both FHIR ``Patient`` resources and HL7 v2 ADT messages feed the same
dimension: an ADT registration and a FHIR Patient with the same id are
two observations of one patient, normalised to one shape before the
SCD2 build. Synthetic data only.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import date, datetime

from healthcare_de.bronze import BronzeRecord, parse_hl7_adt

TRACKED_ATTRIBUTES = ("given_name", "family_name", "birth_date", "gender")
VALID_GENDERS = {"female", "male", "other", "unknown"}
_HL7_SEX = {"F": "female", "M": "male", "O": "other", "U": "unknown"}


@dataclass(frozen=True)
class QuarantineRecord:
    """A bronze record silver refused, with the reason it was refused."""

    record_type: str
    natural_key: str
    payload_hash: str
    batch_id: str
    source_system: str
    ingested_at: str
    reason: str


@dataclass(frozen=True)
class PatientVersion:
    """One SCD2 row of the patient dimension."""

    patient_key: str  # surrogate key: stable hash of patient + effective_from
    patient_id: str  # natural key
    given_name: str
    family_name: str
    birth_date: str  # ISO date
    gender: str
    effective_from: str  # ingested_at of the observation that opened the row
    effective_to: str | None  # None while the row is current
    is_current: bool
    source_system: str

    def tracked(self) -> tuple:
        return tuple(getattr(self, name) for name in TRACKED_ATTRIBUTES)


@dataclass
class SilverResult:
    dim_patient: list[PatientVersion] = field(default_factory=list)
    quarantine: list[QuarantineRecord] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every input record is accounted for exactly once."""
        s = self.stats
        return s["input_records"] == (
            s["duplicates_removed"] + s["quarantined"] + s["conformed_observations"]
        )


def _as_dict(record: BronzeRecord | dict) -> dict:
    return record.to_dict() if isinstance(record, BronzeRecord) else dict(record)


def dedupe_bronze(records: list[BronzeRecord | dict]) -> tuple[list[dict], int]:
    """Collapse exact replays, keeping the earliest landing of each record.

    Identity is (record_type, natural_key, payload_hash): the same patient
    re-landed with *changed* attributes has a different hash and is a new
    observation (an SCD2 candidate), not a duplicate.
    """
    earliest: dict[tuple, dict] = {}
    for raw in records:
        record = _as_dict(raw)
        key = (record["record_type"], record["natural_key"], record["payload_hash"])
        existing = earliest.get(key)
        if existing is None or record["ingested_at"] < existing["ingested_at"]:
            earliest[key] = record
    deduped = sorted(
        earliest.values(),
        key=lambda r: (r["ingested_at"], r["record_type"], r["natural_key"]),
    )
    return deduped, len(records) - len(deduped)


def _normalise_birth_date(value: str) -> str | None:
    """Accept FHIR ISO dates and HL7 YYYYMMDD; return ISO or None."""
    value = (value or "").strip()
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def _patient_observation(record: dict) -> tuple[dict | None, str | None]:
    """Normalise one bronze record to a patient observation.

    Returns ``(observation, None)`` or ``(None, quarantine_reason)``.
    Non-patient records return ``(None, "unsupported_record_type:...")``
    so callers route them to quarantine rather than silently ignoring
    them; other silver tables (encounters, claims) get their own builds.
    """
    record_type = record["record_type"]
    payload = record["payload"]

    if record_type == "Patient" and isinstance(payload, dict):
        names = payload.get("name") or [{}]
        name = names[0] if isinstance(names[0], dict) else {}
        given = name.get("given") or [""]
        observation = {
            "patient_id": str(payload.get("id") or ""),
            "given_name": str(given[0] if given else "").strip(),
            "family_name": str(name.get("family") or "").strip(),
            "birth_date_raw": str(payload.get("birthDate") or ""),
            "gender": str(payload.get("gender") or "").strip().lower(),
        }
    elif record_type.startswith("HL7:ADT") and isinstance(payload, str):
        try:
            parsed = parse_hl7_adt(payload)
        except ValueError as exc:
            return None, f"unparseable_hl7:{exc}"
        observation = {
            "patient_id": parsed["patient_id"],
            "given_name": parsed["patient_given_name"].strip(),
            "family_name": parsed["patient_family_name"].strip(),
            "birth_date_raw": parsed["birth_date"],
            "gender": _HL7_SEX.get(parsed["sex"].strip().upper(), ""),
        }
    else:
        return None, f"unsupported_record_type:{record_type}"

    if not observation["patient_id"]:
        return None, "missing_patient_id"
    if not observation["family_name"] or not observation["given_name"]:
        return None, "missing_patient_name"
    birth_date = _normalise_birth_date(observation.pop("birth_date_raw"))
    if birth_date is None:
        return None, "invalid_birth_date"
    if date.fromisoformat(birth_date) > date.fromisoformat(record["ingested_at"][:10]):
        return None, "birth_date_after_ingestion"
    if observation["gender"] not in VALID_GENDERS:
        return None, "invalid_gender"
    observation["birth_date"] = birth_date
    observation["ingested_at"] = record["ingested_at"]
    observation["source_system"] = record["source_system"]
    return observation, None


def _surrogate_key(patient_id: str, effective_from: str) -> str:
    digest = hashlib.sha256(f"{patient_id}|{effective_from}".encode()).hexdigest()
    return f"patkey-{digest[:16]}"


def build_patient_dimension(observations: list[dict]) -> list[PatientVersion]:
    """SCD2 over normalised observations, oldest first per patient.

    Consecutive observations with identical tracked attributes collapse
    into the open row (a re-registration is not a change); the first
    observation that differs closes the open row at its ingestion time
    and opens a new current row.
    """
    by_patient: dict[str, list[dict]] = {}
    for observation in observations:
        by_patient.setdefault(observation["patient_id"], []).append(observation)

    dimension: list[PatientVersion] = []
    for patient_id in sorted(by_patient):
        versions = sorted(
            by_patient[patient_id],
            key=lambda o: (o["ingested_at"], o["source_system"]),
        )
        rows: list[dict] = []
        for observation in versions:
            tracked = tuple(observation[name] for name in TRACKED_ATTRIBUTES)
            if rows and rows[-1]["tracked"] == tracked:
                continue  # no tracked change: the open row already says this
            if rows:
                rows[-1]["effective_to"] = observation["ingested_at"]
            rows.append({
                "tracked": tracked,
                "observation": observation,
                "effective_from": observation["ingested_at"],
                "effective_to": None,
            })
        for row in rows:
            obs = row["observation"]
            dimension.append(PatientVersion(
                patient_key=_surrogate_key(patient_id, row["effective_from"]),
                patient_id=patient_id,
                given_name=obs["given_name"],
                family_name=obs["family_name"],
                birth_date=obs["birth_date"],
                gender=obs["gender"],
                effective_from=row["effective_from"],
                effective_to=row["effective_to"],
                is_current=row["effective_to"] is None,
                source_system=obs["source_system"],
            ))
    return dimension


def conform_patients(records: list[BronzeRecord | dict]) -> SilverResult:
    """Full silver pass for the patient dimension over bronze records."""
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[dict] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        observation, reason = _patient_observation(record)
        if observation is None:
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
            observations.append(observation)

    dimension = build_patient_dimension(observations)
    return SilverResult(
        dim_patient=dimension,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "dim_patient_rows": len(dimension),
            "current_patients": sum(1 for row in dimension if row.is_current),
        },
    )
