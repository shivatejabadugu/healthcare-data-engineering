"""Silver conformance for FHIR Practitioner resources.

Practitioner is the provider directory behind every encounter,
procedure, and report: who delivered the care, in what specialty,
and whether they are currently credentialed to do so. This module
is the full silver pass over the Practitioner feed, with the same
contract as the other silver modules: exact bronze replays dedupe,
invalid records quarantine with a machine-readable reason instead
of dropping, and row counts reconcile bronze -> silver.

Three conformance decisions worth stating:

1. **Latest version wins per practitioner.** A practitioner is
   re-sent as they are credentialed, deactivated, or renew a
   qualification. Silver keeps the most recently ingested version
   per practitioner id, so the directory never double-counts a
   status progression. Superseded versions are counted in stats.
2. **A practitioner must carry a synthetic NPI and a specialty.**
   A directory row that cannot join claims/encounters by NPI, or
   cannot say what the provider practices, is unusable for
   provider attribution and network-adequacy reporting, so it
   quarantines rather than landing unjoinable. The NPI here is a
   synthetic ``NPI-`` prefixed identifier, never a real one.
3. **Inactive practitioners and expired qualifications conform.**
   Deactivation and credential expiry are directory history, not
   feed errors: inactive rows are excluded from every aggregate,
   and ``expiring_qualifications`` surfaces active practitioners
   whose qualification has lapsed or lapses inside a window -- the
   recredentialing worklist -- instead of quarantining them.

Synthetic data only; names and NPIs are generated placeholders.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, timedelta

from healthcare_de.bronze import BronzeRecord
from healthcare_de.silver import QuarantineRecord, dedupe_bronze

# Specialty buckets this platform contracts for (placeholder code
# system in the synthetic feed), aligned with the Encounter
# service types so provider attribution joins cleanly.
VALID_SPECIALTIES = {
    "cardiology", "emergency-medicine", "endocrinology",
    "family-medicine", "internal-medicine", "nephrology",
    "pulmonology",
}

# FHIR R4 AdministrativeGender valueset.
VALID_GENDERS = {"female", "male", "other", "unknown"}

# Synthetic NPI: literal prefix plus ten digits. The prefix is what
# keeps it obviously synthetic; a bare ten-digit value could be
# mistaken for a real NPI and quarantines as invalid.
_NPI_PATTERN = re.compile(r"^NPI-\d{10}$")


@dataclass(frozen=True)
class PractitionerRow:
    """One conformed practitioner: latest version per id."""

    practitioner_id: str
    npi: str  # synthetic NPI-##########
    family_name: str
    given_name: str
    gender: str
    active: bool
    specialty_code: str
    specialty_display: str
    qualification_start: str  # ISO date
    qualification_end: str  # ISO date; "" when open-ended
    source_system: str
    ingested_at: str

    @property
    def is_active(self) -> bool:
        return self.active

    def qualification_current_on(self, day: date) -> bool:
        """True when the qualification period covers ``day``."""
        start = date.fromisoformat(self.qualification_start)
        end = (date.fromisoformat(self.qualification_end)
               if self.qualification_end else date.max)
        return start <= day <= end


@dataclass
class PractitionerResult:
    dim_practitioner: list[PractitionerRow] = field(default_factory=list)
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


def _practitioner_observation(
    record: dict,
) -> tuple[PractitionerRow | None, str | None]:
    if record["record_type"] != "Practitioner" or not isinstance(
            record["payload"], dict):
        return None, f"unsupported_record_type:{record['record_type']}"
    payload = record["payload"]

    practitioner_id = str(payload.get("id") or "").strip()
    if not practitioner_id:
        return None, "missing_practitioner_id"

    names = payload.get("name") or [{}]
    name = names[0] if names and isinstance(names[0], dict) else {}
    family_name = str(name.get("family") or "").strip()
    given = name.get("given") or []
    given_name = str(given[0] if given else "").strip()
    if not family_name or not given_name:
        return None, "missing_practitioner_name"

    active = payload.get("active")
    if not isinstance(active, bool):
        return None, "invalid_practitioner_active"

    gender = str(payload.get("gender") or "").strip().lower()
    if gender not in VALID_GENDERS:
        return None, f"invalid_gender:{gender or 'missing'}"

    identifiers = payload.get("identifier") or []
    npi = ""
    for identifier in identifiers:
        if isinstance(identifier, dict) and str(
                identifier.get("system") or "").endswith("/npi"):
            npi = str(identifier.get("value") or "").strip()
            break
    if not npi:
        return None, "missing_npi_identifier"
    if not _NPI_PATTERN.match(npi):
        return None, "invalid_npi_identifier"

    qualifications = payload.get("qualification") or [{}]
    qualification = (qualifications[0]
                     if qualifications
                     and isinstance(qualifications[0], dict) else {})
    specialty = _coding(qualification.get("code"))
    specialty_code = str(specialty.get("code") or "").strip().lower()
    if specialty_code not in VALID_SPECIALTIES:
        return None, f"invalid_specialty_code:{specialty_code or 'missing'}"

    period = qualification.get("period") or {}
    period_start = _iso_date(period.get("start"))
    if period_start is None:
        if period.get("start"):
            return None, "invalid_qualification_period_start"
        return None, "missing_qualification_period_start"
    period_end = _iso_date(period.get("end"))
    if period.get("end") and period_end is None:
        return None, "invalid_qualification_period_end"
    if period_end is not None and period_end < period_start:
        return None, "qualification_end_before_start"

    return PractitionerRow(
        practitioner_id=practitioner_id,
        npi=npi,
        family_name=family_name,
        given_name=given_name,
        gender=gender,
        active=active,
        specialty_code=specialty_code,
        specialty_display=str(
            specialty.get("display")
            or (qualification.get("code") or {}).get("text")
            or "").strip(),
        qualification_start=period_start.isoformat(),
        qualification_end=period_end.isoformat() if period_end else "",
        source_system=record["source_system"],
        ingested_at=record["ingested_at"],
    ), None


def conform_practitioners(
    records: list[BronzeRecord | dict],
) -> PractitionerResult:
    """Full silver pass for Practitioners over bronze records.

    After dedupe/validation, versions collapse to the latest per
    practitioner id; superseded versions are counted in
    ``stats["superseded_observations"]`` so the collapse is visible,
    not silent.
    """
    deduped, duplicates_removed = dedupe_bronze(records)

    observations: list[PractitionerRow] = []
    quarantine: list[QuarantineRecord] = []
    for record in deduped:
        row, reason = _practitioner_observation(record)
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

    latest: dict[str, PractitionerRow] = {}
    for row in sorted(observations,
                      key=lambda r: (r.ingested_at, r.practitioner_id)):
        latest[row.practitioner_id] = row
    dim = sorted(latest.values(),
                 key=lambda r: (r.specialty_code, r.practitioner_id))

    active = [r for r in dim if r.is_active]
    return PractitionerResult(
        dim_practitioner=dim,
        quarantine=quarantine,
        stats={
            "input_records": len(records),
            "duplicates_removed": duplicates_removed,
            "quarantined": len(quarantine),
            "conformed_observations": len(observations),
            "superseded_observations": len(observations) - len(dim),
            "dim_practitioner_rows": len(dim),
            "active_practitioners": len(active),
            "inactive_practitioners": len(dim) - len(active),
            "active_specialties": len({r.specialty_code for r in active}),
            "distinct_npis": len({r.npi for r in dim}),
        },
    )


def specialty_mix(rows: list[PractitionerRow]) -> list[dict]:
    """Active practitioner mix by specialty.

    ``share_pct`` is the specialty's share of active practitioners,
    so shares sum to 100 across the mix; inactive directory history
    never inflates a specialty's network-adequacy count.
    """
    active = [r for r in rows if r.is_active]
    by_specialty: dict[str, list[PractitionerRow]] = {}
    for row in active:
        by_specialty.setdefault(row.specialty_code, []).append(row)
    result = []
    for specialty_code, practitioners in sorted(by_specialty.items()):
        result.append({
            "specialty_code": specialty_code,
            "specialty_display": practitioners[0].specialty_display,
            "active_practitioners": len(practitioners),
            "share_pct": round(
                100.0 * len(practitioners) / len(active), 2)
            if active else 0.0,
        })
    return result


def expiring_qualifications(
    rows: list[PractitionerRow],
    as_of: date,
    within_days: int = 90,
) -> list[dict]:
    """Recredentialing worklist as of ``as_of``.

    Active practitioners whose qualification already lapsed before
    ``as_of`` (``status: lapsed``) or lapses within ``within_days``
    after it (``status: expiring``), soonest end first. Open-ended
    qualifications never appear; inactive practitioners are excluded
    because nobody recredentials a departed provider.
    """
    horizon = as_of + timedelta(days=within_days)
    result = []
    for row in rows:
        if not row.is_active or not row.qualification_end:
            continue
        end = date.fromisoformat(row.qualification_end)
        if end > horizon:
            continue
        result.append({
            "practitioner_id": row.practitioner_id,
            "npi": row.npi,
            "specialty_code": row.specialty_code,
            "qualification_end": row.qualification_end,
            "status": "lapsed" if end < as_of else "expiring",
            "days_to_expiry": (end - as_of).days,
        })
    return sorted(result,
                  key=lambda e: (e["qualification_end"],
                                 e["practitioner_id"]))
