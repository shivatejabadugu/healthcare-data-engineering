"""Bronze ingestion for FHIR R4 bundles and HL7 v2 ADT feeds.

Bronze is append-only and faithful to the source: payloads are stored
exactly as received, wrapped with ingestion metadata (``batch_id``,
``source_system``, ``ingested_at``) and a SHA-256 ``payload_hash`` so a
replayed batch can be recognised downstream instead of double-counted.
No conformance or cleaning happens here -- that is the silver layer's job.

Synthetic data only; nothing in this module needs real patient data.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Union

Payload = Union[dict, str]


@dataclass(frozen=True)
class BronzeRecord:
    """One raw source record plus its ingestion metadata."""

    batch_id: str
    source_system: str
    ingested_at: str  # ISO-8601, UTC
    record_type: str  # FHIR resourceType, or e.g. "HL7:ADT^A01"
    natural_key: str  # FHIR resource id, or HL7 message control id
    payload_hash: str
    payload: Payload

    def to_dict(self) -> dict:
        return asdict(self)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def payload_hash(payload: Payload) -> str:
    """Stable hash of a payload, independent of dict key order."""
    if isinstance(payload, str):
        canonical = payload
    else:
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _record(batch_id, source_system, ingested_at, record_type, natural_key, payload):
    return BronzeRecord(
        batch_id=batch_id,
        source_system=source_system,
        ingested_at=ingested_at or _now_iso(),
        record_type=record_type,
        natural_key=natural_key,
        payload_hash=payload_hash(payload),
        payload=payload,
    )


# ---------------------------------------------------------------- FHIR ----

def ingest_fhir_bundle(
    bundle: dict,
    *,
    source_system: str,
    batch_id: str,
    ingested_at: str | None = None,
) -> list[BronzeRecord]:
    """Land every resource in a FHIR Bundle as a bronze record.

    Raises ValueError on a malformed bundle/entry rather than silently
    skipping it: a dropped entry would break bronze->silver reconciliation.
    Exact duplicates inside one bundle (same type, id and payload) are
    landed once, so re-sending a bundle is idempotent at the record level.
    """
    if not isinstance(bundle, dict) or bundle.get("resourceType") != "Bundle":
        raise ValueError("expected a FHIR Bundle resource")
    entries = bundle.get("entry")
    if not isinstance(entries, list):
        raise ValueError("FHIR Bundle has no 'entry' list")

    records: list[BronzeRecord] = []
    seen: set[tuple[str, str, str]] = set()
    for index, entry in enumerate(entries):
        resource = entry.get("resource") if isinstance(entry, dict) else None
        if not isinstance(resource, dict):
            raise ValueError(f"Bundle entry {index} has no resource object")
        resource_type = resource.get("resourceType")
        resource_id = resource.get("id")
        if not resource_type or not resource_id:
            raise ValueError(
                f"Bundle entry {index} is missing resourceType or id"
            )
        record = _record(
            batch_id, source_system, ingested_at,
            resource_type, str(resource_id), resource,
        )
        dedupe_key = (record.record_type, record.natural_key, record.payload_hash)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        records.append(record)
    return records


# ----------------------------------------------------------------- HL7 ----

def _field(fields: list[str], number: int) -> str:
    """HL7 field by its 1-based number (MSH-1 is the separator itself)."""
    if fields and fields[0] == "MSH":
        # MSH-1 is '|', so MSH-2 is fields[1], MSH-9 is fields[8], ...
        index = number - 1
    else:
        index = number
    return fields[index] if 0 <= index < len(fields) else ""


def _component(value: str, index: int = 0) -> str:
    parts = value.split("^")
    return parts[index] if index < len(parts) else ""


def parse_hl7_adt(message: str) -> dict:
    """Parse the header/patient/visit facts of an HL7 v2 ADT message.

    Only the fields bronze routing and silver conformance need are lifted
    out; the raw message is preserved untouched on the bronze record.
    Raises ValueError if MSH or PID is missing, or the message is not ADT.
    """
    segments: dict[str, list[str]] = {}
    for line in message.replace("\r\n", "\r").replace("\n", "\r").split("\r"):
        line = line.strip()
        if len(line) >= 3:
            segments.setdefault(line[:3], line.split("|"))

    if "MSH" not in segments:
        raise ValueError("HL7 message has no MSH segment")
    if "PID" not in segments:
        raise ValueError("HL7 ADT message has no PID segment")

    msh, pid = segments["MSH"], segments["PID"]
    pv1 = segments.get("PV1", [])
    evn = segments.get("EVN", [])

    message_type = _field(msh, 9)  # e.g. ADT^A01
    if _component(message_type) != "ADT":
        raise ValueError(f"expected an ADT message, got {message_type!r}")
    event_type = _component(message_type, 1) or _field(evn, 1)
    control_id = _field(msh, 10)
    if not control_id:
        raise ValueError("HL7 message has no MSH-10 message control id")

    patient_id = _component(_field(pid, 3).split("~")[0])
    if not patient_id:
        raise ValueError("HL7 ADT message has no PID-3 patient identifier")

    return {
        "message_type": message_type,
        "event_type": event_type,
        "control_id": control_id,
        "sending_application": _field(msh, 3),
        "sending_facility": _field(msh, 4),
        "message_datetime": _field(msh, 7),
        "patient_id": patient_id,
        "patient_family_name": _component(_field(pid, 5)),
        "patient_given_name": _component(_field(pid, 5), 1),
        "birth_date": _field(pid, 7),
        "sex": _field(pid, 8),
        "visit_number": _component(_field(pv1, 19)) if pv1 else "",
        "patient_class": _field(pv1, 2) if pv1 else "",
        "admit_datetime": (_field(pv1, 44) if pv1 else "") or _field(evn, 2),
    }


def ingest_hl7_messages(
    messages: Iterable[str],
    *,
    source_system: str,
    batch_id: str,
    ingested_at: str | None = None,
) -> list[BronzeRecord]:
    """Land raw HL7 ADT messages, keyed by MSH-10 control id.

    A repeated control id with identical content is landed once (feed
    replays are normal); the same control id with different content is a
    source-system bug and raises, instead of overwriting history.
    """
    records: list[BronzeRecord] = []
    by_control_id: dict[str, str] = {}
    for message in messages:
        parsed = parse_hl7_adt(message)
        raw = message.strip()
        digest = payload_hash(raw)
        previous = by_control_id.get(parsed["control_id"])
        if previous is not None:
            if previous == digest:
                continue
            raise ValueError(
                f"HL7 control id {parsed['control_id']!r} replayed with "
                "different content"
            )
        by_control_id[parsed["control_id"]] = digest
        records.append(_record(
            batch_id, source_system, ingested_at,
            f"HL7:{parsed['message_type']}", parsed["control_id"], raw,
        ))
    return records


# -------------------------------------------------------------- landing ----

def write_bronze_ndjson(records: Iterable[BronzeRecord], path: str | Path) -> int:
    """Append bronze records as NDJSON (one JSON object per line).

    Append-only, matching the bronze contract: re-running a batch appends
    again and silver dedupes on (natural_key, payload_hash); bronze never
    rewrites what it already landed. Returns the number of rows written.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("a", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record.to_dict(), sort_keys=True) + "\n")
            count += 1
    return count


def read_bronze_ndjson(path: str | Path) -> list[dict]:
    """Read landed bronze NDJSON back as plain dicts."""
    with Path(path).open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]
