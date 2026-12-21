"""Streaming ingestion for HL7 ADT events (Kafka-style micro-batches).

The batch pipeline lands ADT feeds once a day; admissions and discharges
cannot wait that long for a bed census. This module models the streaming
path the way a Kafka + Structured Streaming job behaves, with no broker
dependency so it runs (and is tested) anywhere:

- **Partitioning by patient** -- the patient id is the message key, hashed
  with CRC32 (stable across processes, unlike ``hash()``), so every event
  for one patient lands on one partition and stays in offset order.
- **Micro-batches** -- events are processed in fixed-size batches; offsets
  are committed only after a whole batch applies, so a crash mid-batch
  replays that batch instead of losing it.
- **Exactly-once effect** -- replayed offsets (at/below the committed
  offset) and duplicate MSH-10 control ids are skipped, so at-least-once
  delivery never double-admits a patient.
- **Watermark + lateness** -- the watermark trails the newest event time
  by ``allowed_lateness_seconds``; events arriving behind it are
  quarantined as late instead of silently rewriting history.
- **Poison pills** -- a malformed message is quarantined with its reason
  and its offset still commits, so one bad message cannot stall a
  partition forever.
- **Checkpoint / restore** -- committed offsets, seen control ids, the
  watermark, and the census serialize to a plain dict; restoring and
  replaying the stream is a no-op for already-committed events.

The consumer maintains the current inpatient census (A01 admit, A08
update, A03 discharge). Synthetic data only, deterministic seeds.

Run a demo: ``python -m healthcare_de.streaming``
"""

from __future__ import annotations

import json
import random
import zlib
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from healthcare_de.bronze import parse_hl7_adt

# ---------------------------------------------------------------- events ----


@dataclass(frozen=True)
class StreamEvent:
    """One record on the ADT topic: key, partition, offset, raw HL7 value."""

    partition: int
    offset: int
    key: str  # patient id
    value: str  # raw HL7 v2 ADT message


def partition_for_key(key: str, num_partitions: int) -> int:
    """Stable partition for a key (CRC32, same in every process/run)."""
    if num_partitions < 1:
        raise ValueError("num_partitions must be >= 1")
    return zlib.crc32(key.encode("utf-8")) % num_partitions


def produce_adt_stream(
    messages: list[str], *, num_partitions: int = 4
) -> list[StreamEvent]:
    """Assign raw ADT messages to partitions/offsets, as a producer would.

    The patient id (PID-3) is the key. A message too malformed to key is
    still produced (key ``""`` -> partition 0) so the consumer's poison-pill
    handling, not the producer, decides its fate.
    """
    next_offset: dict[int, int] = {}
    events: list[StreamEvent] = []
    for message in messages:
        try:
            key = parse_hl7_adt(message)["patient_id"]
        except ValueError:
            key = ""
        partition = partition_for_key(key, num_partitions)
        offset = next_offset.get(partition, 0)
        next_offset[partition] = offset + 1
        events.append(StreamEvent(partition, offset, key, message))
    return events


# ------------------------------------------------------- synthetic source ----

_FIRST = ["Priya", "Marcus", "Elena", "David", "Fatima", "Kenji", "Rosa", "Tom"]
_LAST = ["Sharma", "Johnson", "Petrova", "Kim", "Haddad", "Tanaka", "Garcia", "Novak"]


def _hl7_ts(moment: datetime) -> str:
    return moment.strftime("%Y%m%d%H%M%S")


def _adt_message(event: str, control_id: str, patient_id: str, name: tuple[str, str],
                 sex: str, birth: str, visit: str, when: datetime) -> str:
    pv1 = ["PV1"] + [""] * 44
    pv1[1], pv1[2], pv1[19], pv1[44] = "1", "I", visit, _hl7_ts(when)
    return "\r".join([
        "MSH|^~\\&|EPIC|GENERAL_HOSP|LAKEHOUSE|STREAMING|"
        f"{_hl7_ts(when)}||ADT^{event}|{control_id}|P|2.5.1",
        f"EVN|{event}|{_hl7_ts(when)}",
        f"PID|1||{patient_id}^^^MRN||{name[0]}^{name[1]}||{birth}|{sex}",
        "|".join(pv1),
    ])


def generate_synthetic_adt_messages(
    patient_count: int = 12, seed: int = 42
) -> list[str]:
    """Deterministic ADT feed: each patient admitted (A01), some updated
    (A08), roughly half discharged (A03), in event-time order."""
    rng = random.Random(seed)
    base = datetime(2026, 12, 21, 6, 0, tzinfo=timezone.utc)
    timed: list[tuple[datetime, str]] = []
    seq = 0
    for i in range(patient_count):
        patient_id = f"pat-{i:04d}"
        name = (rng.choice(_LAST), rng.choice(_FIRST))
        sex = rng.choice("FM")
        birth = f"{rng.randint(1940, 2010)}{rng.randint(1, 12):02d}{rng.randint(1, 28):02d}"
        visit = f"VIS{9000 + i}"
        admit = base + timedelta(minutes=rng.randint(0, 600))
        seq += 1
        timed.append((admit, _adt_message(
            "A01", f"MSG{seq:05d}", patient_id, name, sex, birth, visit, admit)))
        if rng.random() < 0.5:
            update = admit + timedelta(hours=rng.randint(1, 5))
            seq += 1
            timed.append((update, _adt_message(
                "A08", f"MSG{seq:05d}", patient_id, name, sex, birth, visit, update)))
        if rng.random() < 0.5:
            discharge = admit + timedelta(hours=rng.randint(6, 30))
            seq += 1
            timed.append((discharge, _adt_message(
                "A03", f"MSG{seq:05d}", patient_id, name, sex, birth, visit, discharge)))
    timed.sort(key=lambda item: item[0])
    return [message for _, message in timed]


# -------------------------------------------------------------- consumer ----


@dataclass
class BatchResult:
    batch_index: int
    events: int = 0
    applied: int = 0
    skipped_replay: int = 0
    duplicates: int = 0
    quarantined: int = 0
    committed_offsets: dict[int, int] = field(default_factory=dict)


def _event_time(parsed: dict) -> datetime | None:
    raw = parsed.get("message_datetime") or parsed.get("admit_datetime") or ""
    for fmt in ("%Y%m%d%H%M%S", "%Y%m%d%H%M", "%Y%m%d"):
        try:
            return datetime.strptime(raw[: len(fmt) + 2], fmt).replace(
                tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


class AdtMicroBatchConsumer:
    """Micro-batch ADT consumer maintaining the current inpatient census."""

    def __init__(self, *, batch_size: int = 10,
                 allowed_lateness_seconds: int = 3600) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self.batch_size = batch_size
        self.allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
        self.committed_offsets: dict[int, int] = {}  # partition -> last offset
        self.seen_control_ids: set[str] = set()
        self.census: dict[str, dict] = {}  # patient_id -> current visit
        self.quarantine: list[dict] = []
        self.watermark: datetime | None = None
        self._batch_index = 0

    # -- checkpointing --------------------------------------------------
    def checkpoint(self) -> dict:
        """Serialize consumer state (JSON-safe) for restart/resume."""
        return {
            "committed_offsets": {str(k): v for k, v in
                                  sorted(self.committed_offsets.items())},
            "seen_control_ids": sorted(self.seen_control_ids),
            "census": self.census,
            "quarantine": self.quarantine,
            "watermark": self.watermark.isoformat() if self.watermark else None,
            "batch_index": self._batch_index,
        }

    @classmethod
    def restore(cls, checkpoint: dict, **kwargs) -> "AdtMicroBatchConsumer":
        consumer = cls(**kwargs)
        consumer.committed_offsets = {
            int(k): v for k, v in checkpoint["committed_offsets"].items()}
        consumer.seen_control_ids = set(checkpoint["seen_control_ids"])
        consumer.census = dict(checkpoint["census"])
        consumer.quarantine = list(checkpoint["quarantine"])
        consumer.watermark = (
            datetime.fromisoformat(checkpoint["watermark"])
            if checkpoint["watermark"] else None)
        consumer._batch_index = checkpoint["batch_index"]
        return consumer

    # -- processing -----------------------------------------------------
    def process(self, events: list[StreamEvent]) -> list[BatchResult]:
        """Process events in micro-batches; commit offsets per batch."""
        results = []
        for start in range(0, len(events), self.batch_size):
            results.append(self._process_batch(events[start:start + self.batch_size]))
        return results

    def _process_batch(self, batch: list[StreamEvent]) -> BatchResult:
        result = BatchResult(batch_index=self._batch_index, events=len(batch))
        pending_offsets: dict[int, int] = {}
        for event in batch:
            # Offsets commit only when the batch finishes (below), so a
            # crash here replays the whole batch; the checks that follow
            # make that replay harmless.
            pending_offsets[event.partition] = max(
                pending_offsets.get(event.partition, -1), event.offset)
            if event.offset <= self.committed_offsets.get(event.partition, -1):
                result.skipped_replay += 1
                continue
            try:
                parsed = parse_hl7_adt(event.value)
            except ValueError as exc:
                self.quarantine.append({
                    "partition": event.partition, "offset": event.offset,
                    "reason": f"malformed: {exc}"})
                result.quarantined += 1
                continue
            if parsed["control_id"] in self.seen_control_ids:
                result.duplicates += 1
                continue
            event_time = _event_time(parsed)
            if (event_time is not None and self.watermark is not None
                    and event_time < self.watermark):
                self.quarantine.append({
                    "partition": event.partition, "offset": event.offset,
                    "control_id": parsed["control_id"],
                    "reason": "late: event time behind watermark"})
                result.quarantined += 1
                self.seen_control_ids.add(parsed["control_id"])
                continue
            self.seen_control_ids.add(parsed["control_id"])
            self._apply(parsed)
            result.applied += 1
            if event_time is not None:
                candidate = event_time - self.allowed_lateness
                if self.watermark is None or candidate > self.watermark:
                    self.watermark = candidate
        # Committed offsets only ever advance: replaying an old batch must
        # not regress them, or the next replay would re-apply events.
        for partition, offset in pending_offsets.items():
            if offset > self.committed_offsets.get(partition, -1):
                self.committed_offsets[partition] = offset
        result.committed_offsets = dict(sorted(self.committed_offsets.items()))
        self._batch_index += 1
        return result

    def _apply(self, parsed: dict) -> None:
        patient_id = parsed["patient_id"]
        if parsed["event_type"] == "A03":
            self.census.pop(patient_id, None)
        elif parsed["event_type"] in ("A01", "A04", "A08", "A02"):
            current = self.census.get(patient_id, {})
            self.census[patient_id] = {
                "patient_id": patient_id,
                "visit_number": parsed["visit_number"] or current.get("visit_number", ""),
                "patient_class": parsed["patient_class"] or current.get("patient_class", ""),
                "admit_datetime": current.get("admit_datetime") or parsed["admit_datetime"],
                "last_event": parsed["event_type"],
                "last_control_id": parsed["control_id"],
            }
        # Unknown ADT triggers are landed/deduped but do not move census.

    def census_snapshot(self) -> list[dict]:
        """Current inpatients, sorted by patient id (deterministic)."""
        return [self.census[key] for key in sorted(self.census)]


def main() -> None:
    messages = generate_synthetic_adt_messages()
    events = produce_adt_stream(messages, num_partitions=4)
    consumer = AdtMicroBatchConsumer(batch_size=10)
    batches = consumer.process(events)
    print(json.dumps({
        "messages": len(messages),
        "batches": len(batches),
        "applied": sum(b.applied for b in batches),
        "quarantined": len(consumer.quarantine),
        "committed_offsets": consumer.checkpoint()["committed_offsets"],
        "census_count": len(consumer.census_snapshot()),
        "census": consumer.census_snapshot(),
    }, indent=2))


if __name__ == "__main__":
    main()
