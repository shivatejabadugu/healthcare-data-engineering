import json

from healthcare_de.streaming import (
    AdtMicroBatchConsumer,
    StreamEvent,
    generate_synthetic_adt_messages,
    partition_for_key,
    produce_adt_stream,
)


def _events(messages, partitions=4):
    return produce_adt_stream(messages, num_partitions=partitions)


def test_generator_is_deterministic_and_well_formed():
    first = generate_synthetic_adt_messages(12, seed=42)
    assert first == generate_synthetic_adt_messages(12, seed=42)
    assert first != generate_synthetic_adt_messages(12, seed=7)
    assert len(first) >= 12  # at least one A01 per patient
    assert all("ADT^A" in m for m in first)


def test_partitioning_is_stable_and_offsets_monotonic_per_partition():
    messages = generate_synthetic_adt_messages(20, seed=3)
    events = _events(messages)
    for event in events:
        assert event.partition == partition_for_key(event.key, 4)
    by_partition = {}
    for event in events:
        by_partition.setdefault(event.partition, []).append(event.offset)
    for offsets in by_partition.values():
        assert offsets == list(range(len(offsets)))
    # Same patient always same partition.
    seen = {}
    for event in events:
        assert seen.setdefault(event.key, event.partition) == event.partition


def test_micro_batches_apply_and_commit_offsets():
    messages = generate_synthetic_adt_messages(12, seed=42)
    events = _events(messages)
    consumer = AdtMicroBatchConsumer(batch_size=10)
    batches = consumer.process(events)
    assert [b.events for b in batches][:-1] == [10] * (len(batches) - 1)
    assert sum(b.applied for b in batches) == len(messages)
    assert sum(b.quarantined for b in batches) == 0
    # Every partition committed through its last offset.
    for event in events:
        assert consumer.committed_offsets[event.partition] >= event.offset
    # Census = admitted minus discharged, no discharged patient remains.
    assert 0 <= len(consumer.census_snapshot()) <= 12


def test_duplicate_control_id_is_not_double_applied():
    messages = generate_synthetic_adt_messages(3, seed=1)
    consumer = AdtMicroBatchConsumer(batch_size=100)
    consumer.process(_events(messages))
    census_before = consumer.census_snapshot()
    # Redeliver the same messages as new offsets (producer retry).
    redelivered = [
        StreamEvent(e.partition, e.offset + 100, e.key, e.value)
        for e in _events(messages)
    ]
    (batch,) = consumer.process(redelivered)
    assert batch.duplicates == len(messages)
    assert batch.applied == 0
    assert consumer.census_snapshot() == census_before


def test_checkpoint_restore_replay_is_noop():
    messages = generate_synthetic_adt_messages(12, seed=42)
    events = _events(messages)
    consumer = AdtMicroBatchConsumer(batch_size=10)
    consumer.process(events)
    checkpoint = json.loads(json.dumps(consumer.checkpoint()))  # JSON-safe
    restored = AdtMicroBatchConsumer.restore(checkpoint, batch_size=10)
    batches = restored.process(events)  # full replay from the beginning
    assert sum(b.skipped_replay for b in batches) == len(events)
    assert sum(b.applied for b in batches) == 0
    assert restored.census_snapshot() == consumer.census_snapshot()
    assert restored.quarantine == consumer.quarantine


def test_malformed_message_quarantined_and_offset_still_commits():
    good = generate_synthetic_adt_messages(2, seed=5)
    events = _events([good[0], "not an hl7 message", good[1]])
    consumer = AdtMicroBatchConsumer(batch_size=100)
    (batch,) = consumer.process(events)
    assert batch.quarantined == 1
    assert batch.applied == 2
    assert "malformed" in consumer.quarantine[0]["reason"]
    for event in events:  # poison pill did not stall any partition
        assert consumer.committed_offsets[event.partition] >= event.offset


def test_late_event_behind_watermark_is_quarantined():
    messages = generate_synthetic_adt_messages(12, seed=42)
    consumer = AdtMicroBatchConsumer(batch_size=100,
                                     allowed_lateness_seconds=0)
    consumer.process(_events(messages))
    # A brand-new control id stamped long before the watermark.
    late = messages[0].replace("MSG", "LATE", 1)
    assert late != messages[0]
    (batch,) = consumer.process([StreamEvent(0, 999, "pat-0000", late)])
    assert batch.quarantined == 1
    assert "late" in consumer.quarantine[-1]["reason"]


def test_discharge_removes_patient_from_census():
    messages = generate_synthetic_adt_messages(30, seed=11)
    consumer = AdtMicroBatchConsumer(batch_size=7)
    consumer.process(_events(messages))
    admitted = {m.split("PID|1||")[1].split("^^^")[0]
                for m in messages if "ADT^A01" in m}
    discharged = {m.split("PID|1||")[1].split("^^^")[0]
                  for m in messages if "ADT^A03" in m}
    census_ids = {row["patient_id"] for row in consumer.census_snapshot()}
    assert census_ids == admitted - discharged
    assert discharged  # the seed actually exercises discharges
