"""Incremental CDC loads: merge keys, apply semantics, MERGE SQL."""

import dataclasses
import json

import pytest

from healthcare_de.cdc import (
    MERGE_KEYS,
    CdcState,
    ChangeEvent,
    apply_cdc_batch,
    diff_snapshots,
    merge_key,
    merge_sql,
)
from healthcare_de.conditions import ConditionRow
from healthcare_de.coverage import CoverageRow
from healthcare_de.diagnostic_reports import DiagnosticReportRow
from healthcare_de.encounters import EncounterRow
from healthcare_de.gold import ClaimFact
from healthcare_de.medications import MedicationRow
from healthcare_de.observations import ObservationRow
from healthcare_de.practitioners import PractitionerRow
from healthcare_de.procedures import ProcedureRow
from healthcare_de.silver import PatientVersion

# The registry must name real fields of the silver row each entity
# collapses to, or the merge key would quarantine every real row.
_ROW_CLASSES = {
    "patient": PatientVersion,
    "encounter": EncounterRow,
    "claim": ClaimFact,
    "condition": ConditionRow,
    "observation": ObservationRow,
    "medication_request": MedicationRow,
    "procedure": ProcedureRow,
    "diagnostic_report": DiagnosticReportRow,
    "coverage": CoverageRow,
    "practitioner": PractitionerRow,
}


def _event(event_id, op, sequence, row, entity="patient"):
    return ChangeEvent(event_id=event_id, entity=entity, op=op,
                       sequence=sequence, row=row)


def test_merge_keys_are_real_silver_row_fields():
    assert set(MERGE_KEYS) == set(_ROW_CLASSES)
    for entity, row_class in _ROW_CLASSES.items():
        fields = {f.name for f in dataclasses.fields(row_class)}
        assert set(MERGE_KEYS[entity]) <= fields, entity
    # Composite keys are exactly the (patient, code) grains.
    assert MERGE_KEYS["condition"] == ("patient_id", "icd10_code")
    assert MERGE_KEYS["medication_request"] == ("patient_id", "rxnorm_code")


def test_insert_update_delete_and_checkpoint():
    state = CdcState()
    result = apply_cdc_batch(state, [
        _event("e1", "insert", 1, {"patient_id": "p1", "gender": "female"}),
        _event("e2", "insert", 2, {"patient_id": "p2", "gender": "male"}),
        _event("e3", "update", 3, {"patient_id": "p1", "gender": "other"}),
        _event("e4", "delete", 4, {"patient_id": "p2"}),
    ])
    assert result.reconciles()
    assert result.stats == {"received": 4, "inserted": 2, "updated": 1,
                            "deleted": 1, "no_op": 0, "stale_skipped": 0,
                            "duplicates_skipped": 0, "quarantined": 0}
    assert state.live_rows("patient") == [
        {"patient_id": "p1", "gender": "other"}]
    assert state.checkpoints == {"patient": 4}


def test_replay_is_a_no_op_and_restore_preserves_it():
    batch = [_event("e1", "insert", 1, {"patient_id": "p1", "gender": "female"}),
             _event("e2", "delete", 2, {"patient_id": "p1"})]
    state = CdcState()
    apply_cdc_batch(state, batch)
    before = state.checkpoint()
    # Checkpoint must survive a JSON round-trip (it is persisted).
    restored = CdcState.restore(json.loads(json.dumps(before)))
    result = apply_cdc_batch(restored, batch)
    assert result.reconciles()
    assert result.stats["duplicates_skipped"] == 2
    assert restored.checkpoint() == before
    assert restored.live_rows("patient") == []


def test_out_of_order_and_stale_never_overwrite_newer():
    state = CdcState()
    result = apply_cdc_batch(state, [
        _event("e9", "update", 9, {"patient_id": "p1", "gender": "other"}),
        _event("e5", "insert", 5, {"patient_id": "p1", "gender": "female"}),
    ])
    # Applied in sequence order: insert at 5, then update at 9.
    assert result.stats["inserted"] == 1 and result.stats["updated"] == 1
    assert state.live_rows("patient")[0]["gender"] == "other"
    # A genuinely late older event (new id, old sequence) is stale.
    late = apply_cdc_batch(state, [
        _event("e7", "update", 7, {"patient_id": "p1", "gender": "male"})])
    assert late.stats["stale_skipped"] == 1
    assert state.live_rows("patient")[0]["gender"] == "other"
    assert state.checkpoints["patient"] == 9  # stale never advances it


def test_tombstone_blocks_resurrection_until_newer_insert():
    state = CdcState()
    apply_cdc_batch(state, [_event("e1", "delete", 10, {"patient_id": "p1"})])
    stale = apply_cdc_batch(state, [
        _event("e2", "insert", 4, {"patient_id": "p1", "gender": "female"})])
    assert stale.stats["stale_skipped"] == 1
    assert state.live_rows("patient") == []
    newer = apply_cdc_batch(state, [
        _event("e3", "insert", 11, {"patient_id": "p1", "gender": "female"})])
    assert newer.stats["inserted"] == 1
    assert len(state.live_rows("patient")) == 1


def test_unchanged_update_is_no_op_but_advances_sequence():
    state = CdcState()
    row = {"patient_id": "p1", "gender": "female"}
    apply_cdc_batch(state, [_event("e1", "insert", 1, row)])
    result = apply_cdc_batch(state, [_event("e2", "update", 6, dict(row))])
    assert result.stats["no_op"] == 1
    assert state.checkpoints["patient"] == 6
    # The advanced sequence now makes an in-between update stale.
    late = apply_cdc_batch(state, [
        _event("e3", "update", 3, {"patient_id": "p1", "gender": "male"})])
    assert late.stats["stale_skipped"] == 1


def test_malformed_events_quarantine_with_reasons():
    state = CdcState()
    result = apply_cdc_batch(state, [
        _event("e1", "insert", 1, {"gender": "female"}),
        _event("e2", "merge", 2, {"patient_id": "p1"}),
        _event("e3", "insert", -1, {"patient_id": "p1"}),
        _event("e4", "insert", 4, {"patient_id": "p1"}, entity="ward"),
        _event("", "insert", 5, {"patient_id": "p1"}),
        _event("e6", "insert", 6, {"patient_id": "p1", "gender": "female"}),
    ])
    assert result.reconciles()
    assert result.stats["quarantined"] == 5
    assert result.stats["inserted"] == 1
    reasons = {q["event_id"]: q["reason"] for q in result.quarantine}
    assert reasons["e1"] == "missing_merge_key:patient_id"
    assert reasons["e2"] == "invalid_op:merge"
    assert reasons["e3"] == "invalid_sequence"
    assert reasons["e4"] == "unknown_entity:ward"
    assert reasons[""] == "missing_event_id"
    # Quarantined sequences never advance the checkpoint past work
    # that was not applied; only the applied insert (6) counts.
    assert state.checkpoints == {"patient": 6}


def test_composite_key_entities_merge_on_both_fields():
    state = CdcState()
    rows = [
        {"patient_id": "p1", "icd10_code": "E11.9",
         "clinical_status": "active"},
        {"patient_id": "p1", "icd10_code": "I10",
         "clinical_status": "active"},
        {"patient_id": "p2", "icd10_code": "E11.9",
         "clinical_status": "active"},
    ]
    events = [_event(f"e{i}", "insert", i + 1, row, entity="condition")
              for i, row in enumerate(rows)]
    result = apply_cdc_batch(state, events)
    assert result.stats["inserted"] == 3
    assert merge_key("condition", rows[0]) == ("p1", "E11.9")
    assert merge_key("condition", {"patient_id": "p1"}) is None


def test_diff_snapshots_round_trips_and_replays_as_duplicates():
    before = [{"patient_id": "p1", "gender": "female"},
              {"patient_id": "p2", "gender": "male"},
              {"patient_id": "p3", "gender": "other"}]
    after = [{"patient_id": "p1", "gender": "female"},      # unchanged
             {"patient_id": "p2", "gender": "other"},       # update
             {"patient_id": "p4", "gender": "female"}]      # insert; p3 gone
    events = diff_snapshots("patient", before, after, sequence_start=100)
    assert [e.op for e in events] == ["update", "delete", "insert"]
    assert [e.sequence for e in events] == [100, 101, 102]
    assert events == diff_snapshots("patient", before, after,
                                    sequence_start=100)  # deterministic ids

    state = CdcState()
    apply_cdc_batch(state, diff_snapshots("patient", [], before))
    result = apply_cdc_batch(state, events)
    assert result.reconciles()
    assert sorted(state.live_rows("patient"),
                  key=lambda r: r["patient_id"]) == after
    replay = apply_cdc_batch(state, events)
    assert replay.stats["duplicates_skipped"] == len(events)


def test_diff_snapshots_rejects_unkeyable_or_duplicate_rows():
    with pytest.raises(ValueError, match="missing merge key"):
        diff_snapshots("patient", [{"gender": "female"}], [])
    with pytest.raises(ValueError, match="duplicates key"):
        diff_snapshots("patient", [{"patient_id": "p1"},
                                   {"patient_id": "p1"}], [])
    with pytest.raises(ValueError, match="unknown entity"):
        diff_snapshots("ward", [], [])


def test_merge_sql_mirrors_apply_semantics():
    sql = merge_sql(
        "condition",
        target_table="healthcare.silver.dim_condition",
        staging_table="healthcare.bronze.stg_condition_cdc",
        columns=["patient_id", "icd10_code", "clinical_status"])
    assert "ON t.patient_id = s.patient_id AND t.icd10_code = s.icd10_code" in sql
    assert sql.count("s._cdc_sequence > t._cdc_sequence") == 2
    assert "t._cdc_deleted = true" in sql   # delete -> tombstone
    assert "t._cdc_deleted = false" in sql  # upsert clears tombstone
    assert "WHEN NOT MATCHED AND s._cdc_op = 'delete'" in sql
    # Key columns are matched on, never updated.
    assert "t.patient_id = s.patient_id" in sql.split("WHEN MATCHED")[0]
    assert "UPDATE SET\n        t.clinical_status" in sql


def test_merge_sql_validates_identifiers():
    base = {"target_table": "healthcare.silver.dim_patient",
            "staging_table": "stg_patient_cdc",
            "columns": ["patient_id", "gender"]}
    with pytest.raises(ValueError, match="invalid table identifier"):
        merge_sql("patient", **{**base, "target_table": "x; DROP TABLE y"})
    with pytest.raises(ValueError, match="invalid column list"):
        merge_sql("patient", **{**base, "columns": ["patient_id", "a b"]})
    with pytest.raises(ValueError, match="missing merge key"):
        merge_sql("patient", **{**base, "columns": ["gender"]})
    with pytest.raises(ValueError, match="unknown entity"):
        merge_sql("ward", **base)
