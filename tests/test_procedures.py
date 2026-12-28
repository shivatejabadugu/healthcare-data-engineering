"""FHIR Procedure: generator fields + silver conformance."""

import copy
from datetime import date

from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.procedures import (
    VALID_CATEGORIES,
    conform_procedures,
    procedure_volume_by_month,
    top_procedures,
)
from healthcare_de.synthetic import (
    PROCEDURE_CATALOG,
    generate_encounters,
    generate_patients,
    generate_procedures,
)

_CATALOG = {code: (category, classes)
            for code, _display, category, classes in PROCEDURE_CATALOG}


def _bronze(procedures, ingested_at="2026-01-15T00:00:00+00:00",
            batch_id="b1"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": p} for p in procedures]}
    return ingest_fhir_bundle(bundle, source_system="ehr-a",
                              batch_id=batch_id, ingested_at=ingested_at)


def _generated(patient_count=100):
    patients = generate_patients(patient_count)
    encounters = generate_encounters(patients)
    return encounters, generate_procedures(encounters)


def _one_completed():
    _encounters, procedures = _generated(50)
    return next(p for p in procedures if p["status"] == "completed")


def test_generated_procedures_hang_off_encounters_deterministically():
    encounters, procedures = _generated()
    assert procedures == generate_procedures(encounters)
    assert procedures  # 0-3 per encounter over 100 patients is never empty
    by_id = {e["id"]: e for e in encounters}
    seen_per_encounter = {}
    for proc in procedures:
        encounter = by_id[proc["encounter"]["reference"].split("/", 1)[1]]
        assert proc["subject"] == encounter["subject"]
        assert proc["location"] == encounter["location"][0]["location"]
        assert proc["reasonCode"][0]["coding"][0]["code"] == \
            encounter["reasonCode"][0]["coding"][0]["code"]
        code = proc["code"]["coding"][0]["code"]
        category, classes = _CATALOG[code]
        assert proc["category"]["coding"][0]["code"] == category
        assert category in VALID_CATEGORIES
        # Catalog class restrictions hold: no knee arthroplasty in clinic.
        assert encounter["class"]["code"] in classes
        codes = seen_per_encounter.setdefault(encounter["id"], [])
        assert code not in codes  # no CPT repeats within one encounter
        codes.append(code)
        assert len(codes) <= 3
        if proc["status"] == "not-done":
            assert "performedPeriod" not in proc
            assert proc["statusReason"]["text"]
        else:
            performed = date.fromisoformat(proc["performedPeriod"]["start"])
            assert date.fromisoformat(encounter["period"]["start"]) \
                <= performed \
                <= date.fromisoformat(encounter["period"]["end"])


def test_conform_reconciles_and_counts_completed_only():
    _encounters, procedures = _generated()
    result = conform_procedures(_bronze(procedures))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    assert result.stats["fact_procedure_rows"] == len(procedures)
    completed = [p for p in procedures if p["status"] == "completed"]
    assert result.stats["completed_procedures"] == len(completed)
    assert (result.stats["surgical_procedures"]
            + result.stats["diagnostic_procedures"]
            + result.stats["therapeutic_procedures"]) == len(completed)
    assert (result.stats["completed_procedures"]
            + result.stats["not_done_procedures"]
            + result.stats["in_progress_procedures"]) == len(procedures)
    for row in result.fact_procedure:
        assert row.encounter_id and row.patient_id and row.location_id
        assert row.reason_icd10_code
        if row.status == "not-done":
            assert row.performed_start == ""
        else:
            assert row.performed_start <= row.performed_end


def test_latest_version_wins_per_procedure():
    procedure = _one_completed()
    in_progress = copy.deepcopy(procedure)
    in_progress["status"] = "in-progress"
    records = (_bronze([in_progress], "2026-01-10T00:00:00+00:00", "b1")
               + _bronze([procedure], "2026-01-15T00:00:00+00:00", "b2"))
    result = conform_procedures(records)
    assert result.reconciles()
    assert result.stats["superseded_observations"] == 1
    assert len(result.fact_procedure) == 1
    assert result.fact_procedure[0].status == "completed"


def test_exact_replay_dedupes():
    procedure = _one_completed()
    result = conform_procedures(
        _bronze([procedure], "2026-01-10T00:00:00+00:00", "b1")
        + _bronze([procedure], "2026-01-15T00:00:00+00:00", "b2"))
    assert result.reconciles()
    assert result.stats["duplicates_removed"] == 1
    assert len(result.fact_procedure) == 1


def test_invalid_procedures_quarantine_with_reasons():
    base = _one_completed()
    cases = []

    def variant(proc_id, mutate):
        proc = copy.deepcopy(base)
        proc["id"] = proc_id
        mutate(proc)
        cases.append(proc)

    variant("p1", lambda p: p.update(status="bogus"))
    variant("p2", lambda p: p.pop("encounter"))
    variant("p3", lambda p: p.update(
        category={"coding": [{"code": "cosmetic"}]}))
    variant("p4", lambda p: p["code"]["coding"][0].update(code="ABC"))
    variant("p5", lambda p: p.pop("performedPeriod"))
    variant("p6", lambda p: p.update(performedPeriod={
        "start": "2027-06-01", "end": "2027-06-01"}))
    variant("p7", lambda p: p.update(performedPeriod={
        "start": "2025-06-02", "end": "2025-06-01"}))
    variant("p8", lambda p: p.update(reasonCode=[{
        "coding": [{"code": "not-a-code"}], "text": "x"}]))
    variant("p9", lambda p: p.update(performedPeriod={
        "start": "not-a-date", "end": "2025-06-01"}))
    result = conform_procedures(_bronze(cases))
    assert result.reconciles()
    assert result.fact_procedure == []
    assert {q.reason.split(":")[0] for q in result.quarantine} == {
        "invalid_procedure_status",
        "missing_encounter_reference",
        "invalid_procedure_category",
        "invalid_cpt_code",
        "missing_performed_period",
        "performed_after_ingestion",
        "performed_end_before_start",
        "invalid_reason_icd10_code",
        "invalid_performed_period",
    }


def test_volume_and_top_procedures_count_completed_only():
    _encounters, procedures = _generated()
    result = conform_procedures(_bronze(procedures))
    completed = result.stats["completed_procedures"]

    volume = procedure_volume_by_month(result.fact_procedure)
    assert [v["service_month"] for v in volume] == sorted(
        v["service_month"] for v in volume)
    assert sum(v["total"] for v in volume) == completed
    for bucket in volume:
        assert (bucket["surgical"] + bucket["diagnostic"]
                + bucket["therapeutic"]) == bucket["total"]
        assert 0 < bucket["distinct_patients"] <= bucket["total"]
        assert 0 < bucket["distinct_encounters"] <= bucket["total"]

    top = top_procedures(result.fact_procedure, limit=100)
    assert sum(t["procedures"] for t in top) == completed
    assert abs(sum(t["share_pct"] for t in top) - 100.0) < 0.1
    assert top == sorted(top, key=lambda t: (-t["procedures"], t["cpt_code"]))
    for entry in top:
        assert entry["category"] == _CATALOG[entry["cpt_code"]][0]
        assert 0 < entry["distinct_patients"] <= entry["procedures"]
    assert len(top_procedures(result.fact_procedure)) <= 10
