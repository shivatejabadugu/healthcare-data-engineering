"""Expanded FHIR Encounter: generator fields + silver conformance."""

import copy

from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.encounters import (
    VALID_ADMIT_SOURCES,
    VALID_DISCHARGE_DISPOSITIONS,
    VALID_PRIORITIES,
    conform_encounters,
    discharge_disposition_mix,
    encounter_volume_by_month,
)
from healthcare_de.synthetic import generate_encounters, generate_patients


def _bronze(encounters, ingested_at="2026-01-15T00:00:00+00:00",
            batch_id="b1"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": e} for e in encounters]}
    return ingest_fhir_bundle(bundle, source_system="ehr-a",
                              batch_id=batch_id, ingested_at=ingested_at)


def _one_inpatient():
    patients = generate_patients(50)
    return next(e for e in generate_encounters(patients)
                if e["class"]["code"] == "IMP")


def test_generated_encounters_carry_expanded_fields_deterministically():
    patients = generate_patients(50)
    first = generate_encounters(patients)
    assert first == generate_encounters(patients)
    for enc in first:
        assert enc["type"][0]["coding"][0]["code"]
        assert enc["serviceType"]["coding"][0]["code"]
        priority = enc["priority"]["coding"][0]["code"]
        assert priority in VALID_PRIORITIES
        reason = enc["reasonCode"][0]
        assert reason["coding"][0]["code"] == reason["text"].split(" ")[0]
        assert enc["location"][0]["location"]["reference"].startswith(
            "Location/")
        assert enc["length"]["value"] >= 0
        if enc["class"]["code"] == "IMP":
            hosp = enc["hospitalization"]
            assert hosp["admitSource"]["coding"][0]["code"] \
                in VALID_ADMIT_SOURCES
            assert hosp["dischargeDisposition"]["coding"][0]["code"] \
                in VALID_DISCHARGE_DISPOSITIONS
            # Length agrees with the period readmissions measure from.
            from datetime import date
            stay = (date.fromisoformat(enc["period"]["end"])
                    - date.fromisoformat(enc["period"]["start"])).days
            assert enc["length"]["value"] == stay * 24
        else:
            assert "hospitalization" not in enc
            assert enc["period"]["start"] == enc["period"]["end"]


def test_conform_reconciles_and_derives_los():
    patients = generate_patients(50)
    encounters = generate_encounters(patients)
    result = conform_encounters(_bronze(encounters))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    assert result.stats["fact_encounter_rows"] == len(encounters)
    assert result.stats["finished_encounters"] == len(encounters)
    assert (result.stats["inpatient_encounters"]
            + result.stats["emergency_encounters"]
            + result.stats["ambulatory_encounters"]) == len(encounters)
    for row in result.fact_encounter:
        assert row.reason_icd10_code
        assert row.service_type and row.visit_type and row.location_id
        if row.is_inpatient:
            assert 1 <= row.length_of_stay_days <= 9
            assert row.discharge_disposition in VALID_DISCHARGE_DISPOSITIONS
            assert row.length_hours == row.length_of_stay_days * 24
        else:
            assert row.length_of_stay_days == 0
            assert row.discharge_disposition == ""
    assert 1 <= result.stats["avg_inpatient_length_of_stay_days"] <= 9


def test_latest_version_wins_per_encounter():
    encounter = _one_inpatient()
    in_progress = copy.deepcopy(encounter)
    in_progress["status"] = "in-progress"
    del in_progress["hospitalization"]["dischargeDisposition"]
    records = (_bronze([in_progress], "2026-01-10T00:00:00+00:00", "b1")
               + _bronze([encounter], "2026-01-15T00:00:00+00:00", "b2"))
    result = conform_encounters(records)
    assert result.reconciles()
    assert result.stats["superseded_observations"] == 1
    assert len(result.fact_encounter) == 1
    assert result.fact_encounter[0].status == "finished"
    assert result.fact_encounter[0].discharge_disposition


def test_exact_replay_dedupes():
    encounter = _one_inpatient()
    # Bronze dedupes within a bundle; a replay lands in a later batch.
    result = conform_encounters(
        _bronze([encounter], "2026-01-10T00:00:00+00:00", "b1")
        + _bronze([encounter], "2026-01-15T00:00:00+00:00", "b2"))
    assert result.reconciles()
    assert result.stats["duplicates_removed"] == 1
    assert len(result.fact_encounter) == 1


def test_invalid_encounters_quarantine_with_reasons():
    base = _one_inpatient()
    cases = []

    def variant(enc_id, mutate):
        enc = copy.deepcopy(base)
        enc["id"] = enc_id
        mutate(enc)
        cases.append(enc)

    variant("e1", lambda e: e.update(status="bogus"))
    variant("e2", lambda e: e["hospitalization"].pop("dischargeDisposition"))
    variant("e3", lambda e: e["hospitalization"].update(
        dischargeDisposition={"coding": [{"code": "moon"}]}))
    variant("e4", lambda e: e["hospitalization"].update(
        admitSource={"coding": [{"code": "teleport"}]}))
    variant("e5", lambda e: e.update(
        priority={"coding": [{"code": "whenever"}]}))
    variant("e6", lambda e: e.update(reasonCode=[{
        "coding": [{"code": "not-a-code"}], "text": "x"}]))
    variant("e7", lambda e: e.update(length={"value": -3, "unit": "h"}))
    variant("e8", lambda e: e["period"].update(start="2027-06-01",
                                                end="2027-06-02"))
    result = conform_encounters(_bronze(cases))
    assert result.reconciles()
    assert result.fact_encounter == []
    assert {q.reason.split(":")[0] for q in result.quarantine} == {
        "invalid_encounter_status",
        "missing_discharge_disposition",
        "invalid_discharge_disposition",
        "invalid_admit_source",
        "invalid_priority",
        "invalid_reason_icd10_code",
        "invalid_encounter_length",
        "encounter_start_after_ingestion",
    }


def test_legacy_text_only_reason_still_conforms():
    encounter = _one_inpatient()
    encounter["reasonCode"] = [{"text": encounter["reasonCode"][0]["text"]}]
    result = conform_encounters(_bronze([encounter]))
    assert result.stats["quarantined"] == 0
    assert result.fact_encounter[0].reason_icd10_code == ""
    assert result.fact_encounter[0].reason_text


def test_volume_and_disposition_aggregates_count_finished_only():
    patients = generate_patients(100)
    encounters = generate_encounters(patients)
    cancelled = copy.deepcopy(encounters[0])
    cancelled["id"] = "enc-cancelled"
    cancelled["status"] = "cancelled"
    result = conform_encounters(_bronze(encounters + [cancelled]))
    assert result.stats["cancelled_encounters"] == 1

    volume = encounter_volume_by_month(result.fact_encounter)
    assert [v["service_month"] for v in volume] == sorted(
        v["service_month"] for v in volume)
    assert sum(v["total"] for v in volume) == len(encounters)
    for v in volume:
        assert v["IMP"] + v["AMB"] + v["EMER"] == v["total"]
        assert 0 < v["distinct_patients"] <= v["total"]

    mix = discharge_disposition_mix(result.fact_encounter)
    inpatient = result.stats["inpatient_encounters"]
    assert sum(m["encounters"] for m in mix) == inpatient
    assert abs(sum(m["share_pct"] for m in mix) - 100.0) < 0.1
    assert mix == sorted(mix, key=lambda m: (
        -m["encounters"], m["discharge_disposition"]))
