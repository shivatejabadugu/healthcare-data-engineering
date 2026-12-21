from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.medications import (
    active_medications,
    conform_medication_requests,
)
from healthcare_de.observations import (
    conform_observations,
    interpret,
    latest_observations,
)
from healthcare_de.synthetic import (
    generate_medication_requests,
    generate_observations,
    generate_patients,
)


def _bronze(resources, ingested_at="2026-01-15T00:00:00+00:00"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": r} for r in resources]}
    return ingest_fhir_bundle(bundle, source_system="ehr-a",
                              batch_id="b1", ingested_at=ingested_at)


def test_generated_observations_and_medications_are_deterministic():
    patients = generate_patients(50)
    assert generate_observations(patients) == generate_observations(patients)
    meds = generate_medication_requests(patients)
    assert meds == generate_medication_requests(patients)
    seen = set()
    for med in meds:  # one current order per (patient, drug)
        key = (med["subject"]["reference"],
               med["medicationCodeableConcept"]["coding"][0]["code"])
        assert key not in seen
        seen.add(key)


def test_conform_observations_reconciles_and_flags_abnormal():
    patients = generate_patients(50)
    result = conform_observations(_bronze(generate_observations(patients)))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    assert result.stats["abnormal_rows"] > 0  # catalog spans abnormal range
    for row in result.fact_observation:
        assert row.interpretation == interpret(row.loinc_code, row.value)
    assert interpret("4548-4", 8.1) == "high"
    assert interpret("4548-4", 5.0) == "normal"
    assert interpret("9999-9", 1.0) == "unknown"


def test_observation_unit_mismatch_and_bad_status_quarantine():
    patients = generate_patients(1)
    base = {
        "resourceType": "Observation", "id": "obs-x", "status": "final",
        "code": {"coding": [{"code": "2345-7", "display": "Glucose"}]},
        "subject": {"reference": f"Patient/{patients[0].patient_id}"},
        "effectiveDateTime": "2025-06-01",
        "valueQuantity": {"value": 5.5, "code": "mmol/L"},
    }
    preliminary = {**base, "id": "obs-y", "status": "preliminary",
                   "valueQuantity": {"value": 110, "code": "mg/dL"}}
    result = conform_observations(_bronze([base, preliminary]))
    assert result.reconciles()
    assert {q.reason for q in result.quarantine} == {
        "unexpected_unit", "invalid_status"}


def test_latest_observation_per_patient_and_code():
    patients = generate_patients(1)
    pid = patients[0].patient_id

    def obs(obs_id, effective, value):
        return {
            "resourceType": "Observation", "id": obs_id, "status": "final",
            "code": {"coding": [{"code": "4548-4", "display": "HbA1c"}]},
            "subject": {"reference": f"Patient/{pid}"},
            "effectiveDateTime": effective,
            "valueQuantity": {"value": value, "code": "%"},
        }

    result = conform_observations(_bronze([
        obs("obs-1", "2025-03-01", 8.4), obs("obs-2", "2025-09-01", 7.2)]))
    latest = latest_observations(result.fact_observation)
    assert len(latest) == 1 and latest[0].value == 7.2


def test_conform_medications_latest_status_wins_and_polypharmacy():
    patients = generate_patients(100)
    result = conform_medication_requests(
        _bronze(generate_medication_requests(patients)))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    active = active_medications(result.fact_medication)
    assert sum(len(m) for m in active.values()) == \
        result.stats["active_medication_rows"]
    assert result.stats["polypharmacy_patients"] == sum(
        1 for meds in active.values() if len(meds) >= 5)

    # A stopped re-send supersedes the active order for the same drug.
    pid = patients[0].patient_id
    order = {
        "resourceType": "MedicationRequest", "id": "med-x", "status": "active",
        "intent": "order",
        "medicationCodeableConcept": {"coding": [
            {"code": "860975", "display": "metformin 500 MG"}]},
        "subject": {"reference": f"Patient/{pid}"},
        "authoredOn": "2025-06-01",
        "dosageInstruction": [{"text": "500 mg twice daily"}],
    }
    stopped = {**order, "status": "stopped"}
    records = (_bronze([order], "2026-01-10T00:00:00+00:00")
               + _bronze([stopped], "2026-01-15T00:00:00+00:00"))
    collapsed = conform_medication_requests(records)
    assert collapsed.reconciles()
    assert collapsed.stats["superseded_observations"] == 1
    assert collapsed.fact_medication[0].status == "stopped"
    assert active_medications(collapsed.fact_medication) == {}
