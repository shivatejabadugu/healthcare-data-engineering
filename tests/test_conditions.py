from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.conditions import (
    condition_prevalence,
    conform_conditions,
    is_chronic,
)
from healthcare_de.synthetic import generate_conditions, generate_patients


def _bronze(conditions, ingested_at="2026-01-15T00:00:00+00:00"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": c} for c in conditions]}
    return ingest_fhir_bundle(bundle, source_system="ehr-a",
                              batch_id="b1", ingested_at=ingested_at)


def test_generated_conditions_are_deterministic_and_referencable():
    patients = generate_patients(50)
    first = generate_conditions(patients)
    assert first == generate_conditions(patients)
    ids = {p.patient_id for p in patients}
    seen = set()
    for cond in first:
        patient_id = cond["subject"]["reference"].split("/")[1]
        assert patient_id in ids
        code = cond["code"]["coding"][0]["code"]
        assert (patient_id, code) not in seen  # one row per diagnosis
        seen.add((patient_id, code))


def test_conform_reconciles_and_classifies_chronic():
    patients = generate_patients(50)
    result = conform_conditions(_bronze(generate_conditions(patients)))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    for row in result.fact_condition:
        assert row.is_chronic == is_chronic(row.icd10_code)
    assert is_chronic("E11.9") and not is_chronic("J06.9")


def test_latest_status_wins_per_diagnosis():
    patients = generate_patients(1)
    condition = generate_conditions(patients)[0] if generate_conditions(patients) else None
    if condition is None:  # patient drew zero conditions; build one by hand
        condition = {
            "resourceType": "Condition", "id": "cond-x",
            "clinicalStatus": {"coding": [{"code": "active"}]},
            "code": {"coding": [{"code": "J06.9", "display": "URI"}]},
            "subject": {"reference": f"Patient/{patients[0].patient_id}"},
            "onsetDateTime": "2025-06-01",
        }
    resolved = {**condition,
                "clinicalStatus": {"coding": [{"code": "resolved"}]}}
    records = (_bronze([condition], "2026-01-10T00:00:00+00:00")
               + _bronze([resolved], "2026-01-15T00:00:00+00:00"))
    result = conform_conditions(records)
    assert result.reconciles()
    assert result.stats["superseded_observations"] == 1
    assert len(result.fact_condition) == 1
    assert result.fact_condition[0].clinical_status == "resolved"


def test_invalid_conditions_quarantine_with_reasons():
    bad = [
        {"resourceType": "Condition", "id": "c1",
         "clinicalStatus": {"coding": [{"code": "active"}]},
         "code": {"coding": [{"code": "not-a-code"}]},
         "subject": {"reference": "Patient/pat-1"},
         "onsetDateTime": "2025-01-01"},
        {"resourceType": "Condition", "id": "c2",
         "clinicalStatus": {"coding": [{"code": "active"}]},
         "code": {"coding": [{"code": "I10"}]},
         "subject": {"reference": "Group/g1"},
         "onsetDateTime": "2025-01-01"},
        {"resourceType": "Condition", "id": "c3",
         "clinicalStatus": {"coding": [{"code": "active"}]},
         "code": {"coding": [{"code": "I10"}]},
         "subject": {"reference": "Patient/pat-1"},
         "onsetDateTime": "2027-01-01"},  # after ingestion
    ]
    result = conform_conditions(_bronze(bad))
    assert result.reconciles()
    assert result.fact_condition == []
    assert {q.reason for q in result.quarantine} == {
        "invalid_icd10_code", "missing_patient_reference",
        "onset_after_ingestion",
    }


def test_prevalence_counts_active_patients_only():
    patients = generate_patients(100)
    result = conform_conditions(_bronze(generate_conditions(patients)))
    prevalence = condition_prevalence(result.fact_condition, len(patients))
    assert prevalence == sorted(
        prevalence, key=lambda r: (-r["patients"], r["icd10_code"]))
    for row in prevalence:
        assert 0 < row["patients"] <= len(patients)
        assert row["prevalence_pct"] == round(
            100.0 * row["patients"] / len(patients), 2)
