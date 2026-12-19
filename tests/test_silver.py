from healthcare_de.bronze import ingest_fhir_bundle, ingest_hl7_messages
from healthcare_de.silver import conform_patients, dedupe_bronze
from healthcare_de.synthetic import generate_patients

T1 = "2026-12-01T00:00:00+00:00"
T2 = "2026-12-08T00:00:00+00:00"
T3 = "2026-12-15T00:00:00+00:00"


def _patient(patient_id="pat-1", given="Priya", family="Sharma",
             birth="1990-04-12", gender="female"):
    return {
        "resourceType": "Patient",
        "id": patient_id,
        "name": [{"given": [given], "family": family}],
        "birthDate": birth,
        "gender": gender,
    }


def _land(resources, ingested_at, batch="b1"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": r} for r in resources]}
    return ingest_fhir_bundle(
        bundle, source_system="fhir-api", batch_id=batch,
        ingested_at=ingested_at,
    )


ADT_A08 = "\r".join([
    "MSH|^~\\&|EPIC|GENERAL_HOSP|LAKEHOUSE|ANALYTICS|20261215083000||"
    "ADT^A08|MSG00099|P|2.5.1",
    "EVN|A08|20261215083000",
    "PID|1||pat-1^^^MRN||Sharma-Kaur^Priya||19900412|F",
])


def test_replayed_bronze_batch_dedupes_to_earliest_landing():
    records = _land([_patient()], T2) + _land([_patient()], T1, batch="b0")
    deduped, removed = dedupe_bronze(records)
    assert removed == 1
    assert len(deduped) == 1
    assert deduped[0]["ingested_at"] == T1


def test_scd2_opens_new_row_on_tracked_change_and_closes_old():
    records = (
        _land([_patient()], T1)
        + _land([_patient()], T2, batch="b2")  # unchanged: no new row
        + _land([_patient(family="Sharma-Kaur")], T3, batch="b3")
    )
    result = conform_patients(records)

    assert result.reconciles()
    assert result.stats["dim_patient_rows"] == 2
    assert result.stats["current_patients"] == 1
    first, second = result.dim_patient
    assert (first.family_name, first.effective_from, first.effective_to) == (
        "Sharma", T1, T3)
    assert first.is_current is False
    assert (second.family_name, second.effective_from, second.effective_to) == (
        "Sharma-Kaur", T3, None)
    assert second.is_current is True
    assert first.patient_key != second.patient_key


def test_hl7_adt_update_feeds_the_same_scd2_dimension():
    records = _land([_patient()], T1) + ingest_hl7_messages(
        [ADT_A08], source_system="adt-feed", batch_id="adt-1", ingested_at=T3,
    )
    result = conform_patients(records)

    assert result.reconciles()
    assert result.quarantine == []
    current = [row for row in result.dim_patient if row.is_current]
    assert len(current) == 1
    assert current[0].family_name == "Sharma-Kaur"
    assert current[0].birth_date == "1990-04-12"  # HL7 YYYYMMDD normalised
    assert current[0].gender == "female"           # HL7 F normalised
    assert current[0].source_system == "adt-feed"


def test_invalid_records_quarantine_with_reasons_not_dropped():
    bad = [
        _patient("pat-bad-date", birth="12/04/1990"),
        _patient("pat-future", birth="2999-01-01"),
        _patient("pat-no-name", given="", family=""),
        _patient("pat-gender", gender="X"),
        {"resourceType": "Encounter", "id": "enc-1", "status": "finished"},
    ]
    result = conform_patients(_land([_patient()] + bad, T1))

    assert result.reconciles()
    assert result.stats["quarantined"] == 5
    assert result.stats["current_patients"] == 1
    reasons = {q.natural_key: q.reason for q in result.quarantine}
    assert reasons == {
        "pat-bad-date": "invalid_birth_date",
        "pat-future": "birth_date_after_ingestion",
        "pat-no-name": "missing_patient_name",
        "pat-gender": "invalid_gender",
        "enc-1": "unsupported_record_type:Encounter",
    }
    # Quarantine keeps lineage back to the bronze landing.
    assert all(q.batch_id == "b1" and q.payload_hash for q in result.quarantine)


def test_synthetic_patients_conform_one_current_row_each():
    patients = generate_patients(25, seed=11)
    records = _land([p.to_fhir() for p in patients], T1)
    # Replay the whole batch a week later: still one row per patient.
    records += _land([p.to_fhir() for p in patients], T2, batch="b2")

    result = conform_patients(records)
    assert result.reconciles()
    assert result.stats["duplicates_removed"] == 25
    assert result.stats["dim_patient_rows"] == 25
    assert result.stats["current_patients"] == 25
    assert result.quarantine == []
