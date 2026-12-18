import pytest

from healthcare_de.bronze import (
    ingest_fhir_bundle,
    ingest_hl7_messages,
    parse_hl7_adt,
    payload_hash,
    read_bronze_ndjson,
    write_bronze_ndjson,
)
from healthcare_de.synthetic import generate_encounters, generate_patients

INGESTED_AT = "2026-12-18T00:00:00+00:00"

def _pv1() -> str:
    fields = ["PV1"] + [""] * 44
    fields[1] = "1"                    # PV1-1 set id
    fields[2] = "I"                    # PV1-2 patient class (inpatient)
    fields[3] = "WARD4^101^1"          # PV1-3 assigned location
    fields[7] = "DOC77^Rao^Anil"       # PV1-7 attending doctor
    fields[19] = "VIS9001"             # PV1-19 visit number
    fields[44] = "20261218081500"      # PV1-44 admit date/time
    return "|".join(fields)


ADT_A01 = "\r".join([
    "MSH|^~\\&|EPIC|GENERAL_HOSP|LAKEHOUSE|ANALYTICS|20261218083000||"
    "ADT^A01|MSG00001|P|2.5.1",
    "EVN|A01|20261218083000",
    "PID|1||pat-abc123^^^MRN||Sharma^Priya||19900412|F",
    _pv1(),
])


def _bundle():
    patients = generate_patients(3, seed=7)
    resources = [p.to_fhir() for p in patients] + generate_encounters(patients, seed=7)
    return {"resourceType": "Bundle", "type": "collection",
            "entry": [{"resource": r} for r in resources]}, resources


def test_fhir_bundle_lands_every_resource_with_metadata():
    bundle, resources = _bundle()
    records = ingest_fhir_bundle(
        bundle, source_system="fhir-api", batch_id="2026-12-18",
        ingested_at=INGESTED_AT,
    )
    assert len(records) == len(resources)
    assert {r.record_type for r in records} == {"Patient", "Encounter"}
    for record in records:
        assert record.batch_id == "2026-12-18"
        assert record.source_system == "fhir-api"
        assert record.ingested_at == INGESTED_AT
        assert record.natural_key == record.payload["id"]
        assert record.payload_hash == payload_hash(record.payload)


def test_fhir_bundle_replay_is_idempotent_within_batch():
    bundle, resources = _bundle()
    doubled = {"resourceType": "Bundle",
               "entry": bundle["entry"] + bundle["entry"]}
    records = ingest_fhir_bundle(
        doubled, source_system="fhir-api", batch_id="b1", ingested_at=INGESTED_AT,
    )
    assert len(records) == len(resources)


@pytest.mark.parametrize("bundle", [
    {"resourceType": "Patient", "entry": []},
    {"resourceType": "Bundle"},
    {"resourceType": "Bundle", "entry": [{"resource": {"resourceType": "Patient"}}]},
    {"resourceType": "Bundle", "entry": [{}]},
])
def test_malformed_fhir_bundle_raises(bundle):
    with pytest.raises(ValueError):
        ingest_fhir_bundle(bundle, source_system="s", batch_id="b")


def test_parse_hl7_adt_extracts_header_patient_and_visit():
    parsed = parse_hl7_adt(ADT_A01)
    assert parsed["message_type"] == "ADT^A01"
    assert parsed["event_type"] == "A01"
    assert parsed["control_id"] == "MSG00001"
    assert parsed["patient_id"] == "pat-abc123"
    assert parsed["patient_family_name"] == "Sharma"
    assert parsed["patient_given_name"] == "Priya"
    assert parsed["birth_date"] == "19900412"
    assert parsed["sex"] == "F"
    assert parsed["visit_number"] == "VIS9001"
    assert parsed["patient_class"] == "I"
    assert parsed["admit_datetime"] == "20261218081500"


def test_hl7_ingestion_keys_on_control_id_and_dedupes_replay():
    records = ingest_hl7_messages(
        [ADT_A01, ADT_A01], source_system="adt-feed", batch_id="b1",
        ingested_at=INGESTED_AT,
    )
    assert len(records) == 1
    assert records[0].record_type == "HL7:ADT^A01"
    assert records[0].natural_key == "MSG00001"
    assert records[0].payload == ADT_A01  # raw message preserved


def test_hl7_control_id_reused_with_different_content_raises():
    changed = ADT_A01.replace("Sharma^Priya", "Sharma^Meera")
    with pytest.raises(ValueError, match="different content"):
        ingest_hl7_messages([ADT_A01, changed], source_system="s", batch_id="b")


@pytest.mark.parametrize("message", [
    "PID|1||pat-1||Sharma^Priya||19900412|F",                       # no MSH
    ADT_A01.replace("ADT^A01", "ORM^O01"),                          # not ADT
    ADT_A01.split("\rPV1")[0].replace("\rPID|1||pat-abc123^^^MRN||Sharma^Priya||19900412|F", ""),  # no PID
])
def test_malformed_hl7_raises(message):
    with pytest.raises(ValueError):
        parse_hl7_adt(message)


def test_bronze_ndjson_round_trip_is_append_only(tmp_path):
    bundle, _ = _bundle()
    records = ingest_fhir_bundle(
        bundle, source_system="fhir-api", batch_id="b1", ingested_at=INGESTED_AT,
    )
    path = tmp_path / "bronze" / "2026-12-18.ndjson"
    assert write_bronze_ndjson(records, path) == len(records)
    assert write_bronze_ndjson(records[:1], path) == 1  # appends, never rewrites
    rows = read_bronze_ndjson(path)
    assert len(rows) == len(records) + 1
    assert rows[0]["payload"]["resourceType"] == "Patient"
    assert rows[0]["payload_hash"] == records[0].payload_hash
