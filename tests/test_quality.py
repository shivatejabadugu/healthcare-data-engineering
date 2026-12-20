import json
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal

from healthcare_de.bronze import ingest_fhir_bundle, ingest_hl7_messages
from healthcare_de.gold import conform_facts
from healthcare_de.quality import (
    build_reconciliation,
    check_gold_tieouts,
    check_referential_integrity,
    check_scd2_integrity,
)
from healthcare_de.silver import conform_patients
from healthcare_de.synthetic import generate_claims, generate_encounters, generate_patients

INGESTED = "2026-01-15T00:00:00+00:00"
AS_OF = datetime(2026, 1, 15, 12, tzinfo=timezone.utc)


def _bundle(resources):
    return {
        "resourceType": "Bundle",
        "entry": [{"resource": resource} for resource in resources],
    }


def _records(patient_count=40, seed=42):
    patients = generate_patients(patient_count, seed=seed)
    encounters = generate_encounters(patients, seed=seed)
    claims = generate_claims(encounters, seed=seed)
    records = ingest_fhir_bundle(
        _bundle([p.to_fhir() for p in patients] + encounters + claims),
        source_system="synthetic-ehr",
        batch_id="batch-1",
        ingested_at=INGESTED,
    )
    return patients, encounters, claims, records


def _check(report, name):
    return next(check for check in report.checks if check.name == name)


def test_clean_pipeline_passes_every_check():
    patients, encounters, claims, records = _records()
    report = build_reconciliation(records, as_of=AS_OF)

    assert report.passed
    assert report.warnings == []
    assert {check.status for check in report.checks} == {"pass"}
    assert report.bronze_by_type == {
        "Patient": len(patients),
        "Encounter": len(encounters),
        "Claim": len(claims),
    }
    assert report.totals["bronze_records"] == len(records)
    assert report.totals["quarantined"] == 0
    assert report.totals["current_patients"] == len(patients)
    assert report.quarantine_by_reason == {}


def test_replays_and_bad_records_still_account_for_every_bronze_row():
    _, _, _, records = _records(patient_count=5)
    bad_patient = {
        "resourceType": "Patient", "id": "pat-bad",
        "name": [{"given": ["Bad"], "family": "Date"}],
        "birthDate": "not-a-date", "gender": "female",
    }
    bad_records = ingest_fhir_bundle(
        _bundle([bad_patient]),
        source_system="synthetic-ehr", batch_id="batch-2", ingested_at=INGESTED,
    )
    # Full replay of batch-1 plus one invalid patient.
    report = build_reconciliation(records + records + bad_records, as_of=AS_OF)

    assert _check(report, "bronze_accounting").status == "pass"
    assert _check(report, "silver_accounting").status == "pass"
    assert _check(report, "fact_accounting").status == "pass"
    assert report.totals["duplicates_removed"] == len(records)
    assert report.totals["quarantined"] == 1
    assert report.quarantine_by_reason == {"invalid_birth_date": 1}
    # 1 quarantined of 2x records + 1 stays under the 5% warn threshold
    # only if the batch is large enough; the verdict must match the rate.
    rate = 1 / (2 * len(records) + 1)
    expected = "warn" if rate > 0.05 else "pass"
    assert _check(report, "quarantine_rate").status == expected


def test_unsupported_record_type_fails_bronze_accounting():
    _, _, _, records = _records(patient_count=3)
    observation = {
        "resourceType": "Observation", "id": "obs-1", "status": "final",
        "subject": {"reference": "Patient/pat-1"},
    }
    extra = ingest_fhir_bundle(
        _bundle([observation]),
        source_system="synthetic-ehr", batch_id="batch-2", ingested_at=INGESTED,
    )
    report = build_reconciliation(records + extra, as_of=AS_OF)

    assert not report.passed
    accounting = _check(report, "bronze_accounting")
    assert accounting.status == "fail"
    assert accounting.metrics["unsupported_records"] == 1
    assert report.bronze_by_type["Observation"] == 1


def test_orphan_facts_fail_referential_integrity_but_cost_still_ties_out():
    patients, _, _, records = _records(patient_count=5)
    orphan_encounter = {
        "resourceType": "Encounter", "id": "enc-orphan", "status": "finished",
        "class": {"code": "IMP"},
        "subject": {"reference": "Patient/pat-ghost"},
        "period": {"start": "2025-03-01", "end": "2025-03-03"},
        "reasonCode": [{"text": "I50.9 Heart failure"}],
    }
    orphan_claim = {
        "resourceType": "Claim", "id": "clm-orphan", "status": "active",
        "patient": {"reference": "Patient/pat-ghost"},
        "billablePeriod": {"start": "2025-03-01", "end": "2025-03-03"},
        "item": [{"encounter": [{"reference": "Encounter/enc-missing"}]}],
        "total": {"value": 1234.56, "currency": "USD"},
    }
    extra = ingest_fhir_bundle(
        _bundle([orphan_encounter, orphan_claim]),
        source_system="synthetic-ehr", batch_id="batch-2", ingested_at=INGESTED,
    )
    report = build_reconciliation(records + extra, as_of=AS_OF)

    assert not report.passed
    integrity = _check(report, "referential_integrity")
    assert integrity.status == "fail"
    assert integrity.metrics == {
        "orphan_encounters": 1,
        "orphan_claims": 1,
        "dangling_claim_encounters": 1,
    }
    # Gold excludes the orphan by design; the tie-out proves the
    # excluded 1234.56 is exactly the gap, not a silent loss.
    tieout = _check(report, "claim_cost_tieout")
    assert tieout.status == "pass"
    assert tieout.metrics["orphan_claim_cost"] == Decimal("1234.56")
    assert _check(report, "patient_360_coverage").metrics["patient_360_rows"] == 5
    assert len(patients) == 5


def test_freshness_sla_pass_warn_and_fail():
    _, _, _, records = _records(patient_count=3)

    fresh = build_reconciliation(records, as_of=AS_OF, freshness_sla_hours=24)
    assert _check(fresh, "freshness").status == "pass"
    assert _check(fresh, "freshness").metrics["age_hours"] == 12.0

    stale = build_reconciliation(
        records,
        as_of=datetime(2026, 1, 20, tzinfo=timezone.utc),
        freshness_sla_hours=24,
    )
    assert _check(stale, "freshness").status == "fail"
    assert not stale.passed

    unevaluated = build_reconciliation(records)
    assert _check(unevaluated, "freshness").status == "warn"
    assert unevaluated.passed  # warnings surface without failing the run


def test_hl7_patients_route_to_silver_accounting():
    message = (
        "MSH|^~\\&|EHR|HOSP|LAKE|HOSP|20260115000000||ADT^A01|MSG1|P|2.5\r"
        "EVN|A01|20260115000000\r"
        "PID|1||pat-hl7^^^HOSP^MR||Doe^Jane||19800101|F\r"
        "PV1|1|I\r"
    )
    records = ingest_hl7_messages(
        [message], source_system="adt-feed", batch_id="batch-hl7",
        ingested_at=INGESTED,
    )
    report = build_reconciliation(records, as_of=AS_OF)

    assert report.passed
    assert report.bronze_by_type == {"HL7:ADT^A01": 1}
    assert report.totals["current_patients"] == 1
    assert _check(report, "silver_accounting").status == "pass"


def test_scd2_integrity_catches_tampered_dimension():
    _, _, _, records = _records(patient_count=3)
    silver = conform_patients([r for r in records if r.record_type == "Patient"])
    assert check_scd2_integrity(silver.dim_patient).status == "pass"

    duplicated_current = silver.dim_patient + [silver.dim_patient[0]]
    check = check_scd2_integrity(duplicated_current)
    assert check.status == "fail"
    assert check.metrics["problems"] >= 1

    closed_current = [
        replace(silver.dim_patient[0], effective_to=INGESTED),
        *silver.dim_patient[1:],
    ]
    assert check_scd2_integrity(closed_current).status == "fail"


def test_gold_tieouts_and_referential_integrity_units():
    _, _, _, records = _records(patient_count=10)
    silver = conform_patients([r for r in records if r.record_type == "Patient"])
    facts = conform_facts(records)

    integrity = check_referential_integrity(
        silver.dim_patient, facts.encounters, facts.claims
    )
    assert integrity.status == "pass"

    checks = {c.name: c for c in check_gold_tieouts(
        silver.dim_patient, facts.encounters, facts.claims
    )}
    assert checks["patient_360_coverage"].status == "pass"
    assert checks["claim_cost_tieout"].status == "pass"
    assert checks["pmpm_tieout"].status == "pass"
    assert checks["readmission_window"].status == "pass"
    claim_total = sum((c.total for c in facts.claims), Decimal("0.00"))
    assert checks["claim_cost_tieout"].metrics["claim_fact_cost"] == claim_total


def test_report_renders_json_markdown_and_files(tmp_path):
    _, _, _, records = _records(patient_count=5)
    report = build_reconciliation(records, as_of=AS_OF)

    payload = json.loads(report.to_json())
    assert payload["passed"] is True
    # Money serialises as a string, never a float.
    assert isinstance(payload["totals"]["claim_fact_cost"], str)
    assert {c["name"] for c in payload["checks"]} == {
        "bronze_accounting", "silver_accounting", "fact_accounting",
        "quarantine_rate", "scd2_integrity", "referential_integrity",
        "patient_360_coverage", "claim_cost_tieout", "pmpm_tieout",
        "readmission_window", "freshness",
    }

    markdown = report.to_markdown()
    assert "Overall: PASS" in markdown
    assert "| Patient | 5 |" in markdown

    json_path, md_path = report.write(tmp_path / "quality")
    assert json.loads(json_path.read_text())["passed"] is True
    assert md_path.read_text() == markdown
