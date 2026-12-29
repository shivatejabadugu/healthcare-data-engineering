"""Data contracts stay honest: every contract names the fields the
generator emits, the quarantine reasons the conformance code actually
returns, and the SLAs the quality gate actually enforces.

Contracts are documentation, but a contract that promises a field the
feed does not send, or omits a quarantine reason alerts depend on, is
a bug that ships. These tests pin contracts/ to the code. They parse
the YAML with plain text checks so the suite needs no YAML dependency;
when PyYAML happens to be installed the files are also parsed for real.
"""

import inspect
import re
from pathlib import Path

from healthcare_de import quality, streaming, synthetic

ROOT = Path(__file__).resolve().parent.parent
CONTRACTS = ROOT / "contracts"

EXPECTED = {
    "fhir-patient.yaml": "Patient",
    "fhir-encounter.yaml": "Encounter",
    "fhir-claim.yaml": "Claim",
    "fhir-condition.yaml": "Condition",
    "fhir-observation.yaml": "Observation",
    "fhir-medication-request.yaml": "MedicationRequest",
    "fhir-procedure.yaml": "Procedure",
    "fhir-diagnostic-report.yaml": "DiagnosticReport",
    "fhir-coverage.yaml": "Coverage",
    "fhir-practitioner.yaml": "Practitioner",
    "hl7-adt.yaml": "HL7:ADT",
}

# Quarantine reasons each conformance module returns, per contract.
# If code gains a reason, the contract (and this list) must gain it too.
REASONS = {
    "fhir-patient.yaml": [
        "missing_patient_id", "missing_patient_name", "invalid_birth_date",
        "birth_date_after_ingestion", "invalid_gender",
    ],
    "fhir-encounter.yaml": [
        "missing_patient_reference", "invalid_encounter_class",
        "invalid_encounter_period", "encounter_end_before_start",
        "invalid_encounter_status", "encounter_start_after_ingestion",
        "invalid_priority", "invalid_reason_icd10_code",
        "invalid_encounter_length", "invalid_admit_source",
        "invalid_discharge_disposition", "missing_discharge_disposition",
    ],
    "fhir-claim.yaml": [
        "missing_patient_reference", "invalid_billable_period",
        "invalid_claim_total", "negative_claim_total",
    ],
    "fhir-condition.yaml": [
        "missing_patient_reference", "invalid_icd10_code",
        "invalid_clinical_status", "invalid_onset_date",
        "onset_after_ingestion",
    ],
    "fhir-observation.yaml": [
        "missing_patient_reference", "invalid_loinc_code", "invalid_status",
        "missing_value", "missing_unit", "unexpected_unit",
        "invalid_effective_date", "effective_after_ingestion",
    ],
    "fhir-medication-request.yaml": [
        "missing_patient_reference", "invalid_rxnorm_code", "invalid_status",
        "invalid_authored_date", "authored_after_ingestion",
    ],
    "fhir-procedure.yaml": [
        "missing_patient_reference", "missing_encounter_reference",
        "invalid_procedure_status", "invalid_procedure_category",
        "invalid_cpt_code", "missing_performed_period",
        "invalid_performed_period", "performed_end_before_start",
        "performed_after_ingestion", "invalid_reason_icd10_code",
    ],
    "fhir-diagnostic-report.yaml": [
        "missing_patient_reference", "missing_encounter_reference",
        "invalid_report_status", "invalid_report_category",
        "invalid_loinc_code", "missing_effective_date",
        "invalid_effective_date", "effective_after_ingestion",
        "missing_issued_date", "invalid_issued_date",
        "issued_before_effective", "issued_after_ingestion",
        "missing_conclusion_code", "invalid_conclusion_code",
    ],
    "fhir-coverage.yaml": [
        "missing_beneficiary_reference", "invalid_coverage_status",
        "invalid_coverage_type", "missing_payor_reference",
        "missing_subscriber_id", "invalid_coverage_order",
        "missing_period_start", "invalid_period_start",
        "invalid_period_end", "period_end_before_start",
    ],
    "fhir-practitioner.yaml": [
        "missing_practitioner_name", "invalid_practitioner_active",
        "invalid_gender", "missing_npi_identifier",
        "invalid_npi_identifier", "invalid_specialty_code",
        "missing_qualification_period_start",
        "invalid_qualification_period_start",
        "invalid_qualification_period_end",
        "qualification_end_before_start",
    ],
    "hl7-adt.yaml": [
        "late: event time behind watermark", "missing_patient_id",
        "invalid_birth_date", "invalid_gender",
    ],
}


def _text(name: str) -> str:
    return (CONTRACTS / name).read_text(encoding="utf-8")


def test_every_source_has_a_contract_with_the_required_sections():
    assert sorted(p.name for p in CONTRACTS.glob("*.yaml")) == sorted(EXPECTED)
    for name, record_type in EXPECTED.items():
        text = _text(name)
        version = "version: 1.1.0" if name == "fhir-encounter.yaml" \
            else "version: 1.0.0"
        for section in (
            "contract_id:", version, "status: active", "source:",
            "freshness_sla_hours:", "owner:", "producer_team:",
            "consumer_team:", "schema:", "quality_rules:", "downstream:",
            "phi: true", "phi: false",
        ):
            assert section in text, (name, section)
        assert record_type in text, name
        # Placeholders only: no real endpoints or credentials in contracts.
        assert "example.invalid" in text, name
        assert not re.search(r"(password|secret|api[_-]?key)\s*:", text, re.I), name


def test_contracts_parse_as_yaml_when_pyyaml_is_available():
    try:
        import yaml
    except ImportError:
        return  # text checks above still pin the content
    for name in EXPECTED:
        doc = yaml.safe_load(_text(name))
        assert doc["contract_id"] == name.removesuffix(".yaml")
        assert doc["source"]["freshness_sla_hours"] in (1, 24)
        assert doc["schema"] and all("phi" in f for f in doc["schema"])
        assert doc["quality_rules"] and doc["downstream"]


def test_contracts_name_every_quarantine_reason_the_code_returns():
    for name, reasons in REASONS.items():
        text = _text(name)
        for reason in reasons:
            assert reason in text, (name, reason)
    # And the reasons are real: each appears in the conformance source.
    source = "".join(
        (ROOT / "src" / "healthcare_de" / module).read_text(encoding="utf-8")
        for module in ("silver.py", "gold.py", "conditions.py",
                       "encounters.py", "observations.py", "procedures.py",
                       "diagnostic_reports.py", "coverage.py", "practitioners.py",
                       "medications.py", "streaming.py")
    )
    for reasons in REASONS.values():
        for reason in reasons:
            assert reason in source, reason


def test_contract_schema_covers_the_fields_the_generator_emits():
    patients = synthetic.generate_patients(5, seed=42)
    encounters = synthetic.generate_encounters(patients, seed=42)
    samples = {
        "fhir-patient.yaml": patients[0].to_fhir(),
        "fhir-encounter.yaml": encounters[0],
        "fhir-claim.yaml": synthetic.generate_claims(encounters, seed=42)[0],
        "fhir-condition.yaml": synthetic.generate_conditions(
            synthetic.generate_patients(50, seed=42), seed=42)[0],
        "fhir-observation.yaml": synthetic.generate_observations(
            synthetic.generate_patients(50, seed=42), seed=42)[0],
        "fhir-medication-request.yaml": synthetic.generate_medication_requests(
            synthetic.generate_patients(50, seed=42), seed=42)[0],
        "fhir-procedure.yaml": synthetic.generate_procedures(
            synthetic.generate_encounters(
                synthetic.generate_patients(50, seed=42), seed=42),
            seed=42)[0],
        "fhir-diagnostic-report.yaml": next(
            r for r in synthetic.generate_diagnostic_reports(
                synthetic.generate_encounters(
                    synthetic.generate_patients(50, seed=42), seed=42),
                seed=42)
            if r["status"] == "final"),
        "fhir-coverage.yaml": synthetic.generate_coverages(
            synthetic.generate_patients(50, seed=42), seed=42)[0],
        "fhir-practitioner.yaml": synthetic.generate_practitioners(
            seed=42)[0],
    }
    for name, sample in samples.items():
        text = _text(name)
        for field in sample:
            assert re.search(rf'name: "?{re.escape(field)}(\[|\.|,)' , text), (
                name, field)


def test_contract_slas_match_the_enforced_defaults():
    # Batch freshness: quality gate default is the contracted 24 h.
    gate = inspect.signature(quality.build_reconciliation).parameters
    assert gate["freshness_sla_hours"].default == 24.0
    assert gate["quarantine_warn_rate"].default == 0.05
    for name in EXPECTED:
        if name != "hl7-adt.yaml":
            assert "freshness_sla_hours: 24" in _text(name), name
    # Streaming lateness: the ADT contract's 3600 s is the consumer default.
    consumer = inspect.signature(
        streaming.AdtMicroBatchConsumer.__init__).parameters
    assert consumer["allowed_lateness_seconds"].default == 3600
    assert "3600s" in _text("hl7-adt.yaml")
    readme = _text("README.md")
    assert "24 h" in readme and "5%" in readme
    for name in EXPECTED:
        assert name in readme, name
