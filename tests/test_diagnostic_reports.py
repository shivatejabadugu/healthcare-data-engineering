"""FHIR DiagnosticReport: generator fields + silver conformance."""

import copy
from datetime import date

from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.diagnostic_reports import (
    VALID_CATEGORIES,
    VALID_CONCLUSIONS,
    conform_diagnostic_reports,
    report_volume_by_month,
    turnaround_by_category,
)
from healthcare_de.synthetic import (
    DIAGNOSTIC_REPORT_CATALOG,
    generate_diagnostic_reports,
    generate_encounters,
    generate_patients,
)

_CATALOG = {code: (category, classes)
            for code, _display, category, classes, _performer
            in DIAGNOSTIC_REPORT_CATALOG}


def _bronze(reports, ingested_at="2026-01-15T00:00:00+00:00",
            batch_id="b1"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": r} for r in reports]}
    return ingest_fhir_bundle(bundle, source_system="ehr-a",
                              batch_id=batch_id, ingested_at=ingested_at)


def _generated(patient_count=100):
    patients = generate_patients(patient_count)
    encounters = generate_encounters(patients)
    return encounters, generate_diagnostic_reports(encounters)


def _one_final():
    _encounters, reports = _generated(50)
    return next(r for r in reports if r["status"] == "final")


def test_generated_reports_hang_off_encounters_deterministically():
    encounters, reports = _generated()
    assert reports == generate_diagnostic_reports(encounters)
    assert reports  # 0-2 per encounter over 100 patients is never empty
    by_id = {e["id"]: e for e in encounters}
    seen_per_encounter = {}
    for report in reports:
        encounter = by_id[report["encounter"]["reference"].split("/", 1)[1]]
        assert report["subject"] == encounter["subject"]
        code = report["code"]["coding"][0]["code"]
        category, classes = _CATALOG[code]
        assert report["category"][0]["coding"][0]["code"] == category
        assert category in VALID_CATEGORIES
        assert encounter["class"]["code"] in classes
        assert report["performer"][0]["reference"].startswith(
            "Organization/org-")
        codes = seen_per_encounter.setdefault(encounter["id"], [])
        assert code not in codes  # no panel repeats within one encounter
        codes.append(code)
        assert len(codes) <= 2
        effective = date.fromisoformat(report["effectiveDateTime"])
        assert date.fromisoformat(encounter["period"]["start"]) \
            <= effective \
            <= date.fromisoformat(encounter["period"]["end"])
        if report["status"] == "cancelled":
            assert "issued" not in report
            assert "conclusionCode" not in report
        else:
            issued = date.fromisoformat(report["issued"])
            assert 0 <= (issued - effective).days <= 3
        if report["status"] == "final":
            conclusion = report["conclusionCode"][0]["coding"][0]["code"]
            assert conclusion in VALID_CONCLUSIONS
            assert "(synthetic)" in report["conclusion"]
        else:
            assert "conclusionCode" not in report


def test_conform_reconciles_and_counts_final_only():
    _encounters, reports = _generated()
    result = conform_diagnostic_reports(_bronze(reports))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    assert result.stats["fact_diagnostic_report_rows"] == len(reports)
    final = [r for r in reports if r["status"] == "final"]
    assert result.stats["final_reports"] == len(final)
    assert (result.stats["lab_reports"]
            + result.stats["radiology_reports"]
            + result.stats["ecg_reports"]) == len(final)
    assert (result.stats["final_reports"]
            + result.stats["preliminary_reports"]
            + result.stats["cancelled_reports"]) == len(reports)
    assert result.stats["critical_reports"] \
        <= result.stats["abnormal_reports"] <= len(final)
    for row in result.fact_diagnostic_report:
        assert row.encounter_id and row.patient_id and row.performer_id
        if row.is_final:
            assert row.conclusion_code in VALID_CONCLUSIONS
            assert 0 <= row.turnaround_days <= 3
            assert row.effective_date <= row.issued_date
        if row.status == "cancelled":
            assert row.issued_date == "" and row.turnaround_days is None


def test_latest_version_wins_per_report():
    report = _one_final()
    preliminary = copy.deepcopy(report)
    preliminary["status"] = "preliminary"
    preliminary.pop("conclusion")
    preliminary.pop("conclusionCode")
    records = (_bronze([preliminary], "2026-01-10T00:00:00+00:00", "b1")
               + _bronze([report], "2026-01-15T00:00:00+00:00", "b2"))
    result = conform_diagnostic_reports(records)
    assert result.reconciles()
    assert result.stats["superseded_observations"] == 1
    assert len(result.fact_diagnostic_report) == 1
    assert result.fact_diagnostic_report[0].status == "final"


def test_exact_replay_dedupes():
    report = _one_final()
    result = conform_diagnostic_reports(
        _bronze([report], "2026-01-10T00:00:00+00:00", "b1")
        + _bronze([report], "2026-01-15T00:00:00+00:00", "b2"))
    assert result.reconciles()
    assert result.stats["duplicates_removed"] == 1
    assert len(result.fact_diagnostic_report) == 1


def test_invalid_reports_quarantine_with_reasons():
    base = _one_final()
    cases = []

    def variant(report_id, mutate):
        report = copy.deepcopy(base)
        report["id"] = report_id
        mutate(report)
        cases.append(report)

    variant("r1", lambda r: r.update(status="bogus"))
    variant("r2", lambda r: r.pop("encounter"))
    variant("r3", lambda r: r.update(
        category=[{"coding": [{"code": "XXX"}]}]))
    variant("r4", lambda r: r["code"]["coding"][0].update(code="ABC"))
    variant("r5", lambda r: r.pop("issued"))
    variant("r6", lambda r: r.pop("conclusionCode"))
    variant("r7", lambda r: r.update(
        conclusionCode=[{"coding": [{"code": "weird"}]}]))
    variant("r8", lambda r: r.update(
        effectiveDateTime="2025-06-02", issued="2025-06-01"))
    variant("r9", lambda r: r.update(
        effectiveDateTime="2027-06-01", issued="2027-06-02"))
    variant("r10", lambda r: r.update(effectiveDateTime="not-a-date"))
    variant("r11", lambda r: r.pop("effectiveDateTime"))
    variant("r12", lambda r: r.update(issued="not-a-date"))
    result = conform_diagnostic_reports(_bronze(cases))
    assert result.reconciles()
    assert result.fact_diagnostic_report == []
    assert {q.reason.split(":")[0] for q in result.quarantine} == {
        "invalid_report_status",
        "missing_encounter_reference",
        "invalid_report_category",
        "invalid_loinc_code",
        "missing_issued_date",
        "missing_conclusion_code",
        "invalid_conclusion_code",
        "issued_before_effective",
        "effective_after_ingestion",
        "invalid_effective_date",
        "missing_effective_date",
        "invalid_issued_date",
    }


def test_volume_and_turnaround_count_final_only():
    _encounters, reports = _generated()
    result = conform_diagnostic_reports(_bronze(reports))
    final = result.stats["final_reports"]

    volume = report_volume_by_month(result.fact_diagnostic_report)
    assert [v["service_month"] for v in volume] == sorted(
        v["service_month"] for v in volume)
    assert sum(v["total"] for v in volume) == final
    assert sum(v["abnormal"] for v in volume) \
        == result.stats["abnormal_reports"]
    for bucket in volume:
        assert (bucket["LAB"] + bucket["RAD"]
                + bucket["ECG"]) == bucket["total"]
        assert 0 < bucket["distinct_patients"] <= bucket["total"]
        assert 0 < bucket["distinct_encounters"] <= bucket["total"]

    turnaround = turnaround_by_category(result.fact_diagnostic_report)
    assert sum(t["final_reports"] for t in turnaround) == final
    assert sum(t["abnormal_reports"] for t in turnaround) \
        == result.stats["abnormal_reports"]
    for entry in turnaround:
        assert entry["category"] in VALID_CATEGORIES
        assert 0 <= entry["median_turnaround_days"] \
            <= entry["max_turnaround_days"] <= 3
        assert 0.0 <= entry["abnormal_share_pct"] <= 100.0
