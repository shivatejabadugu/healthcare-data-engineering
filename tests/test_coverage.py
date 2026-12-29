"""FHIR Coverage: generator fields + silver conformance."""

import copy
from datetime import date

from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.coverage import (
    VALID_TYPES,
    conform_coverages,
    coverage_mix,
    member_months_by_month,
)
from healthcare_de.synthetic import (
    COVERAGE_CATALOG,
    generate_coverages,
    generate_patients,
)

_PAYORS = {entry[2]: entry[0] for entry in COVERAGE_CATALOG}


def _bronze(coverages, ingested_at="2026-01-15T00:00:00+00:00",
            batch_id="b1"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": c} for c in coverages]}
    return ingest_fhir_bundle(bundle, source_system="eligibility-a",
                              batch_id=batch_id, ingested_at=ingested_at)


def _generated(patient_count=200):
    patients = generate_patients(patient_count)
    return patients, generate_coverages(patients)


def _one_active_primary():
    _patients, coverages = _generated(50)
    return next(c for c in coverages
                if c["status"] == "active" and c["order"] == 1)


def test_generated_coverages_are_deterministic_eligibility():
    patients, coverages = _generated()
    assert coverages == generate_coverages(patients)
    patient_ids = {p.patient_id for p in patients}
    by_patient = {}
    for coverage in coverages:
        patient_id = coverage["beneficiary"]["reference"].split("/", 1)[1]
        assert patient_id in patient_ids
        type_code = coverage["type"]["coding"][0]["code"]
        assert type_code in VALID_TYPES
        payor = coverage["payor"][0]["reference"].split("/", 1)[1]
        assert _PAYORS[payor] == type_code
        assert coverage["subscriberId"].startswith("SUB-")
        start = date.fromisoformat(coverage["period"]["start"])
        end = date.fromisoformat(coverage["period"]["end"])
        assert date(2025, 1, 1) <= start <= end <= date(2025, 12, 31)
        assert start.day == 1  # plan months, not arbitrary dates
        by_patient.setdefault(patient_id, []).append(coverage)
    # Uninsured share exists but is a minority; nobody holds two
    # primaries, and a secondary always names a different payor.
    assert 0 < len(patient_ids - set(by_patient)) < len(patients) // 4
    for rows in by_patient.values():
        primaries = [c for c in rows if c["order"] == 1]
        assert len(primaries) == 1
        for secondary in (c for c in rows if c["order"] == 2):
            assert primaries[0]["status"] == "active"
            assert secondary["payor"] != primaries[0]["payor"]
            assert secondary["period"] == primaries[0]["period"]


def test_conform_reconciles_and_counts_active_only():
    patients, coverages = _generated()
    result = conform_coverages(_bronze(coverages))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    assert result.stats["fact_coverage_rows"] == len(coverages)
    active = [c for c in coverages if c["status"] == "active"]
    primary = [c for c in active if c["order"] == 1]
    assert result.stats["active_coverages"] == len(active)
    assert result.stats["primary_active_coverages"] == len(primary)
    assert (result.stats["primary_active_coverages"]
            + result.stats["secondary_active_coverages"]) == len(active)
    assert (result.stats["commercial_primary"]
            + result.stats["medicare_primary"]
            + result.stats["medicaid_primary"]) == len(primary)
    assert result.stats["patients_with_primary_coverage"] == len(primary)
    assert result.stats["patients_with_primary_coverage"] < len(patients)
    for row in result.fact_coverage:
        assert row.patient_id and row.payor_id and row.subscriber_id
        assert row.type_code in VALID_TYPES
        assert row.period_start <= row.period_end


def test_latest_version_wins_per_coverage():
    coverage = _one_active_primary()
    cancelled = copy.deepcopy(coverage)
    cancelled["status"] = "cancelled"
    records = (_bronze([coverage], "2026-01-10T00:00:00+00:00", "b1")
               + _bronze([cancelled], "2026-01-15T00:00:00+00:00", "b2"))
    result = conform_coverages(records)
    assert result.reconciles()
    assert result.stats["superseded_observations"] == 1
    assert len(result.fact_coverage) == 1
    assert result.fact_coverage[0].status == "cancelled"
    assert result.stats["active_coverages"] == 0


def test_exact_replay_dedupes_and_future_start_conforms():
    coverage = _one_active_primary()
    result = conform_coverages(
        _bronze([coverage], "2026-01-10T00:00:00+00:00", "b1")
        + _bronze([coverage], "2026-01-15T00:00:00+00:00", "b2"))
    assert result.reconciles()
    assert result.stats["duplicates_removed"] == 1
    assert len(result.fact_coverage) == 1
    # Open enrollment: next plan year lands before it takes effect.
    future = copy.deepcopy(coverage)
    future["id"] = "cov-future"
    future["period"] = {"start": "2027-01-01", "end": "2027-12-31"}
    result = conform_coverages(_bronze([future]))
    assert result.stats["quarantined"] == 0
    assert result.fact_coverage[0].period_start == "2027-01-01"


def test_invalid_coverages_quarantine_with_reasons():
    base = _one_active_primary()
    cases = []

    def variant(coverage_id, mutate):
        coverage = copy.deepcopy(base)
        coverage["id"] = coverage_id
        mutate(coverage)
        cases.append(coverage)

    variant("c1", lambda c: c.update(status="bogus"))
    variant("c2", lambda c: c.pop("beneficiary"))
    variant("c3", lambda c: c["type"]["coding"][0].update(code="XXX"))
    variant("c4", lambda c: c.update(payor=[]))
    variant("c5", lambda c: c.pop("subscriberId"))
    variant("c6", lambda c: c.update(order=0))
    variant("c7", lambda c: c.update(period={"end": "2025-12-31"}))
    variant("c8", lambda c: c["period"].update(start="not-a-date"))
    variant("c9", lambda c: c["period"].update(end="not-a-date"))
    variant("c10", lambda c: c.update(
        period={"start": "2025-06-01", "end": "2025-01-31"}))
    result = conform_coverages(_bronze(cases))
    assert result.reconciles()
    assert result.fact_coverage == []
    assert {q.reason.split(":")[0] for q in result.quarantine} == {
        "invalid_coverage_status",
        "missing_beneficiary_reference",
        "invalid_coverage_type",
        "missing_payor_reference",
        "missing_subscriber_id",
        "invalid_coverage_order",
        "missing_period_start",
        "invalid_period_start",
        "invalid_period_end",
        "period_end_before_start",
    }


def test_member_months_and_mix_count_active_primary_only():
    patients, coverages = _generated()
    result = conform_coverages(_bronze(coverages))
    primary_patients = result.stats["patients_with_primary_coverage"]

    months = member_months_by_month(result.fact_coverage, year=2025)
    assert [m["service_month"] for m in months] == [
        f"2025-{month:02d}" for month in range(1, 13)]
    for entry in months:
        assert 0 < entry["member_months"] <= primary_patients
        # One primary per patient in the feed, so type columns sum
        # to the deduplicated total; secondary never adds a month.
        assert (entry["COMM"] + entry["MCARE"] + entry["MCAID"]
                == entry["member_months"])
    total = sum(m["member_months"] for m in months)
    assert total <= 12 * primary_patients
    # Churn + uninsured: eligibility is strictly below the naive
    # patients x 12 denominator the dimension alone would give.
    assert total < 12 * len(patients)
    assert member_months_by_month(result.fact_coverage, year=2026) == [
        {"service_month": f"2026-{month:02d}", "member_months": 0,
         "COMM": 0, "MCAID": 0, "MCARE": 0}
        for month in range(1, 13)]

    mix = coverage_mix(result.fact_coverage)
    assert sum(m["active_primary_coverages"] for m in mix) == \
        result.stats["primary_active_coverages"]
    assert abs(sum(m["share_pct"] for m in mix) - 100.0) < 0.1
    for entry in mix:
        assert entry["type_code"] in VALID_TYPES
        assert entry["payor_id"] in _PAYORS
        assert 0 < entry["distinct_patients"] \
            <= entry["active_primary_coverages"]
