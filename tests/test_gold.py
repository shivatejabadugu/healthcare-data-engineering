from decimal import Decimal

from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.gold import (
    ClaimFact,
    EncounterFact,
    conform_facts,
    patient_360,
    pmpm,
    readmissions,
)
from healthcare_de.silver import conform_patients
from healthcare_de.synthetic import generate_claims, generate_encounters, generate_patients

INGESTED = "2026-01-15T00:00:00+00:00"


def _bundle(resources):
    return {
        "resourceType": "Bundle",
        "entry": [{"resource": r} for r in resources],
    }


def _pipeline(patient_count=40, seed=42):
    patients = generate_patients(patient_count, seed=seed)
    encounters = generate_encounters(patients, seed=seed)
    claims = generate_claims(encounters, seed=seed)
    records = ingest_fhir_bundle(
        _bundle([p.to_fhir() for p in patients] + encounters + claims),
        source_system="synthetic-ehr",
        batch_id="batch-1",
        ingested_at=INGESTED,
    )
    silver = conform_patients(
        [r for r in records if r.record_type == "Patient"]
    )
    facts = conform_facts(records)
    return patients, encounters, claims, silver, facts


def test_facts_conform_and_reconcile_end_to_end():
    _, encounters, claims, silver, facts = _pipeline()
    assert facts.reconciles()
    assert facts.quarantine == []
    assert len(facts.encounters) == len(encounters)
    assert len(facts.claims) == len(claims)
    assert silver.stats["current_patients"] == 40


def test_fact_replays_dedupe_and_bad_records_quarantine():
    good = {
        "resourceType": "Encounter", "id": "enc-1", "status": "finished",
        "class": {"code": "IMP"},
        "subject": {"reference": "Patient/pat-1"},
        "period": {"start": "2025-03-01", "end": "2025-03-04"},
        "reasonCode": [{"text": "I50.9 Heart failure"}],
    }
    bad_class = {**good, "id": "enc-2", "class": {"code": "XX"}}
    backwards = {
        **good, "id": "enc-3",
        "period": {"start": "2025-03-04", "end": "2025-03-01"},
    }
    negative_claim = {
        "resourceType": "Claim", "id": "clm-1",
        "patient": {"reference": "Patient/pat-1"},
        "billablePeriod": {"start": "2025-03-01"},
        "total": {"value": -10.0, "currency": "USD"},
    }
    records = ingest_fhir_bundle(
        _bundle([good, bad_class, backwards, negative_claim]),
        source_system="synthetic-ehr", batch_id="b1", ingested_at=INGESTED,
    )
    replay = ingest_fhir_bundle(
        _bundle([good]),
        source_system="synthetic-ehr", batch_id="b2",
        ingested_at="2026-01-16T00:00:00+00:00",
    )
    facts = conform_facts(records + replay)
    assert facts.reconciles()
    assert facts.stats["duplicates_removed"] == 1
    assert len(facts.encounters) == 1
    reasons = {q.natural_key: q.reason for q in facts.quarantine}
    assert reasons == {
        "enc-2": "invalid_encounter_class:XX",
        "enc-3": "encounter_end_before_start",
        "clm-1": "negative_claim_total",
    }


def test_patient_360_rolls_up_encounters_and_cost():
    _, _, _, silver, facts = _pipeline()
    rows = patient_360(silver.dim_patient, facts.encounters, facts.claims)
    assert len(rows) == 40
    assert sum(r["encounter_count"] for r in rows) == len(facts.encounters)
    assert sum(r["claim_count"] for r in rows) == len(facts.claims)
    assert sum(r["total_claim_cost"] for r in rows) == sum(
        c.total for c in facts.claims
    )
    for row in rows:
        assert row["inpatient_count"] <= row["encounter_count"]
        assert isinstance(row["total_claim_cost"], Decimal)
        if row["claim_count"]:
            assert row["avg_claim_cost"] > 0


def test_pmpm_uses_enrolled_members_not_claimants():
    claims = [
        ClaimFact("c1", "p1", None, "2025-01", Decimal("1000.00")),
        ClaimFact("c2", "p2", None, "2025-01", Decimal("500.00")),
        ClaimFact("c3", "p1", None, "2025-02", Decimal("250.00")),
    ]
    rows = pmpm(claims, member_count=100)
    assert rows == [
        {"service_month": "2025-01", "claim_count": 2,
         "total_cost": Decimal("1500.00"), "member_months": 100,
         "pmpm": Decimal("15.00")},
        {"service_month": "2025-02", "claim_count": 1,
         "total_cost": Decimal("250.00"), "member_months": 100,
         "pmpm": Decimal("2.50")},
    ]


def _stay(enc_id, start, end, cls="IMP", patient="p1"):
    return EncounterFact(enc_id, patient, cls, start, end, "I50.9 Heart failure")


def test_readmission_window_boundaries():
    encounters = [
        _stay("e1", "2025-01-01", "2025-01-05"),
        _stay("e2", "2025-02-04", "2025-02-06"),   # 30 days after discharge: flag
        _stay("e3", "2025-03-09", "2025-03-10"),   # 31 days after e2: no flag
        _stay("e4", "2025-03-10", "2025-03-12"),   # same-day transfer: no flag
        _stay("e5", "2025-03-20", "2025-03-20", cls="AMB"),  # not inpatient
        _stay("e6", "2025-03-25", "2025-03-27"),   # 13 days after e4: flag
    ]
    flagged = readmissions(encounters)
    assert [
        (f["index_encounter_id"], f["readmission_encounter_id"],
         f["days_since_discharge"])
        for f in flagged
    ] == [("e1", "e2", 30), ("e4", "e6", 13)]


def test_gold_marts_are_deterministic():
    _, _, _, silver_a, facts_a = _pipeline(seed=7)
    _, _, _, silver_b, facts_b = _pipeline(seed=7)
    assert patient_360(silver_a.dim_patient, facts_a.encounters, facts_a.claims) == \
        patient_360(silver_b.dim_patient, facts_b.encounters, facts_b.claims)
    assert pmpm(facts_a.claims, 40) == pmpm(facts_b.claims, 40)
    assert readmissions(facts_a.encounters) == readmissions(facts_b.encounters)
