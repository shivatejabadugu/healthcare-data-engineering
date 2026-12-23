"""Power BI spec stays honest: DAX measures reference real gold columns
and the definitions match the Python gold layer they mirror.

The spec is documentation, but a dashboard spec that names a column the
pipeline does not produce, or defines PMPM over claimants instead of
members, is a bug that ships. These tests pin the spec to the code.
"""

from datetime import date
from decimal import Decimal
from pathlib import Path

from healthcare_de.conditions import ConditionRow, condition_prevalence
from healthcare_de.gold import ClaimFact, EncounterFact, pmpm, readmissions

SPEC = (
    Path(__file__).resolve().parent.parent / "docs" / "powerbi.md"
).read_text(encoding="utf-8")


def test_spec_names_every_mart_and_grain():
    for table in (
        "mart_pmpm",
        "mart_readmissions",
        "mart_patient_360",
        "fact_encounter",
        "fact_claim",
        "fact_condition",
        "dim_patient",
        "dim_date",
    ):
        assert table in SPEC, table


def test_pmpm_measure_divides_by_member_months_not_claimants():
    # The denominator rule from gold.pmpm: enrolled members, never
    # claimants. The DAX must divide the mart's own columns.
    assert "PMPM = DIVIDE ( [Total Claim Cost], [Member Months] )" in SPEC
    assert "Member Months = SUM ( mart_pmpm[member_months] )" in SPEC
    assert "AVERAGE ( mart_pmpm[pmpm] )" not in SPEC

    # And the columns the DAX sums are the columns gold.pmpm emits.
    claims = [
        ClaimFact("c1", "p1", None, "2026-01", Decimal("100.00")),
        ClaimFact("c2", "p2", None, "2026-01", Decimal("50.00")),
    ]
    (row,) = pmpm(claims, member_count=10)
    assert row["total_cost"] == Decimal("150.00")
    assert row["member_months"] == 10
    assert row["pmpm"] == Decimal("15.00")
    for column in ("total_cost", "member_months", "claim_count", "pmpm"):
        assert column in row
        assert f"mart_pmpm[{column}]" in SPEC or column == "pmpm"


def test_readmission_measures_count_flagged_rows_only():
    # The 1-30 day inpatient window lives in gold.readmissions; the
    # report counts mart rows and must not re-derive the window in DAX.
    assert "Readmissions = COUNTROWS ( mart_readmissions )" in SPEC
    assert "days_since_discharge" in SPEC
    assert "1–30" in SPEC or "1-30" in SPEC

    encounters = [
        EncounterFact("e1", "p1", "IMP", "2026-01-01", "2026-01-03", ""),
        EncounterFact("e2", "p1", "IMP", "2026-01-20", "2026-01-22", ""),
        EncounterFact("e3", "p1", "AMB", "2026-01-25", "2026-01-25", ""),
    ]
    flagged = readmissions(encounters)
    assert len(flagged) == 1
    assert flagged[0]["days_since_discharge"] == 17
    for column in (
        "patient_id",
        "index_encounter_id",
        "readmission_encounter_id",
        "index_discharge_date",
        "readmission_date",
        "days_since_discharge",
    ):
        assert column in flagged[0]
        assert column in SPEC


def test_prevalence_measure_counts_distinct_active_patients():
    assert "DISTINCTCOUNT ( fact_condition[patient_id] )" in SPEC
    assert 'fact_condition[clinical_status] = "active"' in SPEC
    assert "Prevalence % =" in SPEC
    assert "DIVIDE ( [Patients with Condition], [Current Patients] )" in SPEC

    def row(patient_id, status):
        return ConditionRow(
            condition_id=f"{patient_id}-x",
            patient_id=patient_id,
            icd10_code="E11",
            display="Type 2 diabetes",
            clinical_status=status,
            is_chronic=True,
            onset_date=date(2025, 1, 1).isoformat(),
            source_system="synthetic",
            ingested_at="2026-01-01T00:00:00Z",
        )

    prevalence = condition_prevalence(
        [row("p1", "active"), row("p2", "active"), row("p3", "resolved")],
        total_patients=4,
    )
    assert prevalence[0]["patients"] == 2
    assert prevalence[0]["prevalence_pct"] == 50.0


def test_spec_has_no_real_endpoints_or_credentials():
    lowered = SPEC.lower()
    for forbidden in ("password", "api_key", "client_secret", "https://"):
        assert forbidden not in lowered, forbidden
    assert "placeholder" in lowered
    assert "synthetic data only" in lowered
