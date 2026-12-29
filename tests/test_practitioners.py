"""FHIR Practitioner: generator fields + silver conformance."""

import copy
from datetime import date

from healthcare_de.bronze import ingest_fhir_bundle
from healthcare_de.practitioners import (
    VALID_SPECIALTIES,
    conform_practitioners,
    expiring_qualifications,
    specialty_mix,
)
from healthcare_de.synthetic import (
    PRACTITIONER_SPECIALTIES,
    generate_practitioners,
)


def _bronze(practitioners, ingested_at="2026-01-15T00:00:00+00:00",
            batch_id="b1"):
    bundle = {"resourceType": "Bundle",
              "entry": [{"resource": p} for p in practitioners]}
    return ingest_fhir_bundle(bundle, source_system="directory-a",
                              batch_id=batch_id, ingested_at=ingested_at)


def test_generated_practitioners_are_deterministic_directory():
    practitioners = generate_practitioners()
    assert practitioners == generate_practitioners()
    assert len(practitioners) == 40
    npis = set()
    for practitioner in practitioners:
        npi = practitioner["identifier"][0]["value"]
        assert npi.startswith("NPI-") and len(npi) == 14
        npis.add(npi)
        specialty = practitioner["qualification"][0]["code"]["coding"][0]
        assert specialty["code"] in VALID_SPECIALTIES
        assert specialty["code"] in {e[0] for e in PRACTITIONER_SPECIALTIES}
        period = practitioner["qualification"][0]["period"]
        start = date.fromisoformat(period["start"])
        end = date.fromisoformat(period["end"])
        assert start < end
        assert isinstance(practitioner["active"], bool)
    assert len(npis) == len(practitioners)  # one NPI per practitioner
    # Inactive history exists but is a minority; some qualifications
    # have lapsed so the recredentialing worklist has signal.
    inactive = [p for p in practitioners if not p["active"]]
    assert 0 < len(inactive) < len(practitioners) // 4
    assert any(p["qualification"][0]["period"]["end"] < "2025-01-01"
               for p in practitioners if p["active"])


def test_conform_reconciles_and_counts_active_only():
    practitioners = generate_practitioners()
    result = conform_practitioners(_bronze(practitioners))
    assert result.reconciles()
    assert result.stats["quarantined"] == 0
    assert result.stats["dim_practitioner_rows"] == len(practitioners)
    active = [p for p in practitioners if p["active"]]
    assert result.stats["active_practitioners"] == len(active)
    assert (result.stats["active_practitioners"]
            + result.stats["inactive_practitioners"]) == len(practitioners)
    assert result.stats["distinct_npis"] == len(practitioners)
    for row in result.dim_practitioner:
        assert row.npi.startswith("NPI-")
        assert row.specialty_code in VALID_SPECIALTIES
        assert row.family_name and row.given_name


def test_latest_version_wins_and_replay_dedupes():
    practitioners = generate_practitioners(5)
    deactivated = copy.deepcopy(practitioners[0])
    deactivated["active"] = False
    records = (_bronze(practitioners)
               + _bronze([deactivated],
                         ingested_at="2026-01-16T00:00:00+00:00",
                         batch_id="b2")
               + _bronze(practitioners))  # exact replay of batch b1
    result = conform_practitioners(records)
    assert result.reconciles()
    assert result.stats["duplicates_removed"] == len(practitioners)
    assert result.stats["superseded_observations"] == 1
    assert result.stats["dim_practitioner_rows"] == len(practitioners)
    row = next(r for r in result.dim_practitioner
               if r.practitioner_id == practitioners[0]["id"])
    assert row.active is False  # deactivation superseded, not doubled


def test_invalid_practitioners_quarantine_with_reasons():
    base = generate_practitioners(1)[0]

    def variant(mutate):
        practitioner = copy.deepcopy(base)
        mutate(practitioner)
        return practitioner

    cases = [
        (variant(lambda p: p.update(name=[{"given": ["Ava"]}]))
         , "missing_practitioner_name"),
        (variant(lambda p: p.update(active="yes")),
         "invalid_practitioner_active"),
        (variant(lambda p: p.update(gender="x")), "invalid_gender:x"),
        (variant(lambda p: p.update(identifier=[])),
         "missing_npi_identifier"),
        (variant(lambda p: p["identifier"][0].update(value="1234567890")),
         "invalid_npi_identifier"),
        (variant(lambda p: p["qualification"][0]["code"]["coding"][0]
                 .update(code="dermatology")),
         "invalid_specialty_code:dermatology"),
        (variant(lambda p: p["qualification"][0].update(period={})),
         "missing_qualification_period_start"),
        (variant(lambda p: p["qualification"][0]["period"]
                 .update(start="not-a-date")),
         "invalid_qualification_period_start"),
        (variant(lambda p: p["qualification"][0]["period"]
                 .update(end="not-a-date")),
         "invalid_qualification_period_end"),
        (variant(lambda p: p["qualification"][0]["period"]
                 .update(start="2025-06-01", end="2025-01-01")),
         "qualification_end_before_start"),
    ]
    for practitioner, reason in cases:
        result = conform_practitioners(_bronze([practitioner]))
        assert result.reconciles(), reason
        assert [q.reason for q in result.quarantine] == [reason]
        assert result.dim_practitioner == []


def test_specialty_mix_counts_active_only_and_shares_sum_to_100():
    practitioners = generate_practitioners()
    rows = conform_practitioners(_bronze(practitioners)).dim_practitioner
    mix = specialty_mix(rows)
    active = [p for p in practitioners if p["active"]]
    assert sum(m["active_practitioners"] for m in mix) == len(active)
    assert abs(sum(m["share_pct"] for m in mix) - 100.0) < 0.1
    assert [m["specialty_code"] for m in mix] == sorted(
        m["specialty_code"] for m in mix)
    assert specialty_mix([]) == []


def test_expiring_qualifications_is_the_recredentialing_worklist():
    practitioners = generate_practitioners()
    rows = conform_practitioners(_bronze(practitioners)).dim_practitioner
    as_of = date(2025, 1, 1)
    worklist = expiring_qualifications(rows, as_of, within_days=365)
    assert worklist  # lapsed + 2025 expiries exist in the directory
    ends = [entry["qualification_end"] for entry in worklist]
    assert ends == sorted(ends)  # soonest first
    active_ids = {r.practitioner_id for r in rows if r.active}
    for entry in worklist:
        assert entry["practitioner_id"] in active_ids
        end = date.fromisoformat(entry["qualification_end"])
        assert end <= date(2026, 1, 1)
        assert entry["status"] == ("lapsed" if end < as_of else "expiring")
        assert entry["days_to_expiry"] == (end - as_of).days
    # A zero window lists only qualifications ending on/before as_of.
    lapsed_only = expiring_qualifications(rows, as_of, within_days=0)
    assert lapsed_only
    assert all(e["days_to_expiry"] <= 0 for e in lapsed_only)
    assert expiring_qualifications([], as_of) == []
