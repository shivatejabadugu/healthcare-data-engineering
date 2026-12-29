"""Feed freshness/volume anomaly checks + alert payloads.

Freshness SLAs are pinned to contracts/ (24 h batch, 1 h ADT);
volume is judged against the median of prior logical dates.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from healthcare_de.monitoring import (
    DEFAULT_FEED_FRESHNESS_SLA_HOURS,
    EXPECTED_FEEDS,
    FeedHealthConfig,
    FeedObservation,
    alert_payload_for_reports,
    build_alert_payload,
    evaluate_feed_health,
    evaluate_pipeline_sla,
    load_feed_observations,
    main,
)
from healthcare_de.quality import Check

ROOT = Path(__file__).resolve().parents[1]
LOGICAL_DATE = "2026-01-15"
AS_OF = datetime(2026, 1, 15, 13, 0, tzinfo=timezone.utc)
HISTORY_DATES = ("2026-01-12", "2026-01-13", "2026-01-14")
BASE_ROWS = {
    "Patient": 200, "Encounter": 532, "Claim": 532, "Condition": 299,
    "Observation": 610, "MedicationRequest": 714, "Procedure": 640,
    "DiagnosticReport": 511, "Coverage": 218, "Practitioner": 40,
    "HL7 ADT": 90,
}


def _obs(feed, logical_date=LOGICAL_DATE, rows=None, latest=None):
    if rows is None:
        rows = BASE_ROWS[feed]
    if latest is None and rows > 0:
        # Batch feeds land at logical-date midnight; ADT is near-real-time.
        latest = (
            f"{logical_date}T12:30:00+00:00" if feed == "HL7 ADT"
            else f"{logical_date}T00:00:00+00:00"
        )
    return FeedObservation(feed, logical_date, rows, latest)


def _healthy():
    observations = []
    for day in HISTORY_DATES:
        observations += [_obs(feed, day) for feed in EXPECTED_FEEDS]
    observations += [_obs(feed) for feed in EXPECTED_FEEDS]
    return observations


def _check(report, name):
    return next(c for c in report.checks if c.name == name)


def test_healthy_feeds_pass_and_no_alert():
    report = evaluate_feed_health(
        _healthy(), logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert report.passed
    assert report.failures == [] and report.warnings == []
    assert _check(report, "patient_volume").metrics["volume_ratio"] == 1.0
    assert _check(report, "hl7_adt_freshness").metrics["age_hours"] == 0.5
    json.loads(report.to_json())
    assert "**Overall: PASS**" in report.to_markdown()
    assert alert_payload_for_reports(report) is None


def test_stale_batch_and_adt_feeds_fail_freshness():
    observations = _healthy()
    observations = [
        _obs(o.feed, o.logical_date, o.row_count,
             "2026-01-13T00:00:00+00:00" if o.feed == "Patient"
             and o.logical_date == LOGICAL_DATE else
             "2026-01-15T10:00:00+00:00" if o.feed == "HL7 ADT"
             and o.logical_date == LOGICAL_DATE else o.latest_record_at)
        for o in observations
    ]
    report = evaluate_feed_health(
        observations, logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert _check(report, "patient_freshness").status == "fail"  # 61 h > 24 h
    assert _check(report, "hl7_adt_freshness").status == "fail"  # 3 h > 1 h
    assert not report.passed


def test_freshness_inside_last_fifth_warns():
    observations = [
        _obs(o.feed, o.logical_date, o.row_count,
             "2026-01-15T12:05:00+00:00"  # 55 min old, SLA 60 min
             if o.feed == "HL7 ADT" and o.logical_date == LOGICAL_DATE
             else o.latest_record_at)
        for o in _healthy()
    ]
    report = evaluate_feed_health(
        observations, logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert report.passed
    assert _check(report, "hl7_adt_freshness").status == "warn"


def test_future_timestamp_beyond_skew_fails():
    observations = [
        _obs(o.feed, o.logical_date, o.row_count,
             "2026-01-15T15:00:00+00:00"
             if o.feed == "Claim" and o.logical_date == LOGICAL_DATE
             else o.latest_record_at)
        for o in _healthy()
    ]
    report = evaluate_feed_health(
        observations, logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    check = _check(report, "claim_freshness")
    assert check.status == "fail" and "bad metadata" in check.detail


def test_volume_collapse_and_double_load_fail_median_baseline():
    observations = []
    for day in HISTORY_DATES:
        # One past spike must not move the median baseline.
        rows = 5000 if day == "2026-01-13" else BASE_ROWS["Encounter"]
        observations.append(_obs("Encounter", day, rows=rows))
    observations.append(_obs("Encounter", rows=100))  # 0.19x median 532
    config = FeedHealthConfig(
        freshness_sla_hours={"Encounter": 24.0}
    )
    report = evaluate_feed_health(
        observations, logical_date=LOGICAL_DATE, as_of=AS_OF, config=config
    )
    check = _check(report, "encounter_volume")
    assert check.status == "fail"
    assert check.metrics["baseline_median"] == 532

    observations[-1] = _obs("Encounter", rows=532 * 2)  # double load
    report = evaluate_feed_health(
        observations, logical_date=LOGICAL_DATE, as_of=AS_OF, config=config
    )
    assert _check(report, "encounter_volume").status == "fail"


def test_volume_warn_band_and_insufficient_history():
    config = FeedHealthConfig(freshness_sla_hours={"Patient": 24.0})
    history = [_obs("Patient", day) for day in HISTORY_DATES]
    report = evaluate_feed_health(
        history + [_obs("Patient", rows=150)],  # 0.75x: inside warn? no, >0.7
        logical_date=LOGICAL_DATE, as_of=AS_OF, config=config,
    )
    assert _check(report, "patient_volume").status == "pass"
    report = evaluate_feed_health(
        history + [_obs("Patient", rows=120)],  # 0.6x: warn band
        logical_date=LOGICAL_DATE, as_of=AS_OF, config=config,
    )
    assert _check(report, "patient_volume").status == "warn"
    assert report.passed

    report = evaluate_feed_health(
        [_obs("Patient", "2026-01-14"), _obs("Patient")],
        logical_date=LOGICAL_DATE, as_of=AS_OF, config=config,
    )
    check = _check(report, "patient_volume")
    assert check.status == "warn" and "not judged" in check.detail


def test_missing_and_empty_feeds_fail():
    observations = [o for o in _healthy()
                    if not (o.feed == "Condition"
                            and o.logical_date == LOGICAL_DATE)]
    observations = [
        _obs(o.feed, o.logical_date, 0, None)
        if o.feed == "Observation" and o.logical_date == LOGICAL_DATE else o
        for o in observations
    ]
    report = evaluate_feed_health(
        observations, logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert _check(report, "feed_completeness").status == "fail"
    assert _check(report, "condition_freshness").status == "fail"
    assert _check(report, "observation_volume").status == "fail"
    assert _check(report, "observation_freshness").status == "fail"
    assert "| Condition | missing |" in report.to_markdown()


def test_unknown_duplicate_and_future_records_fail_loudly():
    observations = _healthy() + [
        _obs("Patient"),  # duplicate current date
        FeedObservation("Platinum", LOGICAL_DATE, 10,
                        "2026-01-15T00:00:00+00:00"),
        _obs("Claim", "2026-01-16"),
    ]
    report = evaluate_feed_health(
        observations, logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    check = _check(report, "feed_records")
    assert check.status == "fail" and check.metrics["problems"] == 3
    # The duplicate did not corrupt the judged volume.
    assert _check(report, "patient_volume").status == "pass"


def test_observation_and_config_validation():
    with pytest.raises(ValueError, match="row_count"):
        FeedObservation("Patient", LOGICAL_DATE, -1)
    with pytest.raises(ValueError, match="latest_record_at"):
        FeedObservation("Patient", LOGICAL_DATE, 10)
    with pytest.raises(ValueError, match="unknown feed"):
        FeedHealthConfig(freshness_sla_hours={"Platinum": 24.0})
    with pytest.raises(ValueError, match="volume ratios"):
        FeedHealthConfig(volume_warn_ratio=(0.3, 1.3))  # warn below fail


def test_alert_payload_severity_dedupe_and_aggregation():
    checks = [
        Check("patient_volume", "fail", "collapsed", {"row_count": 3}),
        Check("claim_freshness", "warn", "aging", {}),
        Check("gold_deadline", "pass", "fine", {}),
    ]
    payload = build_alert_payload(
        checks, logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert payload["severity"] == "critical"
    assert payload["schema_version"] == 1
    assert [a["check"] for a in payload["alerts"]] == [
        "patient_volume", "claim_freshness"
    ]
    assert payload["alerts"][0]["severity"] == "critical"
    assert payload["alerts"][1]["severity"] == "warning"
    json.dumps(payload)

    # Same breach re-evaluated later: same dedupe key. New breach: new key.
    again = build_alert_payload(
        checks, logical_date=LOGICAL_DATE,
        as_of=datetime(2026, 1, 15, 14, 0, tzinfo=timezone.utc),
    )
    assert again["dedupe_key"] == payload["dedupe_key"]
    other = build_alert_payload(
        checks[:1], logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert other["dedupe_key"] != payload["dedupe_key"]

    warn_only = build_alert_payload(
        checks[1:2], logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    assert warn_only["severity"] == "warning"
    assert build_alert_payload(
        checks[2:], logical_date=LOGICAL_DATE, as_of=AS_OF
    ) is None


def test_alert_combines_sla_and_feed_reports():
    from healthcare_de.monitoring import StageRun

    sla = evaluate_pipeline_sla(
        [StageRun("bronze", LOGICAL_DATE, "2026-01-15T00:05:00+00:00",
                  "2026-01-15T00:35:00+00:00")],
        logical_date=LOGICAL_DATE, as_of=AS_OF,
    )
    feeds = evaluate_feed_health(
        _healthy(), logical_date=LOGICAL_DATE, as_of=AS_OF
    )
    payload = alert_payload_for_reports(sla, feeds)
    assert payload["severity"] == "critical"
    names = {a["check"] for a in payload["alerts"]}
    assert "pipeline_deadline" in names
    assert not any(name.endswith("_volume") for name in names)

    other_day = evaluate_feed_health(
        _healthy(), logical_date="2026-01-16", as_of=AS_OF
    )
    with pytest.raises(ValueError, match="different logical dates"):
        alert_payload_for_reports(sla, other_day)


def test_cli_with_feed_input_writes_alert(tmp_path, capsys):
    runs = {"runs": [
        {"stage": stage, "logical_date": LOGICAL_DATE,
         "started_at": f"2026-01-15T0{hour}:05:00+00:00",
         "finished_at": f"2026-01-15T0{hour}:35:00+00:00",
         "status": "success", "attempt": 1}
        for hour, stage in enumerate(
            ("bronze", "silver", "gold", "quality"))
    ]}
    runs_path = tmp_path / "runs.json"
    runs_path.write_text(json.dumps(runs), encoding="utf-8")
    observations = [
        {"feed": o.feed, "logical_date": o.logical_date,
         "row_count": 0 if (o.feed == "Claim"
                            and o.logical_date == LOGICAL_DATE)
         else o.row_count,
         "latest_record_at": None if (o.feed == "Claim"
                                      and o.logical_date == LOGICAL_DATE)
         else o.latest_record_at.isoformat()}
        for o in _healthy()
    ]
    feed_path = tmp_path / "feeds.json"
    feed_path.write_text(
        json.dumps({"observations": observations}), encoding="utf-8"
    )
    assert len(load_feed_observations(feed_path)) == len(observations)

    out_dir = tmp_path / "out"
    code = main([
        "--input", str(runs_path), "--feed-input", str(feed_path),
        "--logical-date", LOGICAL_DATE,
        "--as-of", "2026-01-15T13:00:00+00:00",
        "--output-dir", str(out_dir),
    ])
    assert code == 1  # empty Claim feed fails despite healthy stages
    printed = json.loads(capsys.readouterr().out)
    assert printed["pipeline_sla"]["passed"] is True
    assert printed["feed_health"]["passed"] is False
    assert printed["alert"]["severity"] == "critical"
    assert (out_dir / "feed_health.json").exists()
    assert json.loads((out_dir / "alert.json").read_text()) == printed["alert"]


def test_defaults_pinned_to_contracts_and_docs():
    assert DEFAULT_FEED_FRESHNESS_SLA_HOURS["HL7 ADT"] == 1.0
    assert all(
        DEFAULT_FEED_FRESHNESS_SLA_HOURS[feed] == 24.0
        for feed in EXPECTED_FEEDS if feed != "HL7 ADT"
    )
    contracts = (ROOT / "contracts" / "README.md").read_text(encoding="utf-8")
    assert "24 h" in contracts and "1 h lateness" in contracts

    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert ("- [x] Monitoring/alerting: freshness + volume anomaly "
            "checks, alert payloads") in readme

    doc = (ROOT / "docs" / "monitoring.md").read_text(encoding="utf-8")
    for phrase in ("freshness", "volume", "median", "alert payload",
                   "dedupe_key", "critical"):
        assert phrase in doc.lower(), phrase
    assert "next roadmap" not in doc
