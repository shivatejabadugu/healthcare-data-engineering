"""dbt gold models must agree with the Python gold marts.

dbt itself is not a test dependency, so this renders the model SQL the
way dbt would for a local adapter (ref/source -> table, macro expanded)
and executes it in SQLite against a seeded silver layer, then compares
row-for-row with healthcare_de.gold on the same facts. If the SQL and
the Python definitions ever drift, this fails.
"""

import re
import sqlite3
from decimal import Decimal
from pathlib import Path

from healthcare_de.gold import ClaimFact, EncounterFact, patient_360, pmpm, readmissions
from healthcare_de.silver import PatientVersion

ROOT = Path(__file__).resolve().parents[1]
DBT = ROOT / "dbt"

PATIENTS = [
    # patient_key, patient_id, given, family, birth, gender, is_current
    ("pat-1:v2", "pat-1", "Ada", "Lovelace", "1990-01-01", "female", 1),
    ("pat-1:v1", "pat-1", "Ada", "Byron", "1990-01-01", "female", 0),
    ("pat-2:v1", "pat-2", "Alan", "Turing", "1985-06-23", "male", 1),
    ("pat-3:v1", "pat-3", "Grace", "Hopper", "1978-12-09", "female", 1),
]
ENCOUNTERS = [
    # encounter_id, patient_id, class, start, end, reason
    ("enc-1", "pat-1", "IMP", "2026-01-01", "2026-01-05", "Heart failure"),
    ("enc-2", "pat-1", "IMP", "2026-01-20", "2026-01-22", "Heart failure"),  # 15d readmit
    ("enc-3", "pat-1", "AMB", "2026-02-01", "2026-02-01", "Checkup"),
    ("enc-4", "pat-2", "IMP", "2026-01-03", "2026-01-04", "Pneumonia"),
    ("enc-5", "pat-2", "IMP", "2026-01-04", "2026-01-06", "Pneumonia"),  # same-day transfer
    ("enc-6", "pat-9", "IMP", "2026-01-10", "2026-01-11", "Orphan fact"),
]
CLAIMS = [
    ("clm-1", "pat-1", "enc-1", "2026-01", 1000.00),
    ("clm-2", "pat-1", "enc-2", "2026-01", 500.50),
    ("clm-3", "pat-2", "enc-4", "2026-02", 300.00),
]


def render(sql: str) -> str:
    sql = re.sub(r"\{\{\s*source\('silver',\s*'(\w+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*ref\('(\w+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(
        r"\{\{\s*date_diff_days\('([\w.]+)',\s*'([\w.]+)'\)\s*\}\}",
        r"cast(julianday(\2) - julianday(\1) as integer)",
        sql,
    )
    assert "{{" not in sql, f"unrendered jinja left in: {sql}"
    return sql


def build_db() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(
        """
        create table dim_patient (patient_key text, patient_id text, given_name text,
            family_name text, birth_date text, gender text, is_current integer);
        create table fact_encounter (encounter_id text, patient_id text,
            encounter_class text, start_date text, end_date text, reason text);
        create table fact_claim (claim_id text, patient_id text, encounter_id text,
            service_month text, total real);
        """
    )
    db.executemany("insert into dim_patient values (?,?,?,?,?,?,?)", PATIENTS)
    db.executemany("insert into fact_encounter values (?,?,?,?,?,?)", ENCOUNTERS)
    db.executemany("insert into fact_claim values (?,?,?,?,?)", CLAIMS)
    for model in sorted((DBT / "models/staging").glob("*.sql")) + sorted(
        (DBT / "models/marts").glob("*.sql")
    ):
        db.execute(f"create table {model.stem} as {render(model.read_text())}")
    return db


def python_marts():
    dim = [
        PatientVersion(
            patient_key=k, patient_id=pid, given_name=g, family_name=f,
            birth_date=b, gender=gender, is_current=bool(cur),
            effective_from="2026-01-01", effective_to=None, source_system="test",
        )
        for k, pid, g, f, b, gender, cur in PATIENTS
    ]
    encounters = [EncounterFact(*e) for e in ENCOUNTERS]
    claims = [
        ClaimFact(cid, pid, eid, month, Decimal(str(total)))
        for cid, pid, eid, month, total in CLAIMS
    ]
    return dim, encounters, claims


def test_dbt_project_structure():
    for rel in [
        "dbt_project.yml", "profiles.yml.example", "models/sources.yml",
        "models/marts/schema.yml", "macros/date_diff_days.sql",
        "tests/assert_pmpm_reconciles_to_claims.sql",
        "tests/assert_readmission_window.sql",
        "tests/assert_patient_360_covers_current_patients.sql",
    ]:
        assert (DBT / rel).exists(), rel
    schema = (DBT / "models/marts/schema.yml").read_text()
    for mart in ("mart_patient_360", "mart_pmpm", "mart_readmissions"):
        assert mart in schema and "unique" in schema and "not_null" in schema


def test_patient_360_sql_matches_python():
    db = build_db()
    rows = [dict(r) for r in db.execute("select * from mart_patient_360 order by patient_id")]
    dim, encounters, claims = python_marts()
    expected = patient_360(dim, encounters, claims)
    assert [r["patient_id"] for r in rows] == [r["patient_id"] for r in expected]
    for sql_row, py_row in zip(rows, expected):
        for key in ("encounter_count", "inpatient_count", "distinct_conditions",
                    "last_encounter_date", "claim_count"):
            assert sql_row[key] == py_row[key], (key, sql_row, py_row)
        assert abs(sql_row["total_claim_cost"] - float(py_row["total_claim_cost"])) < 0.005
        assert abs(sql_row["avg_claim_cost"] - float(py_row["avg_claim_cost"])) < 0.01
    # Fan-out guard: pat-1 has 3 encounters x 2 claims; cost stays 1500.50.
    assert rows[0]["total_claim_cost"] == 1500.50


def test_pmpm_sql_matches_python():
    db = build_db()
    rows = [dict(r) for r in db.execute("select * from mart_pmpm order by service_month")]
    _, _, claims = python_marts()
    expected = pmpm(claims, member_count=3)
    assert len(rows) == len(expected)
    for sql_row, py_row in zip(rows, expected):
        assert sql_row["service_month"] == py_row["service_month"]
        assert sql_row["claim_count"] == py_row["claim_count"]
        assert sql_row["member_months"] == py_row["member_months"]
        assert abs(sql_row["pmpm"] - float(py_row["pmpm"])) < 0.01


def test_readmissions_sql_matches_python():
    db = build_db()
    rows = [dict(r) for r in db.execute("select * from mart_readmissions")]
    _, encounters, _ = python_marts()
    expected = readmissions(encounters)
    assert rows == expected
    assert rows[0]["days_since_discharge"] == 15


def test_singular_tests_pass_on_seeded_data():
    db = build_db()
    for test in sorted((DBT / "tests").glob("*.sql")):
        failures = db.execute(render(test.read_text())).fetchall()
        assert failures == [], f"{test.name} returned {failures}"
