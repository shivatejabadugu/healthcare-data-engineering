"""Pin the Unity Catalog PHI mask / row-filter pack to the DDL + grants.

No Databricks workspace is available in tests, so these parse the SQL
in plain Python and assert the exact policy: only the break-glass
group sees raw PHI, every masked/filtered column exists in the Delta
DDL with a matching type, silver/gold function copies cannot drift,
EXECUTE grants mirror the grant matrix principals, and gold/bronze
non-attachments are deliberate and documented.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SQL = (ROOT / "sql" / "governance" / "01_phi_masks_and_row_filters.sql").read_text(
    encoding="utf-8"
)
GOV_README = (ROOT / "sql" / "governance" / "README.md").read_text(encoding="utf-8")
DDL = "\n".join(
    (ROOT / "sql" / "delta" / name).read_text(encoding="utf-8")
    for name in ["01_bronze.sql", "02_silver.sql", "03_gold.sql"]
)
GRANTS_VARIABLES = (
    ROOT / "infra" / "modules" / "unity-catalog-grants" / "variables.tf"
).read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")
ARCHITECTURE = (ROOT / "docs" / "architecture.md").read_text(encoding="utf-8")

PRIVILEGED_GROUP = "healthcare-phi-unmasked"

# (table, column, mask function) -- the complete attachment set.
EXPECTED_MASKS = {
    ("healthcare.silver.dim_patient", "patient_id", "healthcare.silver.mask_phi_patient_id"),
    ("healthcare.silver.dim_patient", "given_name", "healthcare.silver.mask_phi_name"),
    ("healthcare.silver.dim_patient", "family_name", "healthcare.silver.mask_phi_name"),
    ("healthcare.silver.dim_patient", "birth_date", "healthcare.silver.mask_phi_birth_date"),
    ("healthcare.silver.quarantine_patient", "natural_key", "healthcare.silver.mask_phi_patient_id"),
    ("healthcare.silver.quarantine_fact", "natural_key", "healthcare.silver.mask_phi_patient_id"),
    ("healthcare.gold.patient_360", "patient_id", "healthcare.gold.mask_phi_patient_id"),
    ("healthcare.gold.patient_360", "given_name", "healthcare.gold.mask_phi_name"),
    ("healthcare.gold.patient_360", "family_name", "healthcare.gold.mask_phi_name"),
    ("healthcare.gold.patient_360", "birth_date", "healthcare.gold.mask_phi_birth_date"),
    ("healthcare.gold.readmissions", "patient_id", "healthcare.gold.mask_phi_patient_id"),
    ("healthcare.gold.readmissions", "index_discharge_date", "healthcare.gold.mask_phi_service_date"),
    ("healthcare.gold.readmissions", "readmission_date", "healthcare.gold.mask_phi_service_date"),
}

EXPECTED_ROW_FILTERS = {
    ("healthcare.silver.dim_patient", "healthcare.silver.current_patient_only", "is_current"),
    ("healthcare.silver.quarantine_patient", "healthcare.silver.recent_quarantine_only", "ingested_at"),
    ("healthcare.silver.quarantine_fact", "healthcare.silver.recent_quarantine_only", "ingested_at"),
}

MASK_FUNCTIONS = [
    "mask_phi_name",
    "mask_phi_patient_id",
    "mask_phi_birth_date",
    "mask_phi_service_date",
]


def _function_bodies():
    """Return {(schema, name): (arg_type, return_type, body)}."""
    found = {}
    pattern = re.compile(
        r"CREATE OR REPLACE FUNCTION healthcare\.(silver|gold)\.(\w+)"
        r"\(\w+ (\w+)\)\s+RETURNS (\w+)\s+RETURN (.*?);\n",
        re.DOTALL,
    )
    for schema, name, arg_type, return_type, body in pattern.findall(SQL):
        assert (schema, name) not in found, f"duplicate function {schema}.{name}"
        found[(schema, name)] = (arg_type, return_type, " ".join(body.split()))
    return found


def _ddl_columns():
    """Return {table: {column: type}} parsed from the Delta DDL."""
    tables = {}
    for table, block in re.findall(
        r"CREATE TABLE IF NOT EXISTS (healthcare\.\w+\.\w+) \((.*?)\n\)\nUSING DELTA",
        DDL,
        re.DOTALL,
    ):
        columns = {}
        for line in block.splitlines():
            match = re.match(r"\s+(\w+)\s+([A-Z]+(?:\([\d,]+\))?)", line)
            if match and match.group(1) != "CONSTRAINT":
                columns[match.group(1)] = match.group(2)
        tables[table] = columns
    return tables


def test_only_break_glass_group_sees_raw_phi():
    groups = set(re.findall(r"is_account_group_member\('([^']+)'\)", SQL))
    assert groups == {PRIVILEGED_GROUP}
    # Workspace-local is_member() must not be used for UC policy.
    assert not re.search(r"(?<!account_group_)(?<!_)is_member\(", SQL)
    for human in ["healthcare-data-engineers", "healthcare-analysts", "healthcare-powerbi"]:
        assert f"is_account_group_member('{human}')" not in SQL


def test_mask_attachments_are_exactly_the_policy():
    found = set(
        re.findall(
            r"ALTER TABLE (healthcare\.\w+\.\w+)\s+ALTER COLUMN (\w+) "
            r"SET MASK (healthcare\.\w+\.\w+);",
            SQL,
        )
    )
    assert found == EXPECTED_MASKS


def test_row_filter_attachments_are_exactly_the_policy():
    found = set(
        re.findall(
            r"ALTER TABLE (healthcare\.\w+\.\w+)\s+SET ROW FILTER "
            r"(healthcare\.\w+\.\w+) ON \((\w+)\);",
            SQL,
        )
    )
    assert found == EXPECTED_ROW_FILTERS
    # No gold row filter: full-population aggregates must not lose rows.
    assert not any(table.startswith("healthcare.gold.") for table, _, _ in found)


def test_every_attachment_targets_a_real_ddl_column_of_matching_type():
    tables = _ddl_columns()
    bodies = _function_bodies()
    for table, column, function in EXPECTED_MASKS:
        assert column in tables[table], f"{table}.{column} not in DDL"
        schema, name = function.split(".")[1], function.split(".")[2]
        arg_type, return_type, _ = bodies[(schema, name)]
        # A column mask must accept and return the column's own type.
        assert arg_type == return_type == tables[table][column], (
            f"{function} is {arg_type}->{return_type}, "
            f"{table}.{column} is {tables[table][column]}"
        )
    for table, _function, column in EXPECTED_ROW_FILTERS:
        assert column in tables[table], f"{table}.{column} not in DDL"


def test_silver_and_gold_mask_copies_cannot_drift():
    bodies = _function_bodies()
    for name in MASK_FUNCTIONS:
        assert bodies[("silver", name)] == bodies[("gold", name)], name
    # Row-filter functions exist once, in silver, returning BOOLEAN.
    assert bodies[("silver", "current_patient_only")][1] == "BOOLEAN"
    assert bodies[("silver", "recent_quarantine_only")][1] == "BOOLEAN"
    assert ("gold", "current_patient_only") not in bodies


def test_mask_semantics():
    bodies = _function_bodies()
    assert "'***MASKED***'" in bodies[("silver", "mask_phi_name")][2]
    pseudonym = bodies[("silver", "mask_phi_patient_id")][2]
    assert "sha2(value, 256)" in pseudonym and "'pat-'" in pseudonym
    assert "make_date(year(value), 1, 1)" in bodies[("silver", "mask_phi_birth_date")][2]
    assert (
        "make_date(year(value), month(value), 1)"
        in bodies[("silver", "mask_phi_service_date")][2]
    )
    # NULLs stay NULL instead of becoming masked sentinel values.
    for name in MASK_FUNCTIONS:
        assert "WHEN value IS NULL THEN NULL" in bodies[("silver", name)][2]
    assert "OR is_current" in bodies[("silver", "current_patient_only")][2]
    assert "INTERVAL 90 DAYS" in bodies[("silver", "recent_quarantine_only")][2]


def test_execute_grants_mirror_grant_matrix_principals():
    grants = {}
    for function, principal in re.findall(
        r"GRANT EXECUTE ON FUNCTION (healthcare\.\w+\.\w+) TO `([^`]+)`;", SQL
    ):
        grants.setdefault(function, set()).add(principal)
    silver_readers = {"healthcare-pipeline", "healthcare-data-engineers"}
    gold_readers = silver_readers | {"healthcare-analysts", "healthcare-powerbi"}
    for name in MASK_FUNCTIONS + ["current_patient_only", "recent_quarantine_only"]:
        assert grants[f"healthcare.silver.{name}"] == silver_readers, name
    for name in MASK_FUNCTIONS:
        assert grants[f"healthcare.gold.{name}"] == gold_readers, name
    assert len(grants) == 10
    # Placeholder principals match the grants module defaults.
    for principal in gold_readers:
        assert f'default     = "{principal}"' in GRANTS_VARIABLES


def test_deliberate_non_attachments_are_documented():
    for text in [SQL, GOV_README]:
        assert "gold.pmpm" in text
        assert "bronze" in text
    assert "healthcare.gold.pmpm" not in re.findall(
        r"ALTER TABLE (healthcare\.\w+\.\w+)", SQL
    )
    assert not any(
        table.startswith("healthcare.bronze.")
        for table in re.findall(r"ALTER TABLE (healthcare\.\w+\.\w+)", SQL)
    )


def test_pipeline_must_be_privileged_before_applying():
    # The SCD2 MERGE corruption warning is load-bearing documentation.
    for text in [SQL, GOV_README]:
        assert "healthcare-phi-unmasked" in text
        assert "pipeline" in text.lower()
    assert "BEFORE" in SQL
    assert "DROP MASK" in SQL and "DROP ROW FILTER" in GOV_README


def test_no_secrets_or_real_identifiers():
    for text in [SQL, GOV_README]:
        lowered = text.lower()
        for forbidden in ["password", "secret", "token", "azuredatabricks.net", "subscription"]:
            assert forbidden not in lowered


def test_readme_and_architecture_reflect_completion():
    assert "- [x] Unity Catalog governance: row filters / PHI column masking" in README
    assert "sql/governance" in README
    assert "PHI column" in ARCHITECTURE
    assert "PHI" not in ARCHITECTURE.split("Not built yet:")[-1]
