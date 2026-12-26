"""Pin the Unity Catalog grants module's minimum-necessary matrix.

Terraform is not assumed to be installed, so these tests parse the HCL
grant blocks in plain Python and assert the exact matrix: pipeline is
the only writer, engineers read silver/gold/quarantine (never raw
bronze), analysts and Power BI read gold only, the only file grant is
the pipeline reading landing, and nothing broad (ALL_PRIVILEGES,
MANAGE, account users) appears anywhere.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
MODULE = INFRA / "modules" / "unity-catalog-grants"
MAIN = (MODULE / "main.tf").read_text(encoding="utf-8")
VARIABLES = (MODULE / "variables.tf").read_text(encoding="utf-8")
OUTPUTS = (MODULE / "outputs.tf").read_text(encoding="utf-8")
VERSIONS = (MODULE / "versions.tf").read_text(encoding="utf-8")
MODULE_README = (MODULE / "README.md").read_text(encoding="utf-8")
EXAMPLE = (INFRA / "examples" / "unity-catalog-grants" / "main.tf").read_text(
    encoding="utf-8"
)
README = (ROOT / "README.md").read_text(encoding="utf-8")
INFRA_README = (INFRA / "README.md").read_text(encoding="utf-8")

PIPELINE = "var.pipeline_principal"
ENGINEERS = "var.data_engineers_principal"
ANALYSTS = "var.analysts_principal"
POWERBI = "var.powerbi_principal"

PIPELINE_PRIVILEGES = "local.pipeline_schema_privileges"
READ_PRIVILEGES = "local.read_schema_privileges"


def _grant_blocks(resource_name):
    """Return {principal_expr: privileges_expr} for one grants resource."""
    match = re.search(
        r'resource "databricks_grants" "' + resource_name + r'" \{(.*?)\n\}',
        MAIN,
        re.DOTALL,
    )
    assert match, f"databricks_grants.{resource_name} missing"
    pairs = re.findall(
        r"principal\s*=\s*(\S+)\s*\n\s*privileges\s*=\s*(\[[^\]]*\]|\S+)",
        match.group(1),
    )
    assert pairs, f"no grant blocks parsed in {resource_name}"
    assert len(pairs) == len({principal for principal, _ in pairs}), (
        f"duplicate principal in {resource_name}"
    )
    return dict(pairs)


def test_module_files_exist_and_braces_balance():
    for name in ["main.tf", "variables.tf", "outputs.tf", "versions.tf", "README.md"]:
        assert (MODULE / name).is_file(), f"modules/unity-catalog-grants/{name} missing"
    assert (INFRA / "examples" / "unity-catalog-grants" / "main.tf").is_file()
    for path in sorted(INFRA.rglob("*.tf")):
        text = path.read_text(encoding="utf-8")
        assert text.count("{") == text.count("}"), f"unbalanced braces in {path}"


def test_provider_is_pinned():
    assert 'source  = "databricks/databricks"' in VERSIONS
    assert 'version = "~> 1.0"' in VERSIONS
    assert 'required_version = ">= 1.6.0"' in VERSIONS


def test_privilege_sets_are_exactly_as_declared():
    assert (
        'pipeline_schema_privileges = ["USE_SCHEMA", "SELECT", "MODIFY", "CREATE_TABLE"]'
        in MAIN
    )
    assert 'read_schema_privileges     = ["USE_SCHEMA", "SELECT"]' in MAIN


def test_catalog_grant_is_traversal_only_for_every_principal():
    assert _grant_blocks("catalog") == {
        PIPELINE: '["USE_CATALOG"]',
        ENGINEERS: '["USE_CATALOG"]',
        ANALYSTS: '["USE_CATALOG"]',
        POWERBI: '["USE_CATALOG"]',
    }


def test_bronze_is_pipeline_only():
    # Raw payloads: no human principal, not even engineers.
    assert _grant_blocks("bronze") == {PIPELINE: PIPELINE_PRIVILEGES}


def test_silver_and_quarantine_are_pipeline_write_engineers_read():
    expected = {PIPELINE: PIPELINE_PRIVILEGES, ENGINEERS: READ_PRIVILEGES}
    assert _grant_blocks("silver") == expected
    assert _grant_blocks("quarantine") == expected


def test_gold_is_the_only_analyst_and_bi_surface():
    assert _grant_blocks("gold") == {
        PIPELINE: PIPELINE_PRIVILEGES,
        ENGINEERS: READ_PRIVILEGES,
        ANALYSTS: READ_PRIVILEGES,
        POWERBI: READ_PRIVILEGES,
    }


def test_only_file_grant_is_pipeline_reading_landing():
    assert _grant_blocks("landing_external_location") == {
        PIPELINE: '["READ_FILES"]'
    }
    # No other external-location or storage-credential grants exist, so
    # direct file access cannot bypass table grants / PHI masking.
    assert MAIN.count('resource "databricks_grants"') == 6
    assert '"WRITE_FILES"' not in MAIN
    assert "storage_credential" not in MAIN


def test_nothing_broad_is_granted_anywhere():
    for broad in ["ALL_PRIVILEGES", "MANAGE", "account users", "CREATE_EXTERNAL"]:
        # Mentions in comments explaining the absence are fine; a grant
        # block using them is not.
        assert f'"{broad}"' not in MAIN
    # MODIFY / CREATE_TABLE appear only inside the pipeline privilege
    # set definition, never in a grant block directly.
    assert MAIN.count('"MODIFY"') == 1
    assert MAIN.count('"CREATE_TABLE"') == 1


def test_principals_are_distinct_placeholders():
    defaults = re.findall(r'default\s*=\s*"(healthcare-[a-z-]+)"', VARIABLES)
    assert defaults == [
        "healthcare-pipeline",
        "healthcare-data-engineers",
        "healthcare-analysts",
        "healthcare-powerbi",
    ]
    assert len(set(defaults)) == 4


def test_outputs_mirror_the_matrix():
    for securable in ["catalog", "bronze", "silver", "gold", "quarantine",
                      "landing_external_location"]:
        assert f"{securable} = {{" in OUTPUTS
    assert OUTPUTS.count("local.pipeline_schema_privileges") == 4
    assert OUTPUTS.count("local.read_schema_privileges") == 5
    assert 'output "writer_principal"' in OUTPUTS


def test_example_uses_placeholders_only():
    assert 'source = "../../modules/unity-catalog-grants"' in EXAMPLE
    assert "adb-0000000000000000" in EXAMPLE
    for text in [MAIN, VARIABLES, OUTPUTS, EXAMPLE]:
        assert not re.search(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-", text)


def test_docs_and_roadmap_reflect_grants():
    assert "- [x] Unity Catalog governance: grants" in README
    assert "- [x] Unity Catalog governance: row filters / PHI column masking" in README
    assert "modules/unity-catalog-grants" in INFRA_README
    assert "Authoritative grants" in MODULE_README
    assert "gold only" in MODULE_README
