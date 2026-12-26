"""Pin the Terraform Unity Catalog module's governance posture.

Terraform is not assumed to be installed, so these tests check the HCL
invariants in plain Python: metastore with internal-only Delta Sharing,
catalog isolated to the one workspace, storage credential wrapping the
access connector identity (no keys), landing read-only, no data grants
(grants live in modules/unity-catalog-grants), schema names matching the
notebooks' widget defaults, and placeholders only under infra/.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
MODULE = INFRA / "modules" / "unity-catalog"
MAIN = (MODULE / "main.tf").read_text(encoding="utf-8")
VARIABLES = (MODULE / "variables.tf").read_text(encoding="utf-8")
OUTPUTS = (MODULE / "outputs.tf").read_text(encoding="utf-8")
VERSIONS = (MODULE / "versions.tf").read_text(encoding="utf-8")
EXAMPLE = (INFRA / "examples" / "unity-catalog" / "main.tf").read_text(
    encoding="utf-8"
)
README = (ROOT / "README.md").read_text(encoding="utf-8")
INFRA_README = (INFRA / "README.md").read_text(encoding="utf-8")


def test_module_files_exist_and_braces_balance():
    for name in ["main.tf", "variables.tf", "outputs.tf", "versions.tf", "README.md"]:
        assert (MODULE / name).is_file(), f"modules/unity-catalog/{name} missing"
    assert (INFRA / "examples" / "unity-catalog" / "main.tf").is_file()
    for path in sorted(INFRA.rglob("*.tf")):
        text = path.read_text(encoding="utf-8")
        assert text.count("{") == text.count("}"), f"unbalanced braces in {path}"


def test_provider_is_pinned():
    assert 'source  = "databricks/databricks"' in VERSIONS
    assert 'version = "~> 1.0"' in VERSIONS
    assert 'required_version = ">= 1.6.0"' in VERSIONS


def test_metastore_never_shares_externally_or_force_destroys():
    assert 'resource "databricks_metastore" "healthcare"' in MAIN
    assert 'delta_sharing_scope = "INTERNAL"' in MAIN
    # Metastore, catalog and schemas all refuse force-destroy.
    assert MAIN.count("force_destroy = false") == 3
    assert "force_destroy = true" not in MAIN


def test_metastore_assigned_with_healthcare_default_catalog():
    assert 'resource "databricks_metastore_assignment" "workspace"' in MAIN
    assert "metastore_id         = databricks_metastore.healthcare.id" in MAIN
    assert "default_catalog_name = var.catalog_name" in MAIN
    assert 'default     = "healthcare"' in VARIABLES


def test_storage_credential_is_managed_identity_not_a_key():
    assert 'resource "databricks_storage_credential" "access_connector"' in MAIN
    assert "azure_managed_identity {" in MAIN
    assert "access_connector_id = var.access_connector_id" in MAIN
    for forbidden in ["aws_iam_role", "azure_service_principal", "client_secret"]:
        assert forbidden not in MAIN


def test_external_locations_use_credential_and_keep_validation():
    assert 'resource "databricks_external_location" "container"' in MAIN
    assert "for_each = var.external_locations" in MAIN
    assert "credential_name = databricks_storage_credential.access_connector.name" in MAIN
    assert "read_only       = each.value.read_only" in MAIN
    # Validation enforces IAM-grant-first ordering; never skip it.
    assert "skip_validation" not in MAIN


def test_catalog_is_isolated_and_bound_to_the_workspace():
    assert 'isolation_mode = "ISOLATED"' in MAIN
    assert 'resource "databricks_workspace_binding" "catalog"' in MAIN
    assert 'binding_type   = "BINDING_TYPE_READ_WRITE"' in MAIN
    assert "securable_name = databricks_catalog.healthcare.name" in MAIN


def test_schemas_match_notebook_widget_defaults():
    # notebooks/01-03 default catalog=healthcare, schemas bronze/silver/
    # gold; the module must create exactly those (plus quarantine) or
    # the notebooks would not run against this catalog unchanged.
    for notebook, schema in [
        ("01_bronze_ingestion.py", "bronze"),
        ("02_silver_conformance.py", "silver"),
        ("03_gold_marts.py", "gold"),
    ]:
        text = (ROOT / "notebooks" / notebook).read_text(encoding="utf-8")
        assert '_widget("catalog", "healthcare")' in text
        assert f'"{schema}"' in text
        assert re.search(rf"^\s+{schema}\s+=", VARIABLES, re.MULTILINE), schema
    assert re.search(r"^\s+quarantine\s+=", VARIABLES, re.MULTILINE)
    assert 'resource "databricks_schema" "medallion"' in MAIN
    assert "for_each = var.schemas" in MAIN


def test_no_data_grants_yet():
    # Grants live in modules/unity-catalog-grants; this module creates
    # securables with an owner only, so applying it grants no access.
    assert "databricks_grants" not in MAIN
    assert "databricks_grant" not in MAIN
    assert "- [x] Unity Catalog governance: grants" in README


def test_variable_validations_guard_identifiers_and_urls():
    assert 'startswith(var.metastore_storage_root, "abfss://")' in VARIABLES
    assert "var.workspace_id > 0" in VARIABLES
    assert VARIABLES.count("^[a-z][a-z0-9_]*$") >= 3


def test_outputs_feed_governance_and_notebooks():
    for output in [
        "metastore_id",
        "catalog_name",
        "schema_names",
        "qualified_schema_names",
        "storage_credential_name",
        "external_location_names",
        "external_location_urls",
    ]:
        assert f'output "{output}"' in OUTPUTS, f"missing output {output}"


def test_example_wires_all_containers_with_landing_read_only():
    assert 'source = "../../modules/unity-catalog"' in EXAMPLE
    assert not re.search(r'backend\s+"', EXAMPLE)
    for container in ["landing", "bronze", "silver", "gold", "quarantine", "checkpoints"]:
        assert f"abfss://{container}@sthealthcare" in EXAMPLE, container
    landing = EXAMPLE.split("landing = {", 1)[1].split("\n    }", 1)[0]
    assert "read_only = true" in landing
    assert EXAMPLE.count("read_only = false") == 5
    # Placeholder identifiers only: literal <subscription-id>, zeroed host.
    assert "/subscriptions/<subscription-id>/" in EXAMPLE
    assert "adb-0000000000000000" in EXAMPLE


def test_no_credentials_or_real_identifiers_under_infra():
    guid = re.compile(
        r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
    )
    for path in sorted(INFRA.rglob("*")):
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        assert not guid.search(text), f"GUID-shaped value in {path}"
        for forbidden in [
            "subscription_id =",
            "tenant_id =",
            "client_secret",
            "access_key =",
            "connection_string =",
            "token =",
        ]:
            assert forbidden not in text, f"{forbidden!r} found in {path}"


def test_readmes_mark_unity_catalog_done_and_rest_open():
    assert "- [x] Terraform: Unity Catalog metastore, catalogs, schemas" in README
    assert "- [x] Terraform: IAM/roles" in README
    assert "| `modules/unity-catalog` | ✅ built |" in INFRA_README
