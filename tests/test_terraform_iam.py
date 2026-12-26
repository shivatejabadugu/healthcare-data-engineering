"""Pin the Terraform IAM module's least-privilege posture.

Terraform is not assumed to be installed, so these tests check the HCL
invariants in plain Python: container-scoped data-plane grants only,
landing writable by the ingestion identity alone, no direct human
storage access (break-glass read-only and off by default), managed
identities instead of secrets, and placeholders only under infra/.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
MODULE = INFRA / "modules" / "iam"
MAIN = (MODULE / "main.tf").read_text(encoding="utf-8")
VARIABLES = (MODULE / "variables.tf").read_text(encoding="utf-8")
OUTPUTS = (MODULE / "outputs.tf").read_text(encoding="utf-8")
VERSIONS = (MODULE / "versions.tf").read_text(encoding="utf-8")
EXAMPLE = (INFRA / "examples" / "iam" / "main.tf").read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")
INFRA_README = (INFRA / "README.md").read_text(encoding="utf-8")
STORAGE_OUTPUTS = (INFRA / "modules" / "storage" / "outputs.tf").read_text(
    encoding="utf-8"
)

CONTAINERS = ["landing", "bronze", "silver", "gold", "quarantine", "checkpoints"]
WRITABLE = ["bronze", "silver", "gold", "quarantine", "checkpoints"]


def test_module_files_exist_and_braces_balance():
    for name in ["main.tf", "variables.tf", "outputs.tf", "versions.tf", "README.md"]:
        assert (MODULE / name).is_file(), f"modules/iam/{name} missing"
    assert (INFRA / "examples" / "iam" / "main.tf").is_file()
    for path in sorted(INFRA.rglob("*.tf")):
        text = path.read_text(encoding="utf-8")
        assert text.count("{") == text.count("}"), f"unbalanced braces in {path}"


def test_provider_is_pinned():
    assert 'source  = "hashicorp/azurerm"' in VERSIONS
    assert 'version = "~> 4.0"' in VERSIONS
    assert 'required_version = ">= 1.6.0"' in VERSIONS


def test_only_data_plane_roles_are_granted():
    roles = re.findall(r'role_definition_name = "([^"]+)"', MAIN)
    assert roles, "no role assignments found"
    assert set(roles) == {"Storage Blob Data Reader", "Storage Blob Data Contributor"}
    # No management-plane or key access anywhere: shared keys stay dead.
    for forbidden in ['"Owner"', '"Contributor"', "Key Operator", "Storage Account Contributor"]:
        assert forbidden not in MAIN


def test_grants_are_container_scoped_except_break_glass():
    scopes = re.findall(r"^\s+scope\s+= (.+)$", MAIN, re.MULTILINE)
    assert scopes.count('var.container_ids["landing"]') == 3
    assert scopes.count("each.value") == 2  # connector + pipeline medallion
    # Account scope appears exactly once: the optional break-glass read.
    assert scopes.count("var.storage_account_id") == 1


def test_landing_writable_by_ingestion_alone():
    # The writable set excludes landing for connector and pipeline.
    writable = re.search(r"writable_containers = \[([^\]]+)\]", MAIN).group(1)
    for name in WRITABLE:
        assert f'"{name}"' in writable
    assert '"landing"' not in writable
    # Landing: connector Reader, pipeline Reader, ingestion Contributor.
    assert MAIN.count('scope                = var.container_ids["landing"]') == 3
    ingestion = re.search(
        r'resource "azurerm_role_assignment" "ingestion_landing_write" \{(.*?)\n\}',
        MAIN, re.DOTALL,
    ).group(1)
    assert 'role_definition_name = "Storage Blob Data Contributor"' in ingestion
    assert "azurerm_user_assigned_identity.ingestion.principal_id" in ingestion
    for block in ["connector_landing_read", "pipeline_landing_read"]:
        body = re.search(
            rf'resource "azurerm_role_assignment" "{block}" \{{(.*?)\n\}}',
            MAIN, re.DOTALL,
        ).group(1)
        assert 'role_definition_name = "Storage Blob Data Reader"' in body


def test_connector_grant_uses_workspace_module_principal():
    assert MAIN.count("principal_id         = var.access_connector_principal_id") == 2
    assert "access_connector_principal_id" in VARIABLES
    # GUID validation guards the principal ID input.
    assert "{8}-[0-9a-fA-F]{4}" in VARIABLES


def test_managed_identities_not_secrets():
    assert MAIN.count('resource "azurerm_user_assigned_identity"') == 2
    for forbidden in ["client_secret", "password", "azurerm_storage_account"]:
        assert forbidden not in MAIN
    assert MAIN.count("skip_service_principal_aad_check = true") == 5


def test_break_glass_is_optional_read_only_and_off_by_default():
    assert 'default     = ""' in VARIABLES
    assert 'count = var.platform_admin_group_principal_id == "" ? 0 : 1' in MAIN
    body = re.search(
        r'resource "azurerm_role_assignment" "platform_admin_break_glass" \{(.*?)\n\}',
        MAIN, re.DOTALL,
    ).group(1)
    assert 'role_definition_name = "Storage Blob Data Reader"' in body
    # Example keeps it off: no human grant in the example deployment.
    assert 'platform_admin_group_principal_id = ""' in EXAMPLE


def test_container_ids_contract_matches_storage_module():
    # IAM requires exactly the containers storage creates, and storage
    # now outputs their IDs for container-scoped assignments.
    assert 'output "container_ids"' in STORAGE_OUTPUTS
    for name in CONTAINERS:
        assert f'"{name}"' in VARIABLES
        assert f'"{name}"' in EXAMPLE
    assert 'startswith(var.container_ids[name], "/subscriptions/")' in VARIABLES


def test_outputs_feed_compute_and_audit():
    for output in [
        "ingestion_identity_principal_id",
        "ingestion_identity_client_id",
        "pipeline_identity_principal_id",
        "pipeline_identity_client_id",
        "role_assignment_ids",
    ]:
        assert f'output "{output}"' in OUTPUTS


def test_placeholders_only_no_real_identifiers():
    for text in [MAIN, VARIABLES, OUTPUTS, EXAMPLE]:
        assert not re.search(
            r"/subscriptions/[0-9a-f]{8}-[0-9a-f]{4}-", text
        ), "real subscription ID committed"
    assert "<subscription-id>" in EXAMPLE
    # No GUID committed even as a placeholder: the connector principal
    # ID is a required example variable with no default.
    assert 'variable "access_connector_principal_id"' in EXAMPLE
    assert not re.search(
        r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b",
        EXAMPLE,
    )


def test_readmes_record_iam_built():
    assert "- [x] Terraform: IAM/roles" in README
    assert "`modules/iam` | ✅ built" in INFRA_README
    # The next roadmap item (Delta DDL + maintenance) has since landed.
    assert "- [x] Delta Lake table DDL" in README
