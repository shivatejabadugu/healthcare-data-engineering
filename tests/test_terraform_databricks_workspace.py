"""Pin the Terraform Databricks workspace module's security posture.

Terraform is not assumed to be installed, so these tests check the HCL
invariants in plain Python: premium SKU (Unity Catalog requires it),
VNet injection into delegated subnets, secure cluster connectivity (no
public IPs), public network access disabled with a Private Link
endpoint for the UI/API, a system-assigned access connector instead of
keys, and placeholders only — no credentials or GUIDs under infra/.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
MODULE = INFRA / "modules" / "databricks-workspace"
MAIN = (MODULE / "main.tf").read_text(encoding="utf-8")
VARIABLES = (MODULE / "variables.tf").read_text(encoding="utf-8")
OUTPUTS = (MODULE / "outputs.tf").read_text(encoding="utf-8")
VERSIONS = (MODULE / "versions.tf").read_text(encoding="utf-8")
EXAMPLE = (INFRA / "examples" / "databricks-workspace" / "main.tf").read_text(
    encoding="utf-8"
)
README = (ROOT / "README.md").read_text(encoding="utf-8")
INFRA_README = (INFRA / "README.md").read_text(encoding="utf-8")


def test_module_files_exist_and_braces_balance():
    for name in ["main.tf", "variables.tf", "outputs.tf", "versions.tf", "README.md"]:
        assert (MODULE / name).is_file(), f"modules/databricks-workspace/{name} missing"
    assert (INFRA / "examples" / "databricks-workspace" / "main.tf").is_file()
    for path in sorted(INFRA.rglob("*.tf")):
        text = path.read_text(encoding="utf-8")
        assert text.count("{") == text.count("}"), f"unbalanced braces in {path}"


def test_provider_is_pinned():
    assert 'source  = "hashicorp/azurerm"' in VERSIONS
    assert 'version = "~> 4.0"' in VERSIONS
    assert 'required_version = ">= 1.6.0"' in VERSIONS


def test_sku_is_premium_only():
    # Unity Catalog, row filters/masking and audit logs are premium-only;
    # the variable must refuse standard/trial rather than merely default.
    assert 'default     = "premium"' in VARIABLES
    assert 'contains(["premium"], var.sku)' in VARIABLES
    assert "sku                         = var.sku" in MAIN


def test_workspace_has_no_public_endpoint_or_cluster_ips():
    assert "public_network_access_enabled = false" in MAIN
    assert "no_public_ip = true" in MAIN


def test_vnet_injection_into_delegated_subnets():
    # Both Databricks subnets delegated, both NSG-associated, and the
    # workspace wired to exactly those subnets/associations.
    assert MAIN.count('"Microsoft.Databricks/workspaces"') == 2
    assert MAIN.count('"Microsoft.Network/virtualNetworks/subnets/join/action"') == 2
    for wiring in [
        "virtual_network_id  = azurerm_virtual_network.lakehouse.id",
        "public_subnet_name  = azurerm_subnet.public.name",
        "private_subnet_name = azurerm_subnet.private.name",
        "azurerm_subnet_network_security_group_association.public.id",
        "azurerm_subnet_network_security_group_association.private.id",
    ]:
        assert wiring in MAIN, f"workspace missing VNet wiring: {wiring}"


def test_private_endpoint_covers_ui_api_with_privatelink_dns():
    assert 'subresource_names              = ["databricks_ui_api"]' in MAIN
    assert "is_manual_connection           = false" in MAIN
    assert '"privatelink.azuredatabricks.net"' in MAIN
    assert "registration_enabled = false" in MAIN
    assert "subnet_id           = azurerm_subnet.private_endpoint.id" in MAIN


def test_access_connector_is_managed_identity_not_a_key():
    assert 'resource "azurerm_databricks_access_connector" "lakehouse"' in MAIN
    assert 'type = "SystemAssigned"' in MAIN
    # DBFS root firewalled and authenticated via the connector.
    assert "default_storage_firewall_enabled = true" in MAIN
    assert "access_connector_id              = azurerm_databricks_access_connector.lakehouse.id" in MAIN


def test_subnet_prefix_defaults_are_inside_vnet_space():
    assert 'default     = ["10.40.0.0/16"]' in VARIABLES
    for prefix in ["10.40.1.0/24", "10.40.2.0/24", "10.40.3.0/24"]:
        assert f'default     = "{prefix}"' in VARIABLES
    assert VARIABLES.count("can(cidrhost(") >= 4


def test_outputs_feed_later_modules():
    for output in [
        "workspace_id",
        "workspace_name",
        "workspace_url",
        "access_connector_id",
        "access_connector_principal_id",
        "virtual_network_id",
        "public_subnet_id",
        "private_subnet_id",
        "private_endpoint_id",
    ]:
        assert f'output "{output}"' in OUTPUTS, f"missing output {output}"
    # The principal is what the IAM module grants on storage.
    assert "identity[0].principal_id" in OUTPUTS


def test_example_wires_module_with_placeholders_only():
    assert 'source = "../../modules/databricks-workspace"' in EXAMPLE
    assert "features {}" in EXAMPLE
    # No backend block: state config is per-environment, never committed.
    assert not re.search(r'backend\s+"', EXAMPLE)
    # Example names are placeholder-shaped via the suffix variable.
    assert '"dbw-healthcare-${var.name_suffix}"' in EXAMPLE
    assert '"rg-healthcare-dbw-managed-${var.name_suffix}"' in EXAMPLE


def test_no_credentials_or_real_identifiers_under_infra():
    guid = re.compile(
        r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
    )
    for path in sorted(INFRA.rglob("*")):
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        assert not guid.search(text), f"GUID-shaped value (subscription/tenant ID?) in {path}"
        for forbidden in [
            "subscription_id =",
            "tenant_id =",
            "client_secret",
            "access_key =",
            "connection_string =",
        ]:
            assert forbidden not in text, f"{forbidden!r} found in {path}"


def test_readmes_mark_workspace_done_and_rest_open():
    assert "- [x] Terraform: Databricks workspace module" in README
    for still_open in [
        "- [ ] Terraform: Unity Catalog metastore, catalogs, schemas",
        "- [ ] Terraform: IAM/roles",
    ]:
        assert still_open in README
    assert "| `modules/databricks-workspace` | ✅ built |" in INFRA_README
