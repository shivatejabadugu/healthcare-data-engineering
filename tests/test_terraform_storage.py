"""Pin the Terraform storage module's security posture to the code.

Terraform is not assumed to be installed, so these tests check the HCL
invariants in plain Python: ADLS Gen2 (hierarchical namespace), private
medallion containers, identity-only access (no shared keys), firewall
default-deny, lifecycle rules that never delete Delta table files, and
placeholders only — no credentials, subscription IDs, or GUIDs anywhere
under infra/.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
MODULE = INFRA / "modules" / "storage"
MAIN = (MODULE / "main.tf").read_text(encoding="utf-8")
VARIABLES = (MODULE / "variables.tf").read_text(encoding="utf-8")
OUTPUTS = (MODULE / "outputs.tf").read_text(encoding="utf-8")
VERSIONS = (MODULE / "versions.tf").read_text(encoding="utf-8")
EXAMPLE = (INFRA / "examples" / "storage" / "main.tf").read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")


def _all_infra_text() -> dict[Path, str]:
    return {
        path: path.read_text(encoding="utf-8")
        for path in sorted(INFRA.rglob("*"))
        if path.is_file()
    }


def test_module_files_exist_and_braces_balance():
    for name in ["main.tf", "variables.tf", "outputs.tf", "versions.tf", "README.md"]:
        assert (MODULE / name).is_file(), f"modules/storage/{name} missing"
    assert (INFRA / "README.md").is_file()
    assert (INFRA / "examples" / "storage" / "main.tf").is_file()
    for path, text in _all_infra_text().items():
        if path.suffix == ".tf":
            assert text.count("{") == text.count("}"), f"unbalanced braces in {path}"


def test_provider_is_pinned():
    assert 'source  = "hashicorp/azurerm"' in VERSIONS
    assert 'version = "~> 4.0"' in VERSIONS
    assert 'required_version = ">= 1.6.0"' in VERSIONS


def test_account_is_adls_gen2_with_hardening():
    for setting in [
        'account_kind             = "StorageV2"',
        "is_hns_enabled = true",
        'min_tls_version                 = "TLS1_2"',
        "https_traffic_only_enabled      = true",
        "allow_nested_items_to_be_public = false",
        "cross_tenant_replication_enabled = false",
        "versioning_enabled = true",
    ]:
        assert setting in MAIN, f"storage account missing: {setting}"


def test_access_is_identity_only_no_shared_keys():
    assert "shared_access_key_enabled       = false" in MAIN
    assert "default_to_oauth_authentication = true" in MAIN


def test_firewall_defaults_to_deny():
    assert 'default_action             = "Deny"' in MAIN
    assert 'bypass                     = ["AzureServices"]' in MAIN
    assert "virtual_network_subnet_ids = var.allowed_subnet_ids" in MAIN
    assert "ip_rules                   = var.allowed_ip_ranges" in MAIN
    # The variable itself must refuse an open-to-the-world rule.
    assert '!contains(var.allowed_ip_ranges, "0.0.0.0/0")' in VARIABLES


def test_containers_are_private_medallion_zones():
    assert 'container_access_type = "private"' in MAIN
    assert "for_each = var.containers" in MAIN
    default = re.search(r'variable "containers" \{.*?default\s+=\s+\[(.*?)\]', VARIABLES, re.S)
    assert default, "containers variable has no default list"
    names = re.findall(r'"([^"]+)"', default.group(1))
    assert names == ["landing", "bronze", "silver", "gold", "quarantine", "checkpoints"]


def test_lifecycle_never_deletes_delta_table_files():
    # Only landing/ and checkpoints/ may age out; a delete rule over
    # bronze/silver/gold would corrupt Delta tables (VACUUM owns those).
    prefixes = re.findall(r'prefix_match = \["([^"]+)"\]', MAIN)
    assert prefixes == ["landing/", "checkpoints/"]
    assert "delete_after_days_since_modification_greater_than = var.landing_retention_days" in MAIN


def test_variable_validations_guard_names_and_replication():
    assert '"^[a-z0-9]{3,24}$"' in VARIABLES  # Azure storage account naming
    assert 'contains(["LRS", "ZRS"], var.replication_type)' in VARIABLES
    assert 'default     = "ZRS"' in VARIABLES


def test_outputs_feed_later_modules():
    for output in [
        "storage_account_id",
        "storage_account_name",
        "primary_dfs_endpoint",
        "container_names",
        "container_urls",
    ]:
        assert f'output "{output}"' in OUTPUTS, f"missing output {output}"
    assert "abfss://" in OUTPUTS
    assert ".dfs.core.windows.net/" in OUTPUTS


def test_example_wires_module_with_placeholders_only():
    assert 'source = "../../modules/storage"' in EXAMPLE
    assert "features {}" in EXAMPLE
    # No backend block: state config is per-environment, never committed.
    assert not re.search(r'backend\s+"', EXAMPLE)


def test_no_credentials_or_real_identifiers_under_infra():
    guid = re.compile(
        r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
    )
    for path, text in _all_infra_text().items():
        assert not guid.search(text), f"GUID-shaped value (subscription/tenant ID?) in {path}"
        for forbidden in [
            "subscription_id =",
            "tenant_id =",
            "client_secret",
            "access_key =",
            "connection_string =",
        ]:
            assert forbidden not in text, f"{forbidden!r} found in {path}"


def test_readme_roadmap_marks_storage_done_and_rest_open():
    assert "- [x] Terraform: storage module" in README
    for still_open in [
        "- [ ] Terraform: Databricks workspace module",
        "- [ ] Terraform: Unity Catalog metastore, catalogs, schemas",
        "- [ ] Terraform: IAM/roles",
    ]:
        assert still_open in README
