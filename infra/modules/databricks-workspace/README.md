# Databricks workspace module

Terraform module for the lakehouse compute workspace: a premium Azure
Databricks workspace injected into its own VNet, reachable only over
Private Link, with a managed-identity access connector ready for Unity
Catalog. It builds the workspace only — no metastore, catalogs, schemas
or grants. Those are the next Phase 3 modules and consume this
module's outputs. Synthetic data only in this project, but the
workspace is shaped as if it processed PHI.

## What it creates

| Resource | Notes |
| --- | --- |
| `azurerm_virtual_network.lakehouse` + 3 subnets | Databricks host (`public`) and container (`private`) subnets, both delegated to `Microsoft.Databricks/workspaces`, plus a private-endpoint subnet |
| `azurerm_network_security_group.databricks` | Associated with both Databricks subnets (required for VNet injection); no rules declared — with secure cluster connectivity the service manages its own, caller egress rules belong in the root module |
| `azurerm_databricks_access_connector.lakehouse` | System-assigned managed identity; the Unity Catalog module registers it as the storage credential and the IAM module grants it on the storage account |
| `azurerm_databricks_workspace.lakehouse` | Premium SKU (Unity Catalog requires it), VNet injection, `no_public_ip = true`, `public_network_access_enabled = false`, DBFS root firewalled behind the access connector |
| `azurerm_private_endpoint.workspace` + DNS zone/link | `databricks_ui_api` subresource; `privatelink.azuredatabricks.net` zone linked to the VNet (resolution only, no auto-registration) so the workspace hostname resolves privately |

## Security posture

- **No public endpoint** — public network access is disabled; the UI,
  REST API and JDBC/ODBC are reached through the private endpoint from
  inside the VNet (or over VPN/ExpressRoute peered to it).
- **No public cluster IPs** — secure cluster connectivity
  (`no_public_ip = true`) inside caller-owned subnets, so egress can be
  governed and the storage firewall can allow-list the subnet IDs this
  module outputs (`public_subnet_id`, `private_subnet_id` →
  storage module `allowed_subnet_ids`).
- **Identity, not keys** — data-plane access to ADLS Gen2 goes through
  the access connector's managed identity; there is no storage key or
  secret in the workspace configuration. DBFS root is firewalled and
  holds no lakehouse data (that lives in the storage containers behind
  Unity Catalog external locations).
- **Premium only** — the `sku` variable refuses anything else, because
  Unity Catalog, row filters / column masking and audit logs are
  premium features the later roadmap items depend on.

## Inputs

Required: `name`, `resource_group_name`, `location` (same region as
the storage account), `managed_resource_group_name` (Databricks-owned
group for DBFS root/cluster VMs; must differ from
`resource_group_name`). Optional with defaults: `sku` (`premium`,
enforced), `vnet_address_space` (`10.40.0.0/16`),
`public_subnet_prefix` / `private_subnet_prefix` /
`private_endpoint_subnet_prefix` (`/24`s inside the VNet space — keep
them non-overlapping), `tags` (merged over module defaults; caller
wins). See `variables.tf` for validations.

## Outputs

`workspace_id`, `workspace_name`, `workspace_url` (resolves privately
inside the VNet), `access_connector_id` and
`access_connector_principal_id` (for the Unity Catalog credential and
the IAM module's RBAC assignment), `virtual_network_id`,
`public_subnet_id` / `private_subnet_id` (for the storage firewall),
and `private_endpoint_id`.

## Usage

See `infra/examples/databricks-workspace/` for a root module wiring
this module with placeholder values. Nothing in this repository is
applied against a real subscription; there are no credentials,
subscription IDs, or real workspace names anywhere in `infra/`.
