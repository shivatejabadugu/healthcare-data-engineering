# Storage module (ADLS Gen2)

Terraform module for the lakehouse storage account: one hierarchical-
namespace (ADLS Gen2) account with a private container per medallion
zone, shaped as if it held PHI even though this project only ever loads
synthetic data. It creates storage only — no workspace, no Unity Catalog
objects, and no data-plane grants. Those are later Phase 3 modules that
consume this module's outputs.

## What it creates

| Resource | Notes |
| --- | --- |
| `azurerm_storage_account.lakehouse` | StorageV2, `is_hns_enabled = true`, Standard tier, ZRS by default (LRS allowed; geo-replication deliberately not offered) |
| `azurerm_storage_container.zone` | One **private** container per entry in `containers` — default `landing`, `bronze`, `silver`, `gold`, `quarantine`, `checkpoints` |
| `azurerm_storage_management_policy.lifecycle` | Deletes landing raw files after `landing_retention_days` (default 90) and streaming checkpoints after 30 days. **No** delete rule on bronze/silver/gold: Delta file lifecycle belongs to VACUUM/OPTIMIZE, and a storage rule deleting files under a Delta table would corrupt it |

## Security posture

- **Identity-based access only** — `shared_access_key_enabled = false`
  and `default_to_oauth_authentication = true`, so there is no account
  key or key-signed SAS to leak into a notebook or CI variable. Callers
  authenticate with Entra ID; the IAM module will assign RBAC (e.g.
  Storage Blob Data Contributor) to the Databricks access connector.
- **Private by default** — containers are `private`,
  `allow_nested_items_to_be_public = false`, TLS 1.2 floor, HTTPS only.
- **Firewall default-deny** — `network_rules` deny by default, bypass
  trusted Azure services, and open only the subnets / IP ranges the
  caller passes in (`allowed_subnet_ids`, `allowed_ip_ranges`; the
  latter rejects `0.0.0.0/0`). The Databricks workspace module adds its
  subnets when it exists.
- **Recoverable deletes** — blob versioning plus soft delete on blobs
  and containers (`soft_delete_retention_days`, default 14).
- **No cross-tenant replication**, so the account cannot be copied into
  an ungoverned second lakehouse.

## Inputs

Required: `name` (3–24 lowercase letters/digits, globally unique —
supply per environment, never commit a real account name),
`resource_group_name`, `location` (keep it in the same region as the
future Databricks workspace). Optional with defaults:
`replication_type`, `containers`, `allowed_subnet_ids`,
`allowed_ip_ranges`, `soft_delete_retention_days`,
`landing_retention_days`, `tags` (merged over module defaults; caller
wins). See `variables.tf` for validations.

## Outputs

`storage_account_id` (RBAC scope for the IAM module),
`storage_account_name`, `primary_dfs_endpoint`, `container_names`, and
`container_urls` (map of container → `abfss://…` URL for Unity Catalog
external locations; no credentials embedded).

## Usage

See `infra/examples/storage/` for a root module wiring this module with
placeholder values. Nothing in this repository is applied against a
real subscription; there are no credentials, subscription IDs, or real
account names anywhere in `infra/`.
