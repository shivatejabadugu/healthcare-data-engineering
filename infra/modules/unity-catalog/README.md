# Unity Catalog module

Terraform module for the lakehouse governance layer: a Unity Catalog
metastore assigned to the premium workspace, a storage credential
wrapping the access connector's managed identity, external locations
over the storage module's medallion containers, and the `healthcare`
catalog with `bronze` / `silver` / `gold` / `quarantine` schemas — the
same names `notebooks/01–03` default to, so the notebooks run against
this catalog unchanged. Row filters and PHI column masking are later
roadmap items; grants live in `modules/unity-catalog-grants`. This
module creates the securables with an owner and **no data grants**. Synthetic data only, shaped as if it held PHI.

## What it creates

| Resource | Notes |
| --- | --- |
| `databricks_metastore.healthcare` | Dedicated storage-root container for managed tables; `delta_sharing_scope = "INTERNAL"` (never shared outside the account); `force_destroy = false` |
| `databricks_metastore_assignment.workspace` | Assigns the metastore to the workspace, default catalog `healthcare` |
| `databricks_storage_credential.access_connector` | Wraps the workspace module's access connector (`azure_managed_identity`); no storage keys anywhere |
| `databricks_external_location.container` | One per container URL passed in (storage module `container_urls`); landing registered read-only in the example |
| `databricks_catalog.healthcare` | `isolation_mode = "ISOLATED"` — visible only from bound workspaces; properties tag it `synthetic-only` / `phi-shaped` |
| `databricks_workspace_binding.catalog` | Binds the catalog read-write to the lakehouse workspace (required by isolated mode) |
| `databricks_schema.medallion` | `bronze`, `silver`, `gold`, `quarantine` with purpose comments matching the pipeline layers |

## Security posture

- **Owner, no grants** — applying this module gives nobody data access.
  Pipeline vs analyst grants live in `modules/unity-catalog-grants`,
  where they are reviewed as a set.
- **Isolated catalog** — other workspaces sharing the metastore cannot
  even see the `healthcare` catalog; the explicit workspace binding is
  the only door.
- **No external sharing** — Delta Sharing is internal-only, so the
  catalog cannot be shared to an outside recipient by accident.
- **Identity, not keys** — external locations authenticate through the
  access connector's managed identity. Validation is not skipped:
  applying before the IAM module grants that identity on storage fails,
  which enforces the correct build order.
- **Landing read-only** — raw files are written by ingestion outside
  Unity Catalog and only read through it, so history cannot be
  rewritten through the catalog.
- **No force-destroy** — metastore, catalog and schemas all refuse
  `force_destroy`, so a stray destroy cannot drop tables.

## Inputs

Required: `metastore_storage_root` (dedicated `abfss://` container for
managed tables — not a medallion container), `workspace_id` (numeric
Databricks ID from the workspace URL, not the Azure resource ID),
`access_connector_id` (workspace module output). Optional with
defaults: `metastore_name`, `storage_credential_name`, `catalog_name`
(`healthcare`, matching the notebooks), `schemas` (bronze/silver/gold/
quarantine with comments), `external_locations` (empty until container
URLs are passed — create the catalog first, register locations after
the IAM grant), `owner` (placeholder account group). See
`variables.tf` for validations.

## Outputs

`metastore_id`, `catalog_name`, `schema_names`,
`qualified_schema_names` (`catalog.schema` map for widgets/DDL),
`storage_credential_name`, `external_location_names`,
`external_location_urls`.

## Usage

See `infra/examples/unity-catalog/` for a root module wiring this
module with placeholder values (placeholder workspace host/ID, literal
`<subscription-id>` segment, storage-example account name). Nothing in
this repository is applied against a real account; there are no
tokens, credentials, or real identifiers anywhere in `infra/`.
