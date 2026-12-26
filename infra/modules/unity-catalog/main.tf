# Unity Catalog for the healthcare lakehouse: metastore, workspace
# assignment, storage credential, external locations over the storage
# module's containers, and the healthcare catalog with bronze / silver /
# gold / quarantine schemas — the same names the notebooks in notebooks/
# default to, so they run against this catalog unchanged.
#
# Row filters and PHI column masking are later roadmap items; grants
# live in modules/unity-catalog-grants. This module deliberately
# creates the securables with an owner and no data grants: nobody can
# read a table because this module was applied.
#
# Synthetic data only in this project, but the catalog is shaped as if
# it held PHI: isolated to the one workspace, Delta Sharing internal
# only, identity-based storage access (no keys), landing read-only, and
# force_destroy off everywhere so a stray destroy cannot drop tables.

# --- Metastore -----------------------------------------------------------
#
# One metastore per region, assigned to the workspace module's premium
# workspace. The storage root is a dedicated container for managed
# tables; medallion data itself lives in the storage module's containers
# behind the external locations below.

resource "databricks_metastore" "healthcare" {
  name          = var.metastore_name
  storage_root  = var.metastore_storage_root
  owner         = var.owner
  force_destroy = false

  # No sharing outside the account: a healthcare catalog must never be
  # Delta-Shared to an external recipient by accident. INTERNAL still
  # allows sharing between metastores in the same account if ever needed.
  delta_sharing_scope = "INTERNAL"

  comment = "Healthcare lakehouse metastore (synthetic data only). Managed tables under the storage root; medallion containers via external locations."
}

resource "databricks_metastore_assignment" "workspace" {
  workspace_id         = var.workspace_id
  metastore_id         = databricks_metastore.healthcare.id
  default_catalog_name = var.catalog_name
}

# --- Storage credential --------------------------------------------------
#
# Wraps the workspace module's access connector. Its system-assigned
# managed identity is granted on the storage account by the IAM module;
# until that grant exists, external-location validation will fail at
# apply time — which is the correct order of operations, so validation
# is deliberately not skipped below.

resource "databricks_storage_credential" "access_connector" {
  name    = var.storage_credential_name
  owner   = var.owner
  comment = "Access connector managed identity for ADLS Gen2 medallion containers. No storage keys."

  azure_managed_identity {
    access_connector_id = var.access_connector_id
  }
}

# --- External locations --------------------------------------------------
#
# One per storage container the caller passes in (storage module output
# container_urls). Landing is registered read-only in the example: raw
# files are written by ingestion outside Unity Catalog and only read
# through it, so a compromised pipeline identity cannot rewrite history
# through the catalog.

resource "databricks_external_location" "container" {
  for_each = var.external_locations

  name            = each.key
  url             = each.value.url
  credential_name = databricks_storage_credential.access_connector.name
  owner           = var.owner
  read_only       = each.value.read_only
  comment         = "ADLS Gen2 ${each.key} container from the storage module, via the access connector identity."
}

# --- Catalog and schemas -------------------------------------------------
#
# ISOLATED mode plus an explicit workspace binding: the catalog is
# visible only from the lakehouse workspace, not from every workspace
# that happens to share the metastore. No storage_root on the catalog or
# schemas — managed tables fall back to the metastore root, keeping them
# out of the medallion containers that external locations govern.

resource "databricks_catalog" "healthcare" {
  name          = var.catalog_name
  owner         = var.owner
  force_destroy = false
  comment       = "Healthcare medallion catalog: bronze/silver/gold/quarantine. Synthetic data only."

  isolation_mode = "ISOLATED"

  properties = {
    purpose        = "healthcare-lakehouse"
    data           = "synthetic-only"
    classification = "phi-shaped"
  }

  depends_on = [databricks_metastore_assignment.workspace]
}

resource "databricks_workspace_binding" "catalog" {
  securable_name = databricks_catalog.healthcare.name
  workspace_id   = var.workspace_id
  binding_type   = "BINDING_TYPE_READ_WRITE"
}

resource "databricks_schema" "medallion" {
  for_each = var.schemas

  catalog_name  = databricks_catalog.healthcare.name
  name          = each.key
  owner         = var.owner
  force_destroy = false
  comment       = each.value

  properties = {
    layer          = each.key
    data           = "synthetic-only"
    classification = "phi-shaped"
  }
}
