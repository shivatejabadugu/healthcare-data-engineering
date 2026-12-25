variable "metastore_name" {
  description = "Name for the Unity Catalog metastore. One metastore per Azure region; keep it in the same region as the workspace and storage account."
  type        = string
  default     = "healthcare-metastore"

  validation {
    condition     = can(regex("^[a-zA-Z0-9][a-zA-Z0-9_-]{2,63}$", var.metastore_name))
    error_message = "metastore_name must be 3-64 letters, digits, hyphens or underscores, starting with a letter or digit."
  }
}

variable "metastore_storage_root" {
  description = "abfss:// URL of the dedicated container holding managed-table data for the metastore (e.g. abfss://metastore@<account>.dfs.core.windows.net/). Must be its own container, not one of the medallion containers: managed tables and external locations must not overlap. Placeholder only in examples; no credentials in the URL, access is via the access connector identity."
  type        = string

  validation {
    condition     = startswith(var.metastore_storage_root, "abfss://") && strcontains(var.metastore_storage_root, "@")
    error_message = "metastore_storage_root must be an abfss:// URL (abfss://<container>@<account>.dfs.core.windows.net/)."
  }
}

variable "workspace_id" {
  description = "Numeric Databricks workspace ID the metastore is assigned to (the <id> in https://adb-<id>.<region>.azuredatabricks.net). This is not the Azure resource ID the workspace module outputs; supply the numeric ID per environment, never commit a real one."
  type        = number

  validation {
    condition     = var.workspace_id > 0
    error_message = "workspace_id must be the positive numeric Databricks workspace ID."
  }
}

variable "access_connector_id" {
  description = "Azure resource ID of the Databricks access connector (workspace module output access_connector_id). Registered as the storage credential; its managed identity is what actually reads/writes ADLS Gen2, so no storage key exists anywhere in this configuration."
  type        = string

  validation {
    condition     = length(trimspace(var.access_connector_id)) > 0
    error_message = "access_connector_id must not be empty."
  }
}

variable "storage_credential_name" {
  description = "Name for the Unity Catalog storage credential wrapping the access connector."
  type        = string
  default     = "healthcare-access-connector"

  validation {
    condition     = can(regex("^[a-zA-Z0-9][a-zA-Z0-9_-]{2,63}$", var.storage_credential_name))
    error_message = "storage_credential_name must be 3-64 letters, digits, hyphens or underscores, starting with a letter or digit."
  }
}

variable "catalog_name" {
  description = "Catalog holding the medallion schemas. Defaults to \"healthcare\" to match the catalog widget default in notebooks/01-03, so the notebooks run against this catalog unchanged."
  type        = string
  default     = "healthcare"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.catalog_name))
    error_message = "catalog_name must be a lowercase Unity Catalog identifier (letters, digits, underscores, starting with a letter)."
  }
}

variable "schemas" {
  description = "Schemas to create in the catalog, mapped to their purpose comments. Defaults mirror the medallion layout and the notebooks' schema widget defaults (bronze/silver/gold) plus quarantine, where validation failures land with reasons instead of being dropped."
  type        = map(string)
  default = {
    bronze     = "Raw FHIR/HL7 records as landed, with ingestion metadata and payload hash. Replayable source of truth."
    silver     = "Conformed, deduplicated entities: SCD2 patient dimension, conditions, observations, medications."
    gold       = "Analytics marts: patient 360, PMPM, 30-day readmissions. The only layer BI reads."
    quarantine = "Records that failed silver/gold validation, kept with the exact quarantine reason for review and replay."
  }

  validation {
    condition = length(var.schemas) > 0 && alltrue([
      for name in keys(var.schemas) : can(regex("^[a-z][a-z0-9_]*$", name))
    ])
    error_message = "schema names must be lowercase Unity Catalog identifiers (letters, digits, underscores, starting with a letter)."
  }
}

variable "external_locations" {
  description = "External locations to register over the storage module's containers, keyed by location name. url is the container's abfss:// URL (storage module output container_urls); read_only locations (landing) cannot be written through Unity Catalog even by the catalog owner. Empty by default so the metastore/catalog can be created before the IAM module grants the connector on storage."
  type = map(object({
    url       = string
    read_only = bool
  }))
  default = {}

  validation {
    condition = alltrue([
      for name, loc in var.external_locations :
      can(regex("^[a-z][a-z0-9_]*$", name)) && startswith(loc.url, "abfss://")
    ])
    error_message = "external location names must be lowercase identifiers and every url must be an abfss:// URL."
  }
}

variable "owner" {
  description = "Account-level principal (group or service principal name) owning the metastore, catalog and schemas. Ownership is not access: grants for pipeline vs analyst principals are a later roadmap item, and nobody gets data access from this module alone. Placeholder group name; supply the real account group per environment."
  type        = string
  default     = "healthcare-data-platform"

  validation {
    condition     = length(trimspace(var.owner)) > 0
    error_message = "owner must not be empty."
  }
}
