variable "resource_group_name" {
  description = "Resource group holding the user-assigned identities. Same group as the storage and workspace modules in a full deployment."
  type        = string

  validation {
    condition     = length(trimspace(var.resource_group_name)) > 0
    error_message = "resource_group_name must not be empty."
  }
}

variable "location" {
  description = "Azure region for the user-assigned identities. Match the storage account region so identity traffic stays regional."
  type        = string

  validation {
    condition     = length(trimspace(var.location)) > 0
    error_message = "location must not be empty."
  }
}

variable "storage_account_id" {
  description = "Resource ID of the storage account (storage module output storage_account_id). Used only as the scope of the optional break-glass read; every machine grant is container-scoped."
  type        = string

  validation {
    condition     = startswith(var.storage_account_id, "/subscriptions/")
    error_message = "storage_account_id must be an Azure resource ID (/subscriptions/<id>/resourceGroups/...)."
  }
}

variable "container_ids" {
  description = "Map of container name to resource ID (storage module output container_ids). Must contain landing, bronze, silver, gold, quarantine and checkpoints: assignments are scoped per container so landing can stay read-only for every identity except ingestion."
  type        = map(string)

  validation {
    condition = alltrue([
      for name in ["landing", "bronze", "silver", "gold", "quarantine", "checkpoints"] :
      contains(keys(var.container_ids), name) &&
      startswith(var.container_ids[name], "/subscriptions/")
    ])
    error_message = "container_ids must map landing, bronze, silver, gold, quarantine and checkpoints to Azure resource IDs."
  }
}

variable "access_connector_principal_id" {
  description = "Principal (object) ID of the Databricks access connector's system-assigned managed identity (workspace module output access_connector_principal_id). This is the identity Unity Catalog external locations authenticate as; granting it here is what lets the unity-catalog module's external locations validate."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$", var.access_connector_principal_id))
    error_message = "access_connector_principal_id must be a GUID (the managed identity's principal/object ID)."
  }
}

variable "ingestion_identity_name" {
  description = "Name for the user-assigned identity that writes raw files to landing and has no other access."
  type        = string
  default     = "id-healthcare-ingestion"

  validation {
    condition     = can(regex("^[a-zA-Z0-9][a-zA-Z0-9_-]{2,127}$", var.ingestion_identity_name))
    error_message = "ingestion_identity_name must be 3-128 letters, digits, hyphens or underscores, starting with a letter or digit."
  }
}

variable "pipeline_identity_name" {
  description = "Name for the user-assigned identity orchestration runs as: reads landing, writes bronze/silver/gold/quarantine/checkpoints."
  type        = string
  default     = "id-healthcare-pipeline"

  validation {
    condition     = can(regex("^[a-zA-Z0-9][a-zA-Z0-9_-]{2,127}$", var.pipeline_identity_name))
    error_message = "pipeline_identity_name must be 3-128 letters, digits, hyphens or underscores, starting with a letter or digit."
  }
}

variable "platform_admin_group_principal_id" {
  description = "Optional Entra group principal (object) ID granted read-only break-glass data access at account scope. Empty (the default) creates no human grant at all: analysts and engineers read through Unity Catalog, never directly from storage, so row filters and PHI masking cannot be bypassed. Placeholder GUID in examples; supply the real group per environment."
  type        = string
  default     = ""

  validation {
    condition = var.platform_admin_group_principal_id == "" || can(regex(
      "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
      var.platform_admin_group_principal_id
    ))
    error_message = "platform_admin_group_principal_id must be empty (no break-glass grant) or a GUID."
  }
}

variable "tags" {
  description = "Tags applied to the user-assigned identities (role assignments do not support tags)."
  type        = map(string)
  default = {
    project = "healthcare-data-engineering"
    data    = "synthetic-only"
  }
}
