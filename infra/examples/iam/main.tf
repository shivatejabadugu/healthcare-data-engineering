# Example root module for modules/iam.
#
# Placeholder values only — this example exists so the module can be
# validated (`terraform init -backend=false && terraform validate`) and
# read as wiring documentation. It is not applied against any real
# subscription, and deliberately has no remote backend block: a real
# deployment supplies its own azurerm backend per environment instead
# of committing one.
#
# The provider block carries no subscription_id / tenant_id /
# credentials; at apply time those come from the environment (ARM_*
# variables or Azure CLI login), never from this file.
#
# Wiring in a full deployment: container_ids and storage_account_id are
# the storage module's outputs, access_connector_principal_id is the
# workspace module's output. They are spelled out as placeholders here
# (literal <subscription-id> segment; the connector principal ID is a
# required variable with no committed default) so the shape is
# visible without applying anything. Apply order: storage + workspace
# first, then this module, then unity-catalog external locations —
# they validate against storage through the connector grant made here.

terraform {
  required_version = ">= 1.6.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
}

variable "location" {
  description = "Azure region for the example deployment, matching the storage example."
  type        = string
  default     = "eastus"
}

variable "name_suffix" {
  description = "Suffix making the placeholder names environment-specific, matching the storage/workspace examples (rg-healthcare-<name_suffix>, sthealthcare<name_suffix>)."
  type        = string
  default     = "dev001"
}

locals {
  # Shaped like the storage module's container_ids output. The
  # subscription segment is a literal placeholder, never a real ID.
  storage_account_id = "/subscriptions/<subscription-id>/resourceGroups/rg-healthcare-${var.name_suffix}/providers/Microsoft.Storage/storageAccounts/sthealthcare${var.name_suffix}"
  container_ids = {
    for name in ["landing", "bronze", "silver", "gold", "quarantine", "checkpoints"] :
    name => "${local.storage_account_id}/blobServices/default/containers/${name}"
  }
}

variable "access_connector_principal_id" {
  description = "Principal (object) ID of the access connector's managed identity (workspace module output). Required with no default: principal IDs are per-environment identifiers and are never committed, not even as placeholders."
  type        = string
}

module "iam" {
  source = "../../modules/iam"

  resource_group_name = "rg-healthcare-${var.name_suffix}"
  location            = var.location

  storage_account_id = local.storage_account_id
  container_ids      = local.container_ids

  # Workspace module output access_connector_principal_id, supplied
  # per environment; no GUID is committed in this example.
  access_connector_principal_id = var.access_connector_principal_id

  # Break-glass stays off in the example: no human storage grant.
  # A real deployment may pass its platform-admin group object ID.
  platform_admin_group_principal_id = ""
}

output "pipeline_identity_client_id" {
  description = "Client ID orchestration compute attaches to run as the pipeline identity."
  value       = module.iam.pipeline_identity_client_id
}

output "ingestion_identity_client_id" {
  description = "Client ID the landing-zone writer attaches to run as the ingestion identity."
  value       = module.iam.ingestion_identity_client_id
}

output "role_assignment_ids" {
  description = "Every data-plane grant the module created, keyed by grant name."
  value       = module.iam.role_assignment_ids
}
