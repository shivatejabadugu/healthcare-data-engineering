# Example root module for modules/databricks-workspace.
#
# Placeholder values only — this example exists so the module can be
# validated (`terraform init -backend=false && terraform validate`) and
# read as wiring documentation. It is not applied against any real
# subscription, and deliberately has no remote backend block: a real
# deployment supplies its own azurerm backend (state account, container,
# key) per environment instead of committing one.
#
# The provider block carries no subscription or tenant identifiers and
# no credentials; at apply time those come from the environment (ARM_*
# variables or Azure CLI login), never from this file.
#
# Wiring note: in a full deployment the subnet IDs output below are
# passed to the storage module's allowed_subnet_ids, the access
# connector principal goes to the IAM module's RBAC assignment, and the
# workspace URL goes to the Unity Catalog module's metastore assignment.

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
  description = "Azure region for the example deployment."
  type        = string
  default     = "eastus"
}

variable "name_suffix" {
  description = "Suffix making the placeholder names environment-specific, e.g. \"dev001\". A real deployment must choose its own names."
  type        = string
  default     = "dev001"
}

resource "azurerm_resource_group" "lakehouse" {
  name     = "rg-healthcare-${var.name_suffix}"
  location = var.location

  tags = {
    project = "healthcare-data-engineering"
    data    = "synthetic-only"
  }
}

module "databricks_workspace" {
  source = "../../modules/databricks-workspace"

  name                        = "dbw-healthcare-${var.name_suffix}"
  resource_group_name         = azurerm_resource_group.lakehouse.name
  location                    = azurerm_resource_group.lakehouse.location
  managed_resource_group_name = "rg-healthcare-dbw-managed-${var.name_suffix}"

  tags = {
    environment = "example"
  }
}

output "workspace_url" {
  description = "Workspace hostname; resolves to the private endpoint inside the VNet."
  value       = module.databricks_workspace.workspace_url
}

output "databricks_subnet_ids" {
  description = "Host + container subnet IDs, as the storage module's allowed_subnet_ids will consume them."
  value = [
    module.databricks_workspace.public_subnet_id,
    module.databricks_workspace.private_subnet_id,
  ]
}

output "access_connector_principal_id" {
  description = "Managed-identity principal the IAM module grants on the storage account."
  value       = module.databricks_workspace.access_connector_principal_id
}
