# Example root module for modules/storage.
#
# Placeholder values only — this example exists so the module can be
# validated (`terraform init -backend=false && terraform validate`) and
# read as wiring documentation. It is not applied against any real
# subscription, and deliberately has no remote backend block: a real
# deployment supplies its own azurerm backend (state account, container,
# key) per environment instead of committing one.
#
# The provider block carries no subscription_id / tenant_id / credentials;
# at apply time those come from the environment (ARM_* variables or Azure
# CLI login), never from this file.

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
  description = "Suffix making the placeholder names environment-specific, e.g. \"dev001\". Storage account names are globally unique, so a real deployment must choose its own."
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

module "storage" {
  source = "../../modules/storage"

  name                = "sthealthcare${var.name_suffix}"
  resource_group_name = azurerm_resource_group.lakehouse.name
  location            = azurerm_resource_group.lakehouse.location

  # Dev example: LRS is enough for synthetic data. Production keeps the
  # module default (ZRS).
  replication_type = "LRS"

  tags = {
    environment = "example"
  }
}

output "container_urls" {
  description = "abfss:// URL per medallion container, as the Unity Catalog module will consume them."
  value       = module.storage.container_urls
}

output "primary_dfs_endpoint" {
  description = "ADLS Gen2 endpoint of the example storage account."
  value       = module.storage.primary_dfs_endpoint
}
