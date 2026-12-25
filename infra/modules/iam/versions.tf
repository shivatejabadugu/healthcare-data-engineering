terraform {
  required_version = ">= 1.6.0"

  required_providers {
    # Identities and RBAC assignments are Azure resources. Unity Catalog
    # grants (who may read which table) are Databricks objects and land
    # with the governance roadmap item, not here: this module governs
    # the storage data plane underneath the catalog.
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}
