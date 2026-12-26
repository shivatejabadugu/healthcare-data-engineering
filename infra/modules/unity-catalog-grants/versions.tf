terraform {
  required_version = ">= 1.6.0"

  required_providers {
    # Grants are Unity Catalog objects, so this module uses the
    # Databricks provider like modules/unity-catalog; the azurerm side
    # (storage, identities) is the sibling modules' concern.
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}
