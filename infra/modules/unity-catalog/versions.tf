terraform {
  required_version = ">= 1.6.0"

  required_providers {
    # Unity Catalog objects are Databricks account/workspace objects, not
    # Azure resources, so this module uses the Databricks provider. The
    # azurerm side (workspace, access connector, storage) is built by the
    # sibling modules; their outputs are this module's inputs.
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}
