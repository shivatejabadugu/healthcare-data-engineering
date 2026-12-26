# Example root module for modules/unity-catalog-grants.
#
# Placeholder values only — this example exists so the module can be
# validated (`terraform init -backend=false && terraform validate`) and
# read as wiring documentation. It is not applied against any real
# account, and deliberately has no remote backend block: a real
# deployment supplies its own backend per environment instead of
# committing one.
#
# The provider block carries no token or credentials; at apply time auth
# comes from the environment (Databricks CLI profile / Azure identity),
# never from this file. The host is a placeholder workspace URL.
#
# Wiring in a full deployment: apply modules/unity-catalog first (it
# creates the catalog, schemas and landing external location with no
# data grants), then this module with the real account group / service
# principal names. Because databricks_grants is authoritative, applying
# this module also removes any grant added out of band in the UI.

terraform {
  required_version = ">= 1.6.0"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}

provider "databricks" {
  host = "https://adb-0000000000000000.0.azuredatabricks.net"
}

module "unity_catalog_grants" {
  source = "../../modules/unity-catalog-grants"

  # Defaults throughout: catalog "healthcare" and landing external
  # location "landing" from the unity-catalog module, placeholder
  # principal names (healthcare-pipeline, healthcare-data-engineers,
  # healthcare-analysts, healthcare-powerbi). A real deployment passes
  # its account group / service principal names here.
}

output "grant_matrix" {
  description = "Declared grant matrix for review: securable -> principal -> privileges."
  value       = module.unity_catalog_grants.grant_matrix
}

output "writer_principal" {
  description = "The only principal with write access anywhere in the catalog."
  value       = module.unity_catalog_grants.writer_principal
}
