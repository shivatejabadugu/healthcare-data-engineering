# Example root module for modules/unity-catalog.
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
# Wiring in a full deployment: workspace_id is the numeric ID from the
# workspace module's workspace_url, access_connector_id is that module's
# access_connector_id output, and the external-location URLs are the
# storage module's container_urls output. They are spelled out as
# placeholders here so the shape is visible without applying anything.
# Note the ordering dependency: external locations validate against
# storage at apply time, so the IAM module's grant for the access
# connector identity must land first.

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

variable "name_suffix" {
  description = "Suffix making the placeholder storage account name environment-specific, matching the storage example (sthealthcare<name_suffix>)."
  type        = string
  default     = "dev001"
}

module "unity_catalog" {
  source = "../../modules/unity-catalog"

  # Placeholder numeric workspace ID (the <id> in adb-<id>...); a real
  # deployment passes the workspace module's actual ID.
  workspace_id = 1234567890123456

  # Placeholder access connector resource ID, shaped like the workspace
  # module's output. The subscription segment is a literal placeholder,
  # never a real subscription ID.
  access_connector_id = "/subscriptions/<subscription-id>/resourceGroups/rg-healthcare-${var.name_suffix}/providers/Microsoft.Databricks/accessConnectors/ac-dbw-healthcare-${var.name_suffix}"

  # Dedicated metastore container on the same placeholder account as the
  # storage example; managed tables live here, medallion data does not.
  metastore_storage_root = "abfss://metastore@sthealthcare${var.name_suffix}.dfs.core.windows.net/"

  # The storage module's containers, as its container_urls output would
  # supply them. Landing is read-only through Unity Catalog; the
  # pipeline writes bronze/silver/gold/quarantine/checkpoints.
  external_locations = {
    landing = {
      url       = "abfss://landing@sthealthcare${var.name_suffix}.dfs.core.windows.net/"
      read_only = true
    }
    bronze = {
      url       = "abfss://bronze@sthealthcare${var.name_suffix}.dfs.core.windows.net/"
      read_only = false
    }
    silver = {
      url       = "abfss://silver@sthealthcare${var.name_suffix}.dfs.core.windows.net/"
      read_only = false
    }
    gold = {
      url       = "abfss://gold@sthealthcare${var.name_suffix}.dfs.core.windows.net/"
      read_only = false
    }
    quarantine = {
      url       = "abfss://quarantine@sthealthcare${var.name_suffix}.dfs.core.windows.net/"
      read_only = false
    }
    checkpoints = {
      url       = "abfss://checkpoints@sthealthcare${var.name_suffix}.dfs.core.windows.net/"
      read_only = false
    }
  }
}

output "catalog_name" {
  description = "Catalog the notebooks' catalog widget defaults to."
  value       = module.unity_catalog.catalog_name
}

output "qualified_schema_names" {
  description = "catalog.schema names for the medallion layers."
  value       = module.unity_catalog.qualified_schema_names
}

output "external_location_names" {
  description = "External locations registered over the storage containers."
  value       = module.unity_catalog.external_location_names
}
