# ADLS Gen2 storage for the healthcare lakehouse.
#
# One hierarchical-namespace account, one private container per medallion
# zone (landing / bronze / silver / gold) plus quarantine and checkpoints.
# Unity Catalog external locations (a later module) point at these
# containers; nothing here grants data-plane access to anyone. Access is
# identity-based only: shared-key auth is disabled, so callers must come
# through Entra ID / a Databricks access connector with RBAC assignments
# made by the IAM module.
#
# Synthetic data only in this project, but the account is shaped as if it
# held PHI: private containers, TLS 1.2 floor, firewall default-deny, no
# public blob access, soft delete on blobs and containers.

locals {
  default_tags = {
    project   = "healthcare-data-engineering"
    component = "storage"
    data      = "synthetic-only"
    managed   = "terraform"
  }

  tags = merge(local.default_tags, var.tags)
}

resource "azurerm_storage_account" "lakehouse" {
  name                = var.name
  resource_group_name = var.resource_group_name
  location            = var.location

  account_kind             = "StorageV2"
  account_tier             = "Standard"
  account_replication_type = var.replication_type

  # Hierarchical namespace is what makes this ADLS Gen2: atomic directory
  # renames/deletes, which Delta commit and VACUUM rely on.
  is_hns_enabled = true

  # Transport and exposure hardening.
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  public_network_access_enabled   = true

  # Identity-based access only. Disabling shared keys also disables SAS
  # tokens signed with the account key, so there is no long-lived secret
  # to leak into a notebook widget or a CI variable.
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true

  # A copied storage account must never be able to serve as a second,
  # ungoverned copy of the lakehouse.
  cross_tenant_replication_enabled = false

  blob_properties {
    versioning_enabled = true

    delete_retention_policy {
      days = var.soft_delete_retention_days
    }

    container_delete_retention_policy {
      days = var.soft_delete_retention_days
    }
  }

  network_rules {
    # Default-deny firewall. Trusted Azure services (e.g. Azure Data
    # Factory / Databricks control plane) still reach the account; data
    # plane callers need a subnet or IP rule supplied by the caller.
    default_action             = "Deny"
    bypass                     = ["AzureServices"]
    virtual_network_subnet_ids = var.allowed_subnet_ids
    ip_rules                   = var.allowed_ip_ranges
  }

  tags = local.tags
}

resource "azurerm_storage_container" "zone" {
  for_each = var.containers

  name                  = each.value
  storage_account_id    = azurerm_storage_account.lakehouse.id
  container_access_type = "private"
}

# Lifecycle: only landing and checkpoints age out automatically. Bronze is
# the replayable raw record and silver/gold are Delta tables whose file
# lifecycle is owned by Delta VACUUM/OPTIMIZE (maintenance jobs, later
# roadmap item) — a storage lifecycle rule deleting Delta files under a
# table would corrupt it, so those containers get no delete rule.
resource "azurerm_storage_management_policy" "lifecycle" {
  storage_account_id = azurerm_storage_account.lakehouse.id

  rule {
    name    = "expire-landing-raw-files"
    enabled = true

    filters {
      prefix_match = ["landing/"]
      blob_types   = ["blockBlob"]
    }

    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = var.landing_retention_days
      }
    }
  }

  rule {
    name    = "expire-streaming-checkpoints"
    enabled = true

    filters {
      prefix_match = ["checkpoints/"]
      blob_types   = ["blockBlob"]
    }

    actions {
      base_blob {
        # Streaming checkpoints are only useful for restart/replay of the
        # current job generation; 30 days covers a long incident window.
        delete_after_days_since_modification_greater_than = 30
      }
    }
  }
}
