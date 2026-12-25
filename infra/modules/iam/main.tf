# IAM for the healthcare lakehouse: Azure RBAC data-plane assignments on
# the storage module's containers, and nothing else.
#
# Three machine identities, separated so no single compromise reaches
# everything:
#
#   access connector  the Unity Catalog storage credential's identity
#                     (workspace module). Read/write on the medallion
#                     containers it serves through external locations,
#                     read-only on landing — matching the read_only
#                     external location, so raw history cannot be
#                     rewritten through the catalog or around it.
#   ingestion         a user-assigned identity that can write landing
#                     and nothing else: source systems drop raw files,
#                     they never touch conformed data.
#   pipeline          a user-assigned identity for orchestration
#                     (Airflow / Databricks jobs running outside Unity
#                     Catalog): read landing, read/write bronze..gold,
#                     quarantine and checkpoints.
#
# Humans get no direct storage access at all. Analysts and engineers
# read through Unity Catalog grants (a later roadmap item), where row
# filters and PHI masking apply; a direct Storage Blob Data Reader
# grant would bypass both. The one human grant here is optional
# break-glass: a platform-admin group with read-only data access at
# account scope for incident response, off unless explicitly enabled.
#
# No management-plane roles (Owner/Contributor), no key-operator roles:
# the storage module disables shared keys, and nothing here reopens
# that door. Assignments are container-scoped, never subscription or
# resource-group scoped.
#
# Synthetic data only in this project, but the grants are shaped as if
# the containers held PHI, because that is the shape a real healthcare
# lakehouse needs.

locals {
  # Containers the pipeline and the access connector write to. Landing
  # is deliberately absent: it is append-only history written by the
  # ingestion identity alone.
  writable_containers = ["bronze", "silver", "gold", "quarantine", "checkpoints"]

  connector_writable = {
    for name in local.writable_containers : name => var.container_ids[name]
  }
  pipeline_writable = {
    for name in local.writable_containers : name => var.container_ids[name]
  }
}

# --- Machine identities ----------------------------------------------------
#
# User-assigned so they survive workspace/storage recreation and can be
# attached to whatever compute runs ingestion and orchestration. No
# client secrets exist for managed identities — there is nothing to
# leak or rotate.

resource "azurerm_user_assigned_identity" "ingestion" {
  name                = var.ingestion_identity_name
  resource_group_name = var.resource_group_name
  location            = var.location

  tags = var.tags
}

resource "azurerm_user_assigned_identity" "pipeline" {
  name                = var.pipeline_identity_name
  resource_group_name = var.resource_group_name
  location            = var.location

  tags = var.tags
}

# --- Access connector (Unity Catalog storage credential) -------------------

resource "azurerm_role_assignment" "connector_landing_read" {
  scope                = var.container_ids["landing"]
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = var.access_connector_principal_id
  description          = "Unity Catalog reads raw landing files through the access connector; landing is read-only so history cannot be rewritten."

  # Managed-identity principals can lag Entra replication at apply time.
  skip_service_principal_aad_check = true
}

resource "azurerm_role_assignment" "connector_medallion_write" {
  for_each = local.connector_writable

  scope                = each.value
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = var.access_connector_principal_id
  description          = "Unity Catalog external location ${each.key}: Delta read/write via the access connector identity."

  skip_service_principal_aad_check = true
}

# --- Ingestion identity: write landing, touch nothing else -----------------

resource "azurerm_role_assignment" "ingestion_landing_write" {
  scope                = var.container_ids["landing"]
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.ingestion.principal_id
  description          = "Source-system ingestion drops raw FHIR/HL7 files into landing. No access to conformed layers."

  skip_service_principal_aad_check = true
}

# --- Pipeline identity: read landing, write the medallion layers -----------

resource "azurerm_role_assignment" "pipeline_landing_read" {
  scope                = var.container_ids["landing"]
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = azurerm_user_assigned_identity.pipeline.principal_id
  description          = "Pipeline reads raw landing files into bronze; it cannot modify the raw history it consumes."

  skip_service_principal_aad_check = true
}

resource "azurerm_role_assignment" "pipeline_medallion_write" {
  for_each = local.pipeline_writable

  scope                = each.value
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.pipeline.principal_id
  description          = "Pipeline writes ${each.key} (Delta tables, quarantine, checkpoints) outside Unity Catalog compute."

  skip_service_principal_aad_check = true
}

# --- Optional break-glass --------------------------------------------------
#
# Off by default (empty principal ID). When enabled, a platform-admin
# Entra group gets read-only data access at account scope for incident
# response. Read-only and group-based: no standing human write access,
# and membership changes are audited in Entra, not in Terraform.

resource "azurerm_role_assignment" "platform_admin_break_glass" {
  count = var.platform_admin_group_principal_id == "" ? 0 : 1

  scope                = var.storage_account_id
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = var.platform_admin_group_principal_id
  description          = "Break-glass read-only data access for the platform-admin group during incidents. No write, no keys."
}
