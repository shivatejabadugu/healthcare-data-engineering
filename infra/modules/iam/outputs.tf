output "ingestion_identity_principal_id" {
  description = "Principal (object) ID of the ingestion identity. It holds Storage Blob Data Contributor on landing only."
  value       = azurerm_user_assigned_identity.ingestion.principal_id
}

output "ingestion_identity_client_id" {
  description = "Client ID of the ingestion identity, for compute that attaches it (e.g. a landing-zone writer service)."
  value       = azurerm_user_assigned_identity.ingestion.client_id
}

output "pipeline_identity_principal_id" {
  description = "Principal (object) ID of the pipeline identity. It reads landing and writes bronze/silver/gold/quarantine/checkpoints."
  value       = azurerm_user_assigned_identity.pipeline.principal_id
}

output "pipeline_identity_client_id" {
  description = "Client ID of the pipeline identity, for orchestration compute (Airflow workers, Databricks jobs) to attach."
  value       = azurerm_user_assigned_identity.pipeline.client_id
}

output "role_assignment_ids" {
  description = "Map of grant name to role-assignment resource ID, for auditing exactly which data-plane grants this module created. Break-glass appears only when enabled."
  value = merge(
    {
      connector_landing_read  = azurerm_role_assignment.connector_landing_read.id
      ingestion_landing_write = azurerm_role_assignment.ingestion_landing_write.id
      pipeline_landing_read   = azurerm_role_assignment.pipeline_landing_read.id
    },
    {
      for name, assignment in azurerm_role_assignment.connector_medallion_write :
      "connector_${name}_write" => assignment.id
    },
    {
      for name, assignment in azurerm_role_assignment.pipeline_medallion_write :
      "pipeline_${name}_write" => assignment.id
    },
    {
      for assignment in azurerm_role_assignment.platform_admin_break_glass :
      "platform_admin_break_glass" => assignment.id
    },
  )
}
