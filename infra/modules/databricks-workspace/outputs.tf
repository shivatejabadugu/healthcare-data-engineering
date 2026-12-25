output "workspace_id" {
  description = "Resource ID of the Databricks workspace. The Unity Catalog module uses the workspace URL/ID when assigning the metastore."
  value       = azurerm_databricks_workspace.lakehouse.id
}

output "workspace_name" {
  description = "Workspace name, as supplied."
  value       = azurerm_databricks_workspace.lakehouse.name
}

output "workspace_url" {
  description = "Workspace hostname (https://adb-<id>.<region>.azuredatabricks.net shape). With public access disabled it resolves to the private endpoint inside the VNet via the privatelink DNS zone."
  value       = azurerm_databricks_workspace.lakehouse.workspace_url
}

output "access_connector_id" {
  description = "Resource ID of the Databricks access connector. The Unity Catalog module registers it as the storage credential for external locations."
  value       = azurerm_databricks_access_connector.lakehouse.id
}

output "access_connector_principal_id" {
  description = "Principal (object) ID of the access connector's system-assigned managed identity. The IAM module grants this principal Storage Blob Data Contributor on the storage account."
  value       = azurerm_databricks_access_connector.lakehouse.identity[0].principal_id
}

output "virtual_network_id" {
  description = "Resource ID of the VNet the workspace is injected into."
  value       = azurerm_virtual_network.lakehouse.id
}

output "public_subnet_id" {
  description = "Databricks host subnet ID. Pass to the storage module's allowed_subnet_ids so cluster traffic passes the storage firewall."
  value       = azurerm_subnet.public.id
}

output "private_subnet_id" {
  description = "Databricks container subnet ID. Pass to the storage module's allowed_subnet_ids alongside public_subnet_id."
  value       = azurerm_subnet.private.id
}

output "private_endpoint_id" {
  description = "Resource ID of the workspace UI/API private endpoint."
  value       = azurerm_private_endpoint.workspace.id
}
