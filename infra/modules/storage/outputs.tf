output "storage_account_id" {
  description = "Resource ID of the storage account. The IAM module scopes RBAC assignments (e.g. Storage Blob Data Contributor for the Databricks access connector) to this ID."
  value       = azurerm_storage_account.lakehouse.id
}

output "storage_account_name" {
  description = "Storage account name, for building abfss:// URLs in Unity Catalog external locations."
  value       = azurerm_storage_account.lakehouse.name
}

output "primary_dfs_endpoint" {
  description = "ADLS Gen2 (DFS) endpoint of the account, e.g. https://<account>.dfs.core.windows.net/."
  value       = azurerm_storage_account.lakehouse.primary_dfs_endpoint
}

output "container_names" {
  description = "Sorted names of the private containers created (medallion zones plus landing/quarantine/checkpoints)."
  value       = sort(keys(azurerm_storage_container.zone))
}

output "container_urls" {
  description = "Map of container name to its abfss:// URL. The Unity Catalog module uses these as external-location URLs; no credentials are embedded because access is identity-based."
  value = {
    for name in sort(keys(azurerm_storage_container.zone)) :
    name => "abfss://${name}@${azurerm_storage_account.lakehouse.name}.dfs.core.windows.net/"
  }
}

output "container_ids" {
  description = "Map of container name to resource ID. The IAM module scopes RBAC assignments per container (landing read-only except ingestion), which account-scope grants cannot express."
  value = {
    for name in sort(keys(azurerm_storage_container.zone)) :
    name => azurerm_storage_container.zone[name].id
  }
}
