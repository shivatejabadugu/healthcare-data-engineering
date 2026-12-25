output "metastore_id" {
  description = "Unity Catalog metastore ID assigned to the workspace."
  value       = databricks_metastore.healthcare.id
}

output "catalog_name" {
  description = "Catalog name (default healthcare). Pass to the notebooks' catalog widget and to the governance modules that follow."
  value       = databricks_catalog.healthcare.name
}

output "schema_names" {
  description = "Sorted schema names created in the catalog (bronze/gold/quarantine/silver by default)."
  value       = sort(keys(databricks_schema.medallion))
}

output "qualified_schema_names" {
  description = "Map of schema name to catalog.schema, as used in notebook widgets and table DDL."
  value = {
    for name in sort(keys(databricks_schema.medallion)) :
    name => "${databricks_catalog.healthcare.name}.${name}"
  }
}

output "storage_credential_name" {
  description = "Name of the storage credential wrapping the access connector. External locations and future volumes reference it by name."
  value       = databricks_storage_credential.access_connector.name
}

output "external_location_names" {
  description = "Sorted external location names registered over the storage containers (empty until the caller passes container URLs in)."
  value       = sort(keys(databricks_external_location.container))
}

output "external_location_urls" {
  description = "Map of external location name to its abfss:// URL. No credentials embedded; access is via the access connector identity."
  value = {
    for name in sort(keys(databricks_external_location.container)) :
    name => databricks_external_location.container[name].url
  }
}
