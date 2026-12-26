output "grant_matrix" {
  description = "The declared grant matrix, securable -> principal -> privileges, for review alongside a plan. Mirrors main.tf; tests pin the two together so this summary cannot drift from the grants actually applied."
  value = {
    catalog = {
      (var.pipeline_principal)       = ["USE_CATALOG"]
      (var.data_engineers_principal) = ["USE_CATALOG"]
      (var.analysts_principal)       = ["USE_CATALOG"]
      (var.powerbi_principal)        = ["USE_CATALOG"]
    }
    bronze = {
      (var.pipeline_principal) = local.pipeline_schema_privileges
    }
    silver = {
      (var.pipeline_principal)       = local.pipeline_schema_privileges
      (var.data_engineers_principal) = local.read_schema_privileges
    }
    gold = {
      (var.pipeline_principal)       = local.pipeline_schema_privileges
      (var.data_engineers_principal) = local.read_schema_privileges
      (var.analysts_principal)       = local.read_schema_privileges
      (var.powerbi_principal)        = local.read_schema_privileges
    }
    quarantine = {
      (var.pipeline_principal)       = local.pipeline_schema_privileges
      (var.data_engineers_principal) = local.read_schema_privileges
    }
    landing_external_location = {
      (var.pipeline_principal) = ["READ_FILES"]
    }
  }
}

output "writer_principal" {
  description = "The only principal with MODIFY/CREATE_TABLE anywhere in the catalog. Every other principal is read-only, and only on the layers listed in grant_matrix."
  value       = var.pipeline_principal
}
