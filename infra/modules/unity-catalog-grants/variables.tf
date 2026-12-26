variable "catalog_name" {
  description = "Catalog whose grants this module manages (unity-catalog module output catalog_name, default \"healthcare\"). The bronze/silver/gold/quarantine schemas must already exist in it; this module grants on securables, it does not create them."
  type        = string
  default     = "healthcare"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.catalog_name))
    error_message = "catalog_name must be a lowercase Unity Catalog identifier (letters, digits, underscores, starting with a letter)."
  }
}

variable "landing_external_location_name" {
  description = "Name of the read-only landing external location (unity-catalog module external_locations key \"landing\"). The pipeline service principal gets READ_FILES on it and nothing else file-shaped; every other external location gets no grants at all."
  type        = string
  default     = "landing"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.landing_external_location_name))
    error_message = "landing_external_location_name must be a lowercase Unity Catalog identifier (letters, digits, underscores, starting with a letter)."
  }
}

# Principals are account-level names: service principals by application
# name/ID, groups by account group name. Defaults are placeholders in
# the same style as the unity-catalog module's owner group; supply the
# real account principals per environment. The four principals must be
# distinct identities in a real deployment — collapsing two roles into
# one principal silently merges their privilege sets (e.g. analysts
# sharing the pipeline identity would gain write access to bronze).

variable "pipeline_principal" {
  description = "Service principal the medallion jobs run as. The only writer in the catalog: USE_CATALOG, USE_SCHEMA/SELECT/MODIFY/CREATE_TABLE on bronze/silver/gold/quarantine, READ_FILES on landing. Placeholder name; supply the real service principal per environment."
  type        = string
  default     = "healthcare-pipeline"

  validation {
    condition     = length(trimspace(var.pipeline_principal)) > 0
    error_message = "pipeline_principal must not be empty."
  }
}

variable "data_engineers_principal" {
  description = "Account group for data engineers. Read-only on silver/gold/quarantine for conformance debugging and quarantine triage; no bronze (raw payloads) and no writes anywhere. Placeholder group name; supply the real account group per environment."
  type        = string
  default     = "healthcare-data-engineers"

  validation {
    condition     = length(trimspace(var.data_engineers_principal)) > 0
    error_message = "data_engineers_principal must not be empty."
  }
}

variable "analysts_principal" {
  description = "Account group for analysts. Read-only on gold marts only; bronze/silver/quarantine hold row-level patient records and stay invisible. Placeholder group name; supply the real account group per environment."
  type        = string
  default     = "healthcare-analysts"

  validation {
    condition     = length(trimspace(var.analysts_principal)) > 0
    error_message = "analysts_principal must not be empty."
  }
}

variable "powerbi_principal" {
  description = "Service principal behind the Power BI semantic model (docs/powerbi.md). Read-only on gold marts only, matching a model that reads nothing below gold; separate from the analysts group so BI access can be revoked without touching human access. Placeholder name; supply the real service principal per environment."
  type        = string
  default     = "healthcare-powerbi"

  validation {
    condition     = length(trimspace(var.powerbi_principal)) > 0
    error_message = "powerbi_principal must not be empty."
  }
}
