variable "name" {
  description = "Storage account name. Azure requires 3-24 lowercase letters/digits, globally unique; supply a placeholder-shaped value per environment, never a committed real account name."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{3,24}$", var.name))
    error_message = "name must be 3-24 lowercase letters or digits (Azure storage account naming rule)."
  }
}

variable "resource_group_name" {
  description = "Resource group that will hold the storage account. Created by the caller/root module, not by this module."
  type        = string

  validation {
    condition     = length(trimspace(var.resource_group_name)) > 0
    error_message = "resource_group_name must not be empty."
  }
}

variable "location" {
  description = "Azure region for the storage account, e.g. \"eastus\". Keep it in the same region as the Databricks workspace (later module) to avoid cross-region egress on every Delta read."
  type        = string

  validation {
    condition     = length(trimspace(var.location)) > 0
    error_message = "location must not be empty."
  }
}

variable "replication_type" {
  description = "Replication for the account. ZRS (zone-redundant) is the production default for a lakehouse; LRS is acceptable for a throwaway dev account. GRS variants replicate PHI-shaped data to a paired region, so they are deliberately not offered here."
  type        = string
  default     = "ZRS"

  validation {
    condition     = contains(["LRS", "ZRS"], var.replication_type)
    error_message = "replication_type must be \"LRS\" or \"ZRS\"; geo-replication is out of scope for this module."
  }
}

variable "containers" {
  description = "Private ADLS Gen2 containers to create, one per medallion zone plus landing/quarantine/checkpoints. Names must be valid Azure container names."
  type        = set(string)
  default     = ["landing", "bronze", "silver", "gold", "quarantine", "checkpoints"]

  validation {
    condition = alltrue([
      for name in var.containers :
      can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", name)) && !strcontains(name, "--")
    ])
    error_message = "container names must be 3-63 lowercase letters, digits or single hyphens, starting and ending with a letter or digit."
  }

  validation {
    condition     = length(var.containers) > 0
    error_message = "at least one container is required."
  }
}

variable "allowed_subnet_ids" {
  description = "Subnet resource IDs allowed through the storage firewall. Empty (the default) means no virtual-network path is opened by this module; the Databricks workspace module adds its subnets when it exists."
  type        = list(string)
  default     = []
}

variable "allowed_ip_ranges" {
  description = "Public IPv4 ranges (CIDR or single address) allowed through the storage firewall, e.g. a CI runner egress range. Empty by default; never widen this to 0.0.0.0/0."
  type        = list(string)
  default     = []

  validation {
    condition     = !contains(var.allowed_ip_ranges, "0.0.0.0/0")
    error_message = "allowed_ip_ranges must not contain 0.0.0.0/0; name the specific ranges instead."
  }
}

variable "soft_delete_retention_days" {
  description = "Days deleted blobs/containers stay recoverable. Protects Delta tables against an accidental recursive delete; VACUUM, not soft delete, is what reclaims old Delta files."
  type        = number
  default     = 14

  validation {
    condition     = var.soft_delete_retention_days >= 1 && var.soft_delete_retention_days <= 365
    error_message = "soft_delete_retention_days must be between 1 and 365."
  }
}

variable "landing_retention_days" {
  description = "Days raw files stay in the landing container before the lifecycle policy deletes them. Bronze is the replayable raw record, so landing only needs to outlive ingestion retries and backfill windows."
  type        = number
  default     = 90

  validation {
    condition     = var.landing_retention_days >= 7
    error_message = "landing_retention_days must be at least 7 so a failed week of ingestion can still be replayed from landing."
  }
}

variable "tags" {
  description = "Tags merged onto the storage account. Caller tags win over the module defaults."
  type        = map(string)
  default     = {}
}
