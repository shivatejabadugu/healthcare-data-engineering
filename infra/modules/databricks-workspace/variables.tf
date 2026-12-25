variable "name" {
  description = "Databricks workspace name. Supply a placeholder-shaped value per environment; never commit a real workspace name."
  type        = string

  validation {
    condition     = can(regex("^[a-zA-Z0-9][a-zA-Z0-9_-]{2,63}$", var.name))
    error_message = "name must be 3-64 letters, digits, hyphens or underscores, starting with a letter or digit."
  }
}

variable "resource_group_name" {
  description = "Resource group that will hold the workspace, VNet, private endpoint and access connector. Created by the caller/root module, not by this module."
  type        = string

  validation {
    condition     = length(trimspace(var.resource_group_name)) > 0
    error_message = "resource_group_name must not be empty."
  }
}

variable "location" {
  description = "Azure region for the workspace, e.g. \"eastus\". Keep it in the same region as the storage module's account to avoid cross-region egress on every Delta read."
  type        = string

  validation {
    condition     = length(trimspace(var.location)) > 0
    error_message = "location must not be empty."
  }
}

variable "managed_resource_group_name" {
  description = "Name for the Databricks-managed resource group (DBFS root storage, cluster VMs). Azure requires it to differ from resource_group_name; it is created and owned by the Databricks service, so nothing in this repo puts resources in it."
  type        = string

  validation {
    condition     = length(trimspace(var.managed_resource_group_name)) > 0
    error_message = "managed_resource_group_name must not be empty."
  }
}

variable "sku" {
  description = "Workspace SKU. Premium only: Unity Catalog, row filters / column masking and audit logs (later roadmap items) all require premium, so this module deliberately does not offer standard or trial."
  type        = string
  default     = "premium"

  validation {
    condition     = contains(["premium"], var.sku)
    error_message = "sku must be \"premium\"; Unity Catalog and the governance features built on it are premium-only."
  }
}

variable "vnet_address_space" {
  description = "Address space for the VNet the workspace is injected into. The three subnet prefixes below must fall inside it and must not overlap."
  type        = list(string)
  default     = ["10.40.0.0/16"]

  validation {
    condition     = length(var.vnet_address_space) > 0 && alltrue([for cidr in var.vnet_address_space : can(cidrhost(cidr, 0))])
    error_message = "vnet_address_space must be a non-empty list of valid CIDR blocks."
  }
}

variable "public_subnet_prefix" {
  description = "CIDR for the Databricks public (host) subnet. Despite the name it holds no public IPs: secure cluster connectivity is on, so cluster nodes get private addresses only."
  type        = string
  default     = "10.40.1.0/24"

  validation {
    condition     = can(cidrhost(var.public_subnet_prefix, 0))
    error_message = "public_subnet_prefix must be a valid CIDR block."
  }
}

variable "private_subnet_prefix" {
  description = "CIDR for the Databricks private (container) subnet that Spark executors run in."
  type        = string
  default     = "10.40.2.0/24"

  validation {
    condition     = can(cidrhost(var.private_subnet_prefix, 0))
    error_message = "private_subnet_prefix must be a valid CIDR block."
  }
}

variable "private_endpoint_subnet_prefix" {
  description = "CIDR for the subnet holding the workspace private endpoint (UI/API over Private Link, since public network access is disabled)."
  type        = string
  default     = "10.40.3.0/24"

  validation {
    condition     = can(cidrhost(var.private_endpoint_subnet_prefix, 0))
    error_message = "private_endpoint_subnet_prefix must be a valid CIDR block."
  }
}

variable "tags" {
  description = "Tags merged onto the workspace, VNet, NSG, private endpoint and access connector. Caller tags win over the module defaults."
  type        = map(string)
  default     = {}
}
