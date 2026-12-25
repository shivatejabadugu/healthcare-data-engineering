# Azure Databricks workspace for the healthcare lakehouse.
#
# Premium SKU (Unity Catalog requires it), VNet injection with secure
# cluster connectivity (no public IPs on cluster nodes), public network
# access disabled with the UI/API reached over a Private Link endpoint,
# and a Databricks access connector whose managed identity the IAM
# module will grant on the storage account. Unity Catalog objects
# themselves (metastore, catalogs, schemas, external locations) are the
# next module; this one only builds the workspace they attach to.
#
# Synthetic data only in this project, but the workspace is shaped as if
# it processed PHI: no public endpoint, no public cluster IPs, and no
# credentials anywhere — data-plane access to ADLS Gen2 goes through the
# access connector's managed identity, never a storage key.

locals {
  default_tags = {
    project   = "healthcare-data-engineering"
    component = "databricks-workspace"
    data      = "synthetic-only"
    managed   = "terraform"
  }

  tags = merge(local.default_tags, var.tags)
}

# --- Network: VNet injection -------------------------------------------
#
# Databricks requires two dedicated subnets (host/"public" and
# container/"private"), both delegated to Microsoft.Databricks/
# workspaces and both associated with an NSG. A third subnet holds the
# private endpoint. The subnet IDs are outputs: the storage module's
# allowed_subnet_ids takes them so cluster traffic can pass the storage
# firewall without opening it to the internet.

resource "azurerm_virtual_network" "lakehouse" {
  name                = "vnet-${var.name}"
  resource_group_name = var.resource_group_name
  location            = var.location
  address_space       = var.vnet_address_space

  tags = local.tags
}

resource "azurerm_network_security_group" "databricks" {
  name                = "nsg-${var.name}"
  resource_group_name = var.resource_group_name
  location            = var.location

  # No rules are declared here: with secure cluster connectivity the
  # Databricks service manages the rules it needs on the delegated
  # subnets. Caller egress rules (e.g. deny-all-but-storage) belong in
  # the root module where the full network picture is known.
  tags = local.tags
}

resource "azurerm_subnet" "public" {
  name                 = "snet-databricks-public"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.lakehouse.name
  address_prefixes     = [var.public_subnet_prefix]

  delegation {
    name = "databricks-delegation"

    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet" "private" {
  name                 = "snet-databricks-private"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.lakehouse.name
  address_prefixes     = [var.private_subnet_prefix]

  delegation {
    name = "databricks-delegation"

    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet" "private_endpoint" {
  name                 = "snet-private-endpoint"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.lakehouse.name
  address_prefixes     = [var.private_endpoint_subnet_prefix]
}

resource "azurerm_subnet_network_security_group_association" "public" {
  subnet_id                 = azurerm_subnet.public.id
  network_security_group_id = azurerm_network_security_group.databricks.id
}

resource "azurerm_subnet_network_security_group_association" "private" {
  subnet_id                 = azurerm_subnet.private.id
  network_security_group_id = azurerm_network_security_group.databricks.id
}

# --- Access connector ----------------------------------------------------
#
# The identity Unity Catalog uses to reach ADLS Gen2 external locations.
# System-assigned managed identity: there is no secret to rotate or leak.
# This module creates the connector only — the IAM module assigns it
# Storage Blob Data Contributor on the storage account, and the Unity
# Catalog module registers it as a storage credential.

resource "azurerm_databricks_access_connector" "lakehouse" {
  name                = "ac-${var.name}"
  resource_group_name = var.resource_group_name
  location            = var.location

  identity {
    type = "SystemAssigned"
  }

  tags = local.tags
}

# --- Workspace -----------------------------------------------------------

resource "azurerm_databricks_workspace" "lakehouse" {
  name                        = var.name
  resource_group_name         = var.resource_group_name
  location                    = var.location
  sku                         = var.sku
  managed_resource_group_name = var.managed_resource_group_name

  # No public endpoint: the UI/API is reached through the private
  # endpoint below (browser auth and REST/JDBC from inside the VNet or
  # over VPN/ExpressRoute), never from the internet.
  public_network_access_enabled = false

  # Firewall the DBFS root storage and authenticate to it with the
  # access connector instead of a key. Lakehouse data does not live in
  # DBFS root — it lives in the storage module's containers behind
  # Unity Catalog external locations — but the root still gets locked.
  default_storage_firewall_enabled = true
  access_connector_id              = azurerm_databricks_access_connector.lakehouse.id

  custom_parameters {
    # Secure cluster connectivity: cluster nodes have no public IPs and
    # talk to the control plane over a private relay.
    no_public_ip = true

    virtual_network_id  = azurerm_virtual_network.lakehouse.id
    public_subnet_name  = azurerm_subnet.public.name
    private_subnet_name = azurerm_subnet.private.name

    public_subnet_network_security_group_association_id  = azurerm_subnet_network_security_group_association.public.id
    private_subnet_network_security_group_association_id = azurerm_subnet_network_security_group_association.private.id
  }

  tags = local.tags
}

# --- Private endpoint for the workspace UI/API ---------------------------
#
# With public network access disabled this is the only way in. The
# databricks_ui_api subresource covers the web UI, REST API and JDBC/
# ODBC; the privatelink DNS zone makes the normal workspace hostname
# resolve to the endpoint's private address inside this VNet.

resource "azurerm_private_dns_zone" "databricks" {
  name                = "privatelink.azuredatabricks.net"
  resource_group_name = var.resource_group_name

  tags = local.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "databricks" {
  name                  = "link-${var.name}"
  resource_group_name   = var.resource_group_name
  private_dns_zone_name = azurerm_private_dns_zone.databricks.name
  virtual_network_id    = azurerm_virtual_network.lakehouse.id

  # Resolution only; VM auto-registration into a privatelink zone would
  # pollute the namespace Databricks hostnames resolve through.
  registration_enabled = false

  tags = local.tags
}

resource "azurerm_private_endpoint" "workspace" {
  name                = "pe-${var.name}"
  resource_group_name = var.resource_group_name
  location            = var.location
  subnet_id           = azurerm_subnet.private_endpoint.id

  private_service_connection {
    name                           = "psc-${var.name}"
    private_connection_resource_id = azurerm_databricks_workspace.lakehouse.id
    is_manual_connection           = false
    subresource_names              = ["databricks_ui_api"]
  }

  private_dns_zone_group {
    name                 = "databricks-dns-zone-group"
    private_dns_zone_ids = [azurerm_private_dns_zone.databricks.id]
  }

  tags = local.tags
}
