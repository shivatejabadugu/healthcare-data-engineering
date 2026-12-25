# IAM module

Terraform module for the lakehouse storage data plane: Azure RBAC
assignments on the storage module's containers for three separated
machine identities, and **no direct human storage access**. Unity
Catalog grants (who may read which table) are a later governance item;
this module governs the containers underneath the catalog. Synthetic
data only, shaped as if it held PHI.

## What it creates

| Resource | Notes |
| --- | --- |
| `azurerm_user_assigned_identity.ingestion` | Writes raw files to landing; no other access, no client secret exists to leak |
| `azurerm_user_assigned_identity.pipeline` | Orchestration identity: reads landing, writes bronze/silver/gold/quarantine/checkpoints |
| `azurerm_role_assignment.connector_*` | Access connector (Unity Catalog storage credential): `Storage Blob Data Reader` on landing, `Storage Blob Data Contributor` on the medallion containers — the grant that lets external locations validate |
| `azurerm_role_assignment.ingestion_landing_write` | Ingestion identity: Contributor on landing only |
| `azurerm_role_assignment.pipeline_*` | Pipeline identity: Reader on landing, Contributor on the medallion containers |
| `azurerm_role_assignment.platform_admin_break_glass` | Optional (off by default): platform-admin Entra group, Reader at account scope, for incidents |

## Security posture

- **Container-scoped, never wider** — every machine grant is scoped to
  one container. No subscription/resource-group assignments, no
  management-plane roles (Owner/Contributor), no key-operator roles;
  the storage module's disabled shared keys stay disabled.
- **Landing is history** — only the ingestion identity can write it.
  The access connector and the pipeline read it, matching the
  read-only Unity Catalog external location, so raw records cannot be
  rewritten through the catalog or around it.
- **Humans read through the catalog** — analysts and engineers get no
  direct storage grant, because direct blob read would bypass Unity
  Catalog row filters and PHI column masking. The single optional
  human grant is read-only break-glass for a platform-admin group.
- **Managed identities only** — no service-principal secrets, no
  storage keys, nothing to rotate or leak. Assignments set
  `skip_service_principal_aad_check` for Entra replication lag.

## Inputs

Required: `resource_group_name`, `location`, `storage_account_id`
(storage module output; break-glass scope only), `container_ids`
(storage module output; must cover landing/bronze/silver/gold/
quarantine/checkpoints), `access_connector_principal_id` (workspace
module output). Optional with defaults: `ingestion_identity_name`,
`pipeline_identity_name`, `platform_admin_group_principal_id` (empty =
no break-glass grant), `tags`. See `variables.tf` for validations.

## Outputs

`ingestion_identity_principal_id` / `client_id`,
`pipeline_identity_principal_id` / `client_id`, and
`role_assignment_ids` — a map of every grant created, for audit.

## Usage

See `infra/examples/iam/` for a root module wiring this module with
placeholder values (literal `<subscription-id>` segments,
connector principal ID as a required variable with no committed
default, storage-example names). Nothing in this repository
is applied against a real account; there are no credentials or real
identifiers anywhere in `infra/`.
