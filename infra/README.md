# Infrastructure (Terraform)

Phase 3 production-style infrastructure for the healthcare lakehouse,
built one module at a time. **Nothing here is applied against a real
subscription** — every value is a placeholder, there are no credentials,
subscription IDs, account IDs, or real endpoints in this tree, and no
remote state backend is configured. The code is the deliverable: it
shows how the platform in `docs/architecture.md` would be provisioned.

## Modules

| Module | Status | Purpose |
| --- | --- | --- |
| `modules/storage` | ✅ built | ADLS Gen2 account + private medallion containers (landing/bronze/silver/gold/quarantine/checkpoints), identity-only access, firewall default-deny, landing/checkpoint lifecycle |
| `modules/databricks-workspace` | ✅ built | Premium Azure Databricks workspace, VNet injection + secure cluster connectivity, public access disabled (Private Link UI/API), system-assigned access connector for Unity Catalog |
| `modules/unity-catalog` | ✅ built | Metastore (Delta Sharing internal-only) assigned to the workspace, storage credential over the access connector, external locations over the storage containers (landing read-only), isolated `healthcare` catalog with bronze/silver/gold/quarantine schemas, no data grants yet |
| `modules/iam` | ✅ built | Container-scoped Azure RBAC: access connector + pipeline identity read landing / write medallion, ingestion identity writes landing alone, no direct human storage access (optional read-only break-glass, off by default) |
| `modules/unity-catalog-grants` | ✅ built | Authoritative Unity Catalog grant matrix: pipeline service principal is the only writer, engineers read silver/gold/quarantine, analysts + Power BI read gold only, no direct file access except pipeline reading landing |

Build order follows the README roadmap; each module lands with its own
README, an example root under `examples/`, and tests pinning its
security-relevant settings so they cannot silently regress.

## Conventions

- **Placeholders only.** Names like `sthealthcaredev001` in examples are
  illustrative. Real names, subscription/tenant IDs, and state-backend
  settings are supplied per environment at apply time (variables /
  `backend` config), never committed.
- **State is not configured here.** A real deployment would add an
  `azurerm` backend block pointing at a separately managed state
  account; committing one would hard-code someone's subscription, so
  examples use local state and say so.
- **Pinned providers.** Each module declares `required_version` and a
  `~>` provider constraint in `versions.tf`; the example roots repeat
  the provider pin so `terraform init` resolves the same major version
  everywhere.
- **Validate before apply.** With Terraform installed:
  `terraform -chdir=infra/examples/storage init -backend=false` then
  `terraform -chdir=infra/examples/storage validate`. Terraform is not
  required to work on the Python pipeline, and the test suite pins the
  HCL invariants in plain Python when it is absent.
- **Synthetic data only**, as everywhere in this repo — but storage is
  shaped as if it held PHI (private containers, no shared keys,
  default-deny firewall), because that is the shape a real healthcare
  lakehouse needs.
