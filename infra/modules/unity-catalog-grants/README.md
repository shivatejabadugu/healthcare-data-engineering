# Unity Catalog grants module

Terraform module for who can read and write what in the `healthcare`
catalog. `modules/unity-catalog` created the securables with an owner
and **no data grants**; this module is the reviewed grant set applied
on top. Synthetic data only, shaped as if the catalog held PHI, so the
matrix follows minimum-necessary access.

## Grant matrix

| Securable | Pipeline SP | Data engineers | Analysts | Power BI SP |
| --- | --- | --- | --- | --- |
| Catalog `healthcare` | `USE_CATALOG` | `USE_CATALOG` | `USE_CATALOG` | `USE_CATALOG` |
| Schema `bronze` | `USE_SCHEMA`, `SELECT`, `MODIFY`, `CREATE_TABLE` | — | — | — |
| Schema `silver` | `USE_SCHEMA`, `SELECT`, `MODIFY`, `CREATE_TABLE` | `USE_SCHEMA`, `SELECT` | — | — |
| Schema `gold` | `USE_SCHEMA`, `SELECT`, `MODIFY`, `CREATE_TABLE` | `USE_SCHEMA`, `SELECT` | `USE_SCHEMA`, `SELECT` | `USE_SCHEMA`, `SELECT` |
| Schema `quarantine` | `USE_SCHEMA`, `SELECT`, `MODIFY`, `CREATE_TABLE` | `USE_SCHEMA`, `SELECT` | — | — |
| External location `landing` | `READ_FILES` | — | — | — |

## Security posture

- **One writer** — only the pipeline service principal holds `MODIFY`
  or `CREATE_TABLE`, on any layer. Humans and BI are read-only, so a
  compromised analyst or Power BI identity cannot alter published
  marts or conformed records.
- **Analysts and BI see gold only** — bronze/silver/quarantine hold
  row-level patient records. Gold marts are the analytics surface
  (`docs/powerbi.md` reads nothing below gold), so that is where human
  and BI access stops.
- **No raw bronze for engineers** — engineers debug from
  silver/quarantine, where records are conformed and failures carry
  reasons. Routine access to raw payloads is granted to nobody human.
- **No direct file access** — the single file grant is the pipeline
  reading the read-only `landing` external location. No
  `READ_FILES`/`WRITE_FILES` on the medallion containers for anyone:
  direct file access would bypass table grants and the row filters /
  PHI column masking that land next on the roadmap. The storage
  credential gets no grants either, so creating external
  locations/tables stays with the catalog owner.
- **Nothing broad** — no `ALL_PRIVILEGES`, no `MANAGE`, no grants to
  `account users`. `USE_CATALOG` is traversal only and grants no data
  access by itself; the boundary is drawn at schema level.
- **Authoritative grants** — `databricks_grants` owns the full grant
  set of each securable it manages, so applying this module removes
  any out-of-band grant (e.g. added in the workspace UI) on the
  catalog, its four schemas, and the landing external location.
  Access changes go through code review. This module must therefore
  be the only place grants on these securables are managed. The
  catalog/schema owner from `modules/unity-catalog` keeps ownership
  (administration) regardless; ownership is not a data grant.
- **Distinct principals** — the four principals must be distinct
  identities in a real deployment. Collapsing two roles into one
  principal silently merges their privilege sets.

## Inputs

All optional with placeholder defaults: `catalog_name` (`healthcare`),
`landing_external_location_name` (`landing`), and the four principals
`pipeline_principal` (`healthcare-pipeline`),
`data_engineers_principal` (`healthcare-data-engineers`),
`analysts_principal` (`healthcare-analysts`), `powerbi_principal`
(`healthcare-powerbi`). Supply real account group / service principal
names per environment. The catalog, schemas, and landing external
location must already exist (apply `modules/unity-catalog` first);
this module grants on securables, it does not create them.

## Outputs

`grant_matrix` (securable → principal → privileges, mirroring
`main.tf` for plan review; tests pin the two together),
`writer_principal` (the only principal that can write).

## Usage

See `infra/examples/unity-catalog-grants/` for a root module wiring
this module with placeholder values. Nothing in this repository is
applied against a real account; there are no tokens, credentials, or
real identifiers anywhere in `infra/`.
