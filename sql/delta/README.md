# Delta Lake DDL + maintenance

Declared table shape for the medallion Delta tables, plus the
OPTIMIZE / ZORDER / VACUUM maintenance plan. Before this, table shape
was whatever the first notebook write inferred; now the notebooks'
`MERGE` writes land in tables whose columns, types, constraints, and
retention are reviewed here first.

Synthetic data only. Catalog `healthcare` matches the notebook widget
defaults and `infra/modules/unity-catalog`; no credentials, account
ids, or endpoints belong in these files.

## Files

| File | Contents |
| --- | --- |
| `01_bronze.sql` | `bronze.bronze_fhir_resources`, partitioned by `(ingested_date, record_type)` |
| `02_silver.sql` | `silver.dim_patient` (SCD2 + CHECK constraints), `silver.quarantine_patient`, `silver.quarantine_fact` |
| `03_gold.sql` | `gold.patient_360`, `gold.pmpm`, `gold.readmissions` |
| `04_maintenance.sql` | OPTIMIZE/ZORDER + ANALYZE + VACUUM per table, for ad-hoc SQL runs |

The scheduled maintenance job is `notebooks/04_delta_maintenance.py` —
same statements, generated from one table spec, dry-run by default.
Tests pin `04_maintenance.sql` to the notebook's plan and every DDL
column list to the column constants in notebooks 01–03, so DDL,
notebooks, and maintenance cannot drift apart silently.

## Run order

1. Provision catalog/schemas (`infra/modules/unity-catalog`).
2. Run `01` → `02` → `03` once per catalog, before the first notebook
   run. Every statement is `CREATE TABLE IF NOT EXISTS`: re-running is
   a no-op. If a notebook already created a table, the DDL leaves it
   untouched — reconcile any drift deliberately (an `ALTER TABLE`
   change of its own), never by re-running DDL and hoping.
3. Schedule `notebooks/04_delta_maintenance.py` weekly with
   `dry_run=false`. Write-time auto-compaction (DDL `TBLPROPERTIES`)
   handles file sizes between maintenance runs.

## Design choices

- **Partitioning only where reads are date scans.** Bronze is
  partitioned by `(ingested_date, record_type)` — exactly the bronze
  notebook's `partitionBy` — because silver reads one resource type
  landed on/after a date. Silver/gold tables are keyed lookups and
  full-rebuild marts; partitioning them would only create small files,
  so their layout is `OPTIMIZE ... ZORDER` on the lookup/MERGE key.
  (Liquid clustering as a partitioning/ZORDER replacement is assessed
  in `docs/performance.md`: adopt for new tables, migrate existing
  ones only on a measured trigger.)
- **Nullable bronze keys.** `record_type`/`natural_key` stay nullable
  so a payload missing `resourceType`/`id` still lands and gets
  counted/quarantined instead of silently dropped.
- **CHECK constraints mirror conformance rules** (gender domain, SCD2
  effective window, current flag, non-negative counts, PMPM month
  shape, 1–30-day readmission window) so a writer that bypasses the
  notebooks still cannot land rows the pipeline would have quarantined.
- **Money is `DECIMAL(18,2)`, counts are `BIGINT`.** The gold notebook
  casts its aggregates to match, so MERGE inserts never rely on
  implicit decimal widening.
- **30-day retention, VACUUM retains 720 hours.** Log and deleted-file
  retention are 30 days in every table's `TBLPROPERTIES` — long enough
  to replay/audit a bad batch. `VACUUM ... RETAIN 720 HOURS` matches
  it exactly; the maintenance notebook refuses any retain below
  Delta's 168-hour floor rather than disabling the retention check.
- **Quarantine tables live in `silver`**, next to the conformance step
  that refused the records — that is where notebooks 02/03 write them.
  The Unity Catalog `quarantine` schema is for quarantined files.
