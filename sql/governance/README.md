# Unity Catalog governance: PHI masks + row filters

Fine-grained access control on top of the grant matrix in
`infra/modules/unity-catalog-grants`. Grants decide which tables a
principal can reach (pipeline writes everywhere, engineers read
silver/gold/quarantine, analysts and Power BI read gold only, nobody
human reads bronze or the underlying files). This pack decides what
those readers actually see inside the tables, shaped as if the
catalog held real PHI. Synthetic data only, as everywhere in this
repository; no credentials, account IDs, or endpoints in these files.

## Files

| File | Contents |
| --- | --- |
| `01_phi_masks_and_row_filters.sql` | Mask/row-filter UDFs (silver + gold copies), `EXECUTE` grants, `SET MASK` / `SET ROW FILTER` attachments |

## Policy

Only members of the account group `healthcare-phi-unmasked`
(placeholder name) see raw PHI: the pipeline service principal plus
named humans on a time-boxed, audited break-glass basis. Data
engineers, analysts, and the Power BI service principal are not
members.

| Table | Column masks (non-privileged view) | Row filter |
| --- | --- | --- |
| `silver.dim_patient` | `patient_id` → deterministic pseudonym `pat-<sha256[:16]>`; `given_name`/`family_name` → `***MASKED***`; `birth_date` → Jan 1 of birth year | current SCD2 version only |
| `silver.quarantine_patient` | `natural_key` → pseudonym | last 90 days |
| `silver.quarantine_fact` | `natural_key` → pseudonym | last 90 days |
| `gold.patient_360` | `patient_id` → pseudonym; names → `***MASKED***`; `birth_date` → birth year | none (full-population aggregates) |
| `gold.readmissions` | `patient_id` → pseudonym; stay dates → month precision | none (full-population rates) |
| `gold.pmpm` | none — month aggregates, no patient columns | none |
| `bronze.*` | none — no human holds `SELECT`; the grant boundary plus no direct file access is the control, and masks cannot redact inside payload JSON | none |

Design choices:

- **Pseudonym, not redaction, for patient keys.** Masked readers can
  still join `patient_360` to `readmissions` and count distinct
  patients. A deterministic pseudonym is not anonymisation; masked
  output is still handled as PHI-adjacent.
- **Dates lose precision, not presence.** Birth dates become
  year-only (HIPAA de-identification convention), service dates
  month-only, so cohort/trend analysis survives masking.
- **No row filter on gold.** Analysts and BI aggregate over the full
  population (PMPM denominators, readmission rates); hiding rows
  would silently corrupt published metrics. Row minimisation lives
  in silver (current-version-only dimension, 90-day quarantine).
- **`gender` and `patient_key` stay readable.** Gender is a
  low-cardinality analytic dimension (contracts flag it `phi: true`,
  so it must never be combined with unmasked identifiers for
  non-privileged readers); `patient_key` is already a one-way hash.
- **Functions duplicated per schema.** Readers hold `USE_SCHEMA`
  only on layers they may read, so gold readers need gold-schema
  mask functions. Tests pin the silver/gold bodies identical.
- **`EXECUTE` grants mirror the grant matrix.** Everyone who can
  `SELECT` a protected table can execute its mask/filter functions,
  or their queries fail closed. `EXECUTE` grants no data access and
  no group membership.

## Run order

1. Provision catalog/schemas (`infra/modules/unity-catalog`), create
   tables (`sql/delta/01` → `02` → `03`), apply grants
   (`infra/modules/unity-catalog-grants`).
2. Create the `healthcare-phi-unmasked` account group and add the
   pipeline service principal to it **before** applying masks. The
   silver SCD2 `MERGE` reads closed versions and tracked attributes;
   a masked/row-filtered pipeline would corrupt the dimension.
3. Run `01_phi_masks_and_row_filters.sql` as the catalog owner.
   Re-running is idempotent (`CREATE OR REPLACE FUNCTION`,
   `SET MASK` / `SET ROW FILTER` converge).
4. Verify as a non-privileged principal (e.g. an analyst identity):
   names read `***MASKED***`, patient ids read `pat-…`, birth dates
   are Jan 1, and `silver.dim_patient` returns current rows only.
   Where the workspace exposes them, `healthcare.information_schema`
   `column_masks` / `row_filters` views list the attachments.

Dropping a mask or row filter (`DROP MASK` / `DROP ROW FILTER`)
exposes raw values immediately to everyone holding `SELECT` — treat
it as a security change requiring review, never a debugging shortcut.
New tables with PHI columns must add masks here in the same change
that creates them; tests pin every attachment to a real DDL column
so a renamed column cannot leave a mask pointing at nothing.
