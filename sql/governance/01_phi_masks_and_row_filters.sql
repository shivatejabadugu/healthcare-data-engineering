-- Unity Catalog PHI column masks + row filters (Phase 3 governance).
--
-- Run order: after sql/delta/01-03 create the tables and after
-- infra/modules/unity-catalog-grants applies the grant matrix.
-- Re-running is idempotent: CREATE OR REPLACE FUNCTION plus
-- ALTER TABLE ... SET MASK / SET ROW FILTER converge to the same state.
--
-- Synthetic data only in this repository, but the policy is shaped as
-- if the catalog held real PHI, matching the minimum-necessary grant
-- matrix: engineers read silver/gold/quarantine, analysts and Power BI
-- read gold only, and nobody human reads bronze or the underlying
-- files. Grants decide which tables a principal can reach; these
-- masks and row filters decide what they see inside those tables.
--
-- Who sees raw PHI: members of the account group
-- `healthcare-phi-unmasked` ONLY. That group is a placeholder name for
-- a break-glass group whose membership is the pipeline service
-- principal plus named humans on a time-boxed, audited basis. Data
-- engineers, analysts, and the Power BI service principal are NOT
-- members: debugging and BI work on masked/pseudonymised values.
--
-- WARNING -- apply order matters. Add the pipeline service principal
-- to `healthcare-phi-unmasked` BEFORE running this file. The silver
-- notebook's SCD2 MERGE reads dim_patient (including closed versions
-- and tracked name/birth-date attributes); if the pipeline ran masked
-- or row-filtered, it would compare against '***MASKED***' values and
-- miss closed history, corrupting the dimension. The same applies to
-- the gold full-rebuild MERGEs reading patient_360/readmissions keys.
--
-- Functions live in the same schema as the tables they protect
-- (silver functions for silver tables, gold for gold) because readers
-- hold USE_SCHEMA only on the layers they may read: an analyst with
-- gold-only access must still be able to execute the gold mask
-- functions. The silver/gold copies are identical apart from schema;
-- tests pin them together so the two cannot drift.
--
-- Dropping a mask or row filter exposes raw values immediately to
-- everyone holding SELECT. Treat DROP MASK / DROP ROW FILTER as a
-- security change requiring review, never as debugging convenience.

-- =====================================================================
-- Silver: mask + row-filter functions
-- =====================================================================

-- Direct identifiers (patient names): fully redacted, no partial
-- reveal -- initials plus birth year is still identifying in small
-- cohorts.
CREATE OR REPLACE FUNCTION healthcare.silver.mask_phi_name(value STRING)
RETURNS STRING
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE '***MASKED***'
END;

-- Patient natural keys (and quarantine natural keys, which may carry
-- a Patient id): deterministic pseudonym, so masked readers can still
-- join patient_360 to readmissions and count distinct patients, but
-- cannot recover or guess the source identifier. A pseudonym is not
-- anonymisation -- masked output is still handled as PHI-adjacent.
CREATE OR REPLACE FUNCTION healthcare.silver.mask_phi_patient_id(value STRING)
RETURNS STRING
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE concat('pat-', substr(sha2(value, 256), 1, 16))
END;

-- Birth dates: year only (the HIPAA de-identification convention for
-- dates), preserving age-cohort analysis without the exact date.
CREATE OR REPLACE FUNCTION healthcare.silver.mask_phi_birth_date(value DATE)
RETURNS DATE
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE make_date(year(value), 1, 1)
END;

-- Service dates (encounter/discharge/readmission): month precision,
-- enough for trend analysis, not an exact admission date.
CREATE OR REPLACE FUNCTION healthcare.silver.mask_phi_service_date(value DATE)
RETURNS DATE
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE make_date(year(value), month(value), 1)
END;

-- Row filter: non-privileged readers of the SCD2 dimension see only
-- the current version of each patient. Closed versions are history
-- (previous names/birth dates) that debugging rarely needs and
-- minimum-necessary says to hide; the pipeline and break-glass group
-- see full history.
CREATE OR REPLACE FUNCTION healthcare.silver.current_patient_only(is_current BOOLEAN)
RETURNS BOOLEAN
RETURN is_account_group_member('healthcare-phi-unmasked') OR is_current;

-- Row filter: quarantine triage is recent work. Non-privileged
-- readers see the last 90 days of refused records; older quarantine
-- rows (raw refused payloads' keys and reasons) age out of routine
-- view while remaining stored for replay/audit by the pipeline.
CREATE OR REPLACE FUNCTION healthcare.silver.recent_quarantine_only(ingested_at TIMESTAMP)
RETURNS BOOLEAN
RETURN is_account_group_member('healthcare-phi-unmasked')
    OR ingested_at >= current_timestamp() - INTERVAL 90 DAYS;

-- =====================================================================
-- Gold: mask functions (identical bodies, gold schema -- see header)
-- =====================================================================

CREATE OR REPLACE FUNCTION healthcare.gold.mask_phi_name(value STRING)
RETURNS STRING
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE '***MASKED***'
END;

CREATE OR REPLACE FUNCTION healthcare.gold.mask_phi_patient_id(value STRING)
RETURNS STRING
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE concat('pat-', substr(sha2(value, 256), 1, 16))
END;

CREATE OR REPLACE FUNCTION healthcare.gold.mask_phi_birth_date(value DATE)
RETURNS DATE
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE make_date(year(value), 1, 1)
END;

CREATE OR REPLACE FUNCTION healthcare.gold.mask_phi_service_date(value DATE)
RETURNS DATE
RETURN CASE
    WHEN value IS NULL THEN NULL
    WHEN is_account_group_member('healthcare-phi-unmasked') THEN value
    ELSE make_date(year(value), month(value), 1)
END;

-- =====================================================================
-- EXECUTE grants: every principal that can SELECT a protected table
-- must be able to execute its mask/filter functions, or their queries
-- fail closed. Principals mirror infra/modules/unity-catalog-grants
-- placeholder names; EXECUTE confers no data access by itself and
-- does not make anyone a member of healthcare-phi-unmasked.
-- =====================================================================

GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_name TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_name TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_patient_id TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_patient_id TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_birth_date TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_birth_date TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_service_date TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.silver.mask_phi_service_date TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.silver.current_patient_only TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.silver.current_patient_only TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.silver.recent_quarantine_only TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.silver.recent_quarantine_only TO `healthcare-data-engineers`;

GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_name TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_name TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_name TO `healthcare-analysts`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_name TO `healthcare-powerbi`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_patient_id TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_patient_id TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_patient_id TO `healthcare-analysts`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_patient_id TO `healthcare-powerbi`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_birth_date TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_birth_date TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_birth_date TO `healthcare-analysts`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_birth_date TO `healthcare-powerbi`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_service_date TO `healthcare-pipeline`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_service_date TO `healthcare-data-engineers`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_service_date TO `healthcare-analysts`;
GRANT EXECUTE ON FUNCTION healthcare.gold.mask_phi_service_date TO `healthcare-powerbi`;

-- =====================================================================
-- Attachments: silver
-- =====================================================================

-- dim_patient: names redacted, patient_id pseudonymised, birth_date
-- year-only for engineers; gender stays readable (low-cardinality
-- analytic dimension, not a direct identifier -- contracts mark it
-- phi: true, so it is never combined with unmasked identifiers for
-- non-privileged readers), patient_key is already a one-way hash.
ALTER TABLE healthcare.silver.dim_patient
    ALTER COLUMN patient_id SET MASK healthcare.silver.mask_phi_patient_id;
ALTER TABLE healthcare.silver.dim_patient
    ALTER COLUMN given_name SET MASK healthcare.silver.mask_phi_name;
ALTER TABLE healthcare.silver.dim_patient
    ALTER COLUMN family_name SET MASK healthcare.silver.mask_phi_name;
ALTER TABLE healthcare.silver.dim_patient
    ALTER COLUMN birth_date SET MASK healthcare.silver.mask_phi_birth_date;
ALTER TABLE healthcare.silver.dim_patient
    SET ROW FILTER healthcare.silver.current_patient_only ON (is_current);

-- Quarantine: natural_key pseudonymised (it can be a Patient id);
-- reason/batch/source stay readable because triage needs them and
-- they carry codes, not identifiers. 90-day row filter as above.
ALTER TABLE healthcare.silver.quarantine_patient
    ALTER COLUMN natural_key SET MASK healthcare.silver.mask_phi_patient_id;
ALTER TABLE healthcare.silver.quarantine_patient
    SET ROW FILTER healthcare.silver.recent_quarantine_only ON (ingested_at);
ALTER TABLE healthcare.silver.quarantine_fact
    ALTER COLUMN natural_key SET MASK healthcare.silver.mask_phi_patient_id;
ALTER TABLE healthcare.silver.quarantine_fact
    SET ROW FILTER healthcare.silver.recent_quarantine_only ON (ingested_at);

-- =====================================================================
-- Attachments: gold
-- No row filter on gold marts: analysts/BI aggregate over the full
-- population (PMPM denominators, readmission rates), so hiding rows
-- would silently corrupt published metrics. Gold protection is
-- column masking; row minimisation happens in silver above.
-- =====================================================================

ALTER TABLE healthcare.gold.patient_360
    ALTER COLUMN patient_id SET MASK healthcare.gold.mask_phi_patient_id;
ALTER TABLE healthcare.gold.patient_360
    ALTER COLUMN given_name SET MASK healthcare.gold.mask_phi_name;
ALTER TABLE healthcare.gold.patient_360
    ALTER COLUMN family_name SET MASK healthcare.gold.mask_phi_name;
ALTER TABLE healthcare.gold.patient_360
    ALTER COLUMN birth_date SET MASK healthcare.gold.mask_phi_birth_date;

-- Readmissions: patient pseudonymised, exact stay dates truncated to
-- month; days_since_discharge (the analytic payload) stays exact.
ALTER TABLE healthcare.gold.readmissions
    ALTER COLUMN patient_id SET MASK healthcare.gold.mask_phi_patient_id;
ALTER TABLE healthcare.gold.readmissions
    ALTER COLUMN index_discharge_date SET MASK healthcare.gold.mask_phi_service_date;
ALTER TABLE healthcare.gold.readmissions
    ALTER COLUMN readmission_date SET MASK healthcare.gold.mask_phi_service_date;

-- Deliberately unmasked:
--   gold.pmpm            month-level aggregates, no patient columns.
--   bronze.*             raw payload JSON; no human principal holds
--                        SELECT on bronze (grants module) and no file
--                        access exists to bypass that, so the grant
--                        boundary is the control. Column masks cannot
--                        redact inside a payload string anyway.
