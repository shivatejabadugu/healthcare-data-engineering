-- Silver Delta table DDL (Unity Catalog). See 01_bronze.sql for run
-- order and the CREATE TABLE IF NOT EXISTS contract.
--
-- Written by notebooks/02_silver_conformance.py (dim_patient,
-- quarantine_patient) and notebooks/03_gold_marts.py (quarantine_fact).
-- Quarantine tables live in the silver schema, next to the conformance
-- step that refused the records — that is where the notebooks write
-- them; the separate `quarantine` schema from the Unity Catalog module
-- is reserved for quarantined files, not tables.
--
-- No partitioning here: silver tables are keyed lookups (patient_key,
-- replay identity), not date scans, and partitioning a dimension by a
-- low-cardinality column would only create small files. File layout is
-- handled by OPTIMIZE ... ZORDER in 04_maintenance.sql.

-- SCD Type 2 patient dimension: one row per (patient, version), the
-- current version has effective_to IS NULL and is_current = true.
-- Column order matches DIM_PATIENT_COLUMNS in the silver notebook.
CREATE TABLE IF NOT EXISTS healthcare.silver.dim_patient (
    patient_key    STRING    NOT NULL COMMENT 'Surrogate key: patkey-<sha256(patient_id|effective_from)[:16]>',
    patient_id     STRING    NOT NULL COMMENT 'Natural key (FHIR Patient id)',
    given_name     STRING    NOT NULL COMMENT 'Tracked attribute',
    family_name    STRING    NOT NULL COMMENT 'Tracked attribute',
    birth_date     DATE      NOT NULL COMMENT 'Tracked attribute',
    gender         STRING    NOT NULL COMMENT 'Tracked attribute: female|male|other|unknown',
    effective_from TIMESTAMP NOT NULL COMMENT 'Ingestion time that opened this version',
    effective_to   TIMESTAMP          COMMENT 'Ingestion time that closed it; NULL while current',
    is_current     BOOLEAN   NOT NULL COMMENT 'true exactly when effective_to IS NULL',
    source_system  STRING    NOT NULL COMMENT 'System that supplied the opening observation',
    CONSTRAINT dim_patient_gender_valid
        CHECK (gender IN ('female', 'male', 'other', 'unknown')),
    CONSTRAINT dim_patient_effective_window
        CHECK (effective_to IS NULL OR effective_to > effective_from),
    CONSTRAINT dim_patient_current_flag
        CHECK (is_current = (effective_to IS NULL))
)
USING DELTA
COMMENT 'Silver: SCD2 patient dimension. Synthetic data only.'
TBLPROPERTIES (
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);

-- Patient records refused by silver conformance, one row per refused
-- bronze record, keyed by the bronze replay identity so a replayed
-- refusal is already there. Column order matches QUARANTINE_COLUMNS.
CREATE TABLE IF NOT EXISTS healthcare.silver.quarantine_patient (
    record_type   STRING    COMMENT 'FHIR resourceType; NULL if absent in payload',
    natural_key   STRING    COMMENT 'FHIR resource id; NULL if absent in payload',
    payload_hash  STRING    NOT NULL COMMENT 'SHA-256 of the refused payload',
    batch_id      STRING    NOT NULL COMMENT 'Batch that landed the record',
    source_system STRING    NOT NULL COMMENT 'Producing system',
    ingested_at   TIMESTAMP NOT NULL COMMENT 'Landing timestamp of the refused record',
    reason        STRING    NOT NULL COMMENT 'First failing validation rule, e.g. invalid_birth_date'
)
USING DELTA
COMMENT 'Silver quarantine: refused Patient records with reasons. Synthetic data only.'
TBLPROPERTIES (
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);

-- Encounter/Claim records refused by gold fact conformance. Same shape
-- and replay-identity key as quarantine_patient; reason carries the
-- offending code where the rule has one (invalid_encounter_class:<code>).
CREATE TABLE IF NOT EXISTS healthcare.silver.quarantine_fact (
    record_type   STRING    COMMENT 'FHIR resourceType; NULL if absent in payload',
    natural_key   STRING    COMMENT 'FHIR resource id; NULL if absent in payload',
    payload_hash  STRING    NOT NULL COMMENT 'SHA-256 of the refused payload',
    batch_id      STRING    NOT NULL COMMENT 'Batch that landed the record',
    source_system STRING    NOT NULL COMMENT 'Producing system',
    ingested_at   TIMESTAMP NOT NULL COMMENT 'Landing timestamp of the refused record',
    reason        STRING    NOT NULL COMMENT 'First failing validation rule, e.g. negative_claim_total'
)
USING DELTA
COMMENT 'Silver quarantine: refused Encounter/Claim records with reasons. Synthetic data only.'
TBLPROPERTIES (
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);
