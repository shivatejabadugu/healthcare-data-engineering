-- Gold Delta table DDL (Unity Catalog). See 01_bronze.sql for run
-- order and the CREATE TABLE IF NOT EXISTS contract.
--
-- Written by notebooks/03_gold_marts.py as full-rebuild Delta MERGEs on
-- each mart's natural key (patient_key / service_month /
-- readmission_encounter_id), so a rebuild inserts, updates, and deletes
-- vanished rows instead of appending duplicates.
--
-- Money is DECIMAL(18,2) everywhere, never float; the gold notebook
-- casts its aggregates to DECIMAL(18,2) so MERGE inserts match this DDL
-- exactly instead of relying on implicit widening. Counts are BIGINT
-- (Spark count/countDistinct). No partitioning: these marts are small,
-- fully rebuilt, and read whole by BI; OPTIMIZE ... ZORDER in
-- 04_maintenance.sql handles file layout.

-- One row per current patient with utilisation and cost rolled up.
-- Column order matches PATIENT_360_COLUMNS in the gold notebook.
CREATE TABLE IF NOT EXISTS healthcare.gold.patient_360 (
    patient_key         STRING        NOT NULL COMMENT 'Surrogate key of the current dim_patient version',
    patient_id          STRING        NOT NULL COMMENT 'Natural key (FHIR Patient id)',
    given_name          STRING        NOT NULL,
    family_name         STRING        NOT NULL,
    birth_date          DATE          NOT NULL,
    gender              STRING        NOT NULL COMMENT 'female|male|other|unknown',
    encounter_count     BIGINT        NOT NULL COMMENT 'All conformed encounters',
    inpatient_count     BIGINT        NOT NULL COMMENT 'Encounters with class IMP',
    distinct_conditions BIGINT        NOT NULL COMMENT 'Distinct encounter reason texts',
    last_encounter_date DATE                   COMMENT 'NULL when the patient has no encounters',
    claim_count         BIGINT        NOT NULL,
    total_claim_cost    DECIMAL(18,2) NOT NULL,
    avg_claim_cost      DECIMAL(18,2) NOT NULL COMMENT '0.00 when claim_count = 0',
    CONSTRAINT patient_360_counts_nonnegative
        CHECK (encounter_count >= 0 AND inpatient_count >= 0
               AND distinct_conditions >= 0 AND claim_count >= 0),
    CONSTRAINT patient_360_inpatient_within_total
        CHECK (inpatient_count <= encounter_count)
)
USING DELTA
COMMENT 'Gold mart: patient 360. Synthetic data only.'
TBLPROPERTIES (
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);

-- Claim cost per member per month. service_month is 'yyyy-MM' text, the
-- same shape the gold notebook derives with date_format(..., 'yyyy-MM')
-- and the dbt mart_pmpm model groups by. Column order matches
-- PMPM_COLUMNS in the gold notebook.
CREATE TABLE IF NOT EXISTS healthcare.gold.pmpm (
    service_month STRING        NOT NULL COMMENT 'Billable month, yyyy-MM',
    claim_count   BIGINT        NOT NULL,
    total_cost    DECIMAL(18,2) NOT NULL,
    member_months BIGINT        NOT NULL COMMENT 'Member denominator for the month',
    pmpm          DECIMAL(18,2) NOT NULL COMMENT 'total_cost / member_months, ratio of sums',
    CONSTRAINT pmpm_service_month_shape
        CHECK (service_month RLIKE '^[0-9]{4}-[0-9]{2}$'),
    CONSTRAINT pmpm_member_months_positive
        CHECK (member_months > 0)
)
USING DELTA
COMMENT 'Gold mart: PMPM by service month. Synthetic data only.'
TBLPROPERTIES (
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);

-- Inpatient admissions 1..30 days after a prior discharge (same-day
-- transfers excluded). Column order matches READMISSIONS_COLUMNS.
CREATE TABLE IF NOT EXISTS healthcare.gold.readmissions (
    patient_id              STRING NOT NULL,
    index_encounter_id      STRING NOT NULL COMMENT 'Earlier stay with the latest discharge',
    readmission_encounter_id STRING NOT NULL COMMENT 'Natural key of this mart',
    index_discharge_date    DATE   NOT NULL,
    readmission_date        DATE   NOT NULL,
    days_since_discharge    INT    NOT NULL COMMENT '1..30 by construction',
    CONSTRAINT readmissions_window
        CHECK (days_since_discharge BETWEEN 1 AND 30),
    CONSTRAINT readmissions_dates_ordered
        CHECK (readmission_date > index_discharge_date)
)
USING DELTA
COMMENT 'Gold mart: 30-day inpatient readmissions. Synthetic data only.'
TBLPROPERTIES (
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);
