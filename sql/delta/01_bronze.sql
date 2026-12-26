-- Bronze Delta table DDL (Unity Catalog).
--
-- Run order: 01 -> 02 -> 03 once per catalog, before the first notebook
-- run, so table shape is declared here instead of inferred from the
-- first write. Every statement is CREATE TABLE IF NOT EXISTS: re-running
-- is a no-op, and if a notebook already created a table the DDL leaves
-- it untouched (reconcile drift deliberately, never by re-running DDL).
--
-- Catalog name `healthcare` matches the notebook widget defaults and
-- infra/modules/unity-catalog. Synthetic data only; no credentials,
-- account ids, or endpoints belong in these files.

-- Raw FHIR resources, byte-faithful payload plus ingestion metadata.
-- Written by notebooks/01_bronze_ingestion.py via Delta MERGE keyed on
-- (record_type, natural_key, payload_hash) so replays insert nothing.
--
-- record_type / natural_key stay nullable on purpose: a payload with no
-- resourceType/id still lands (NULL keys) so the quality gate can count
-- and quarantine it instead of bronze silently dropping source records.
--
-- Partitioned by (ingested_date, record_type) — exactly the notebook's
-- partitionBy — because every silver read is "one resource type landed
-- on/after a date". Partition columns are also regular columns, in
-- table order, matching BRONZE_COLUMNS in the notebook.
CREATE TABLE IF NOT EXISTS healthcare.bronze.bronze_fhir_resources (
    batch_id      STRING    NOT NULL COMMENT 'Ingestion batch identifier',
    source_system STRING    NOT NULL COMMENT 'Producing system, e.g. synthetic-fhir-generator',
    ingested_at   TIMESTAMP NOT NULL COMMENT 'Landing timestamp (UTC)',
    ingested_date DATE      NOT NULL COMMENT 'Landing date; partition column',
    record_type   STRING             COMMENT 'FHIR resourceType; NULL if absent in payload; partition column',
    natural_key   STRING             COMMENT 'FHIR resource id; NULL if absent in payload',
    payload_hash  STRING    NOT NULL COMMENT 'SHA-256 of the raw payload; replay identity',
    payload       STRING    NOT NULL COMMENT 'Raw resource JSON, exactly as received'
)
USING DELTA
PARTITIONED BY (ingested_date, record_type)
COMMENT 'Bronze: raw FHIR resources with ingestion metadata. Synthetic data only.'
TBLPROPERTIES (
    -- 30 days of time travel / deleted-file retention: long enough to
    -- replay or audit a bad batch, short enough that VACUUM (04) keeps
    -- storage bounded. VACUUM RETAIN must never go below this window.
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);
