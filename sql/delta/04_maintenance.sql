-- Delta maintenance statements for the default `healthcare` catalog.
--
-- The scheduled job is notebooks/04_delta_maintenance.py (dry-run by
-- default, skips missing tables, fails the run if any table fails).
-- This file is the same plan as plain SQL for ad-hoc runs in a SQL
-- warehouse / editor; tests pin every statement here to the notebook's
-- generated plan so the two cannot drift.
--
-- Order per table: OPTIMIZE (compact + ZORDER on the lookup/MERGE key;
-- pmpm is one row per month, so plain OPTIMIZE), ANALYZE (refresh
-- statistics after layout settles), VACUUM last. VACUUM retains 720
-- hours = the 30-day deleted-file retention declared in the DDL —
-- never vacuum inside the retention window, and never disable Delta's
-- retention-duration check to do so.
--
-- Cadence: weekly. Write-time auto-compaction (DDL TBLPROPERTIES)
-- handles file sizes between maintenance runs.

-- healthcare.bronze.bronze_fhir_resources
OPTIMIZE healthcare.bronze.bronze_fhir_resources ZORDER BY (natural_key, payload_hash);
ANALYZE TABLE healthcare.bronze.bronze_fhir_resources COMPUTE STATISTICS FOR ALL COLUMNS;
VACUUM healthcare.bronze.bronze_fhir_resources RETAIN 720 HOURS;

-- healthcare.silver.dim_patient
OPTIMIZE healthcare.silver.dim_patient ZORDER BY (patient_id, is_current);
ANALYZE TABLE healthcare.silver.dim_patient COMPUTE STATISTICS FOR ALL COLUMNS;
VACUUM healthcare.silver.dim_patient RETAIN 720 HOURS;

-- healthcare.silver.quarantine_patient
OPTIMIZE healthcare.silver.quarantine_patient ZORDER BY (record_type, natural_key);
ANALYZE TABLE healthcare.silver.quarantine_patient COMPUTE STATISTICS FOR ALL COLUMNS;
VACUUM healthcare.silver.quarantine_patient RETAIN 720 HOURS;

-- healthcare.silver.quarantine_fact
OPTIMIZE healthcare.silver.quarantine_fact ZORDER BY (record_type, natural_key);
ANALYZE TABLE healthcare.silver.quarantine_fact COMPUTE STATISTICS FOR ALL COLUMNS;
VACUUM healthcare.silver.quarantine_fact RETAIN 720 HOURS;

-- healthcare.gold.patient_360
OPTIMIZE healthcare.gold.patient_360 ZORDER BY (patient_id);
ANALYZE TABLE healthcare.gold.patient_360 COMPUTE STATISTICS FOR ALL COLUMNS;
VACUUM healthcare.gold.patient_360 RETAIN 720 HOURS;

-- healthcare.gold.pmpm
OPTIMIZE healthcare.gold.pmpm;
ANALYZE TABLE healthcare.gold.pmpm COMPUTE STATISTICS FOR ALL COLUMNS;
VACUUM healthcare.gold.pmpm RETAIN 720 HOURS;

-- healthcare.gold.readmissions
OPTIMIZE healthcare.gold.readmissions ZORDER BY (patient_id, readmission_date);
ANALYZE TABLE healthcare.gold.readmissions COMPUTE STATISTICS FOR ALL COLUMNS;
VACUUM healthcare.gold.readmissions RETAIN 720 HOURS;
