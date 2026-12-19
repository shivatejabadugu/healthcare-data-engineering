# dbt gold marts

dbt models for the gold layer, mirroring the Python marts in
`src/healthcare_de/gold.py` so the same definitions run in the
warehouse: `mart_patient_360`, `mart_pmpm`, `mart_readmissions`,
over staging views on the silver `dim_patient`, `fact_encounter`
and `fact_claim` tables.

```bash
cp profiles.yml.example profiles.yml   # DuckDB locally, no secrets
dbt build                              # models + schema/singular tests
```

Tests: unique/not-null/accepted-values/relationships in
`models/marts/schema.yml` and `models/sources.yml`, plus singular
tests in `tests/` (PMPM reconciles to claim facts, readmissions stay
in the 1-30 day window, patient 360 covers exactly the current
SCD2 population). Synthetic data only.
