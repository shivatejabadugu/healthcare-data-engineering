# Healthcare Data Engineering

A healthcare data platform built the way production lakehouses are built:
FHIR R4 and HL7 v2 ingestion, a medallion (bronze / silver / gold) layout,
PySpark + Delta Lake processing, dbt-modeled analytics marts, and
data-quality checks on every layer.

**Synthetic data only.** No real patient data is used anywhere in this
repository. All records are generated locally with deterministic seeds.

## What this project covers

- **Ingestion** — FHIR R4 resources (Patient, Encounter, Observation,
  Condition, Claim) and HL7 v2 ADT events landed as raw bronze files
  with source-system metadata and ingestion timestamps.
- **Silver layer** — schema enforcement, deduplication, SCD Type 2
  patient dimension, and quarantine tables for records that fail
  validation instead of silently dropping them.
- **Gold layer** — analytics-ready marts: patient 360, encounter
  throughput, claims cost per member per month (PMPM), readmission flags.
- **Data quality** — row-count reconciliation bronze → silver → gold,
  referential-integrity checks, and freshness SLAs, rendered as a
  pass/warn/fail report (JSON + Markdown) by
  `python -m healthcare_de.quality`.
- **Orchestration** — Airflow-style DAG definitions with idempotent,
  re-runnable tasks.

## Stack

Python · PySpark · Delta Lake · dbt · SQL · Airflow · pytest

## Layout

```
src/healthcare_de/   ingestion, transforms, quality checks
tests/               unit tests (pytest)
docs/                architecture and data-model notes
data/synthetic/      generated sample data (git-ignored outputs)
```

## Roadmap

- [x] Project scaffold + synthetic FHIR generator
- [x] Bronze ingestion for FHIR bundles and HL7 ADT feeds
- [x] Silver conformance: dedupe, SCD2 patient dimension, quarantine
- [x] Gold marts: patient 360, PMPM claims, readmissions
- [x] dbt models + tests for gold layer
- [x] Data-quality reconciliation report
- [ ] Airflow DAGs and CI

Built incrementally — one real change at a time.
