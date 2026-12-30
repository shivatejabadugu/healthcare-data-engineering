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
- **Conditions / problem list** — synthetic FHIR `Condition` resources
  conformed in silver (`healthcare_de.conditions`): one row per
  (patient, ICD-10 code) with latest clinical status winning, chronic
  classification derived from the code, quarantine with reasons, and
  distinct-patient prevalence per diagnosis.
- **Observations + medications** — synthetic FHIR `Observation`
  vitals/labs (LOINC + UCUM) conformed in silver
  (`healthcare_de.observations`) with reference-range abnormal flags
  derived from the value and unit mismatches quarantined, plus
  `MedicationRequest` orders (`healthcare_de.medications`) collapsed to
  one current row per (patient, RxNorm code) with active-med lists and
  polypharmacy (≥5 active) counts.
- **Orchestration** — a daily Airflow DAG
  (`dags/healthcare_medallion_dag.py`): bronze → silver → gold →
  quality gate, idempotent by logical date so retries and backfills
  replace a day's partitions instead of duplicating rows. The stage
  functions live in `healthcare_de.pipeline` and run without Airflow:
  `python -m healthcare_de.pipeline --logical-date 2026-01-15`.
- **Encounters (expanded)** — the Encounter feed
  (contract `fhir-encounter` v1.1.0) now carries visit/service type,
  priority, ICD-10-coded reason, location, length, and for inpatient
  stays admit source + discharge disposition. Silver conformance
  (`healthcare_de.encounters`) keeps the latest version per encounter
  id (status progressions supersede, never double-count), quarantines
  invalid status/class/priority/coding/length and finished inpatient
  stays with no discharge disposition, derives length of stay, and
  aggregates finished-only throughput by month/class plus the
  discharge-disposition mix. Base ids/classes/periods are unchanged
  for a seed, so claims, gold marts, and the pinned Results below
  did not move.
- **Procedures** — synthetic FHIR `Procedure` resources (CPT-coded,
  surgical/diagnostic/therapeutic, hung off encounters with performed
  dates inside the encounter period) conformed in silver
  (`healthcare_de.procedures`): latest version per procedure id,
  orphan procedures (no Encounter reference) and completed procedures
  with no performed period quarantined, not-done procedures kept but
  excluded from completed-only volume-by-month/category and
  top-procedures-by-CPT aggregates. Contract `fhir-procedure` v1.0.0;
  the feed also joined feed-health monitoring (24 h freshness SLA).
- **Diagnostic reports** — synthetic FHIR `DiagnosticReport`
  resources (LOINC panels, LAB/RAD/ECG categories, hung off
  encounters with effective dates inside the encounter period)
  conformed in silver (`healthcare_de.diagnostic_reports`): latest
  version per report id, orphan reports quarantined, final-family
  reports must be issued (not before effective) with a
  normal/abnormal/critical conclusion, cancelled reports kept but
  excluded from final-only volume-by-month/category and
  turnaround (issued − effective) / abnormal-share aggregates.
  Contract `fhir-diagnostic-report` v1.0.0; the feed also joined
  feed-health monitoring (24 h freshness SLA).
- **Coverage / eligibility** — synthetic FHIR `Coverage` resources
  (commercial/Medicare/Medicaid placeholder payors, primary +
  secondary order, 2025 plan-year periods with churn, a small
  uninsured share with no Coverage at all) conformed in silver
  (`healthcare_de.coverage`): latest version per coverage id,
  beneficiary/payor/subscriber/order/period validation with
  quarantine reasons, future period starts conforming (open
  enrollment), cancelled coverage excluded from aggregates.
  `member_months_by_month` derives eligibility member-months from
  active primary coverage overlapping each service month — the
  honest PMPM denominator, strictly below patients × 12 once churn
  and the uninsured count — plus active-primary coverage mix by
  type/payor. Contract `fhir-coverage` v1.0.0; the feed also joined
  feed-health monitoring (24 h freshness SLA).
- **Practitioners / provider directory** — synthetic FHIR
  `Practitioner` resources (40-provider directory independent of
  the patient panel, synthetic `NPI-` prefixed identifiers, one
  specialty qualification per provider aligned with the Encounter
  service types, qualification periods mostly covering 2025 with
  lapsed/expiring minority, ~1 in 10 inactive) conformed in silver
  (`healthcare_de.practitioners`): latest version per practitioner
  id (deactivations supersede, never double-count), name/active/
  gender/NPI/specialty/qualification-period validation with
  quarantine reasons (a bare ten-digit NPI quarantines — synthetic
  identifiers stay obviously synthetic), inactive rows excluded
  from aggregates. `specialty_mix` gives active-only network-
  adequacy counts by specialty; `expiring_qualifications` is the
  recredentialing worklist (lapsed + expiring inside a window,
  soonest first). Contract `fhir-practitioner` v1.0.0; the feed
  also joined feed-health monitoring (24 h freshness SLA).
- **Streaming ADT** — Kafka-style micro-batch ingestion
  (`healthcare_de.streaming`): patient-keyed partitioning with stable
  CRC32 hashing, offsets committed per batch, duplicate control-id and
  replay protection (exactly-once effect), watermark with late-event
  quarantine, poison-pill handling, and checkpoint/restore — maintaining
  a live inpatient census from A01/A08/A03 events. Demo:
  `python -m healthcare_de.streaming`.
- **Databricks notebooks** — `notebooks/` holds Databricks
  source-format PySpark versions of the medallion pipeline against
  Unity Catalog Delta tables. `01_bronze_ingestion.py` lands raw FHIR
  NDJSON with ingestion metadata and a SHA-256 payload hash, writing
  through a Delta `MERGE` keyed on
  `(record_type, natural_key, payload_hash)` so batch replays insert
  nothing twice. `02_silver_conformance.py` dedupes bronze patients,
  quarantines validation failures with reasons, and builds the SCD2
  patient dimension with window functions, applied via Delta `MERGE`
  on the stable surrogate `patient_key` (new versions insert, closed
  versions update). `03_gold_marts.py` conforms Encounter/Claim facts
  from bronze (dedupe, quarantine with reasons, `DECIMAL(18,2)` money)
  and builds patient 360, PMPM (member denominator), and 30-day
  readmissions, each applied as a full-rebuild Delta `MERGE` on its
  natural key. Catalog/schema/path are widgets with placeholder
  defaults; no credentials live in the notebooks.
- **Power BI spec** — `docs/powerbi.md` specifies the semantic model
  over the gold marts: star schema (patient/date/condition dimensions,
  encounter/claim/condition facts, PMPM/readmission/patient-360 marts),
  single-direction relationships, and DAX measures for PMPM (member
  denominator, ratio of sums), 30-day readmission rate (matured
  discharge denominator), and condition prevalence (distinct active
  patients over current population), with page layouts, RLS pattern,
  and tie-out checks against the Python/dbt definitions.
- **Architecture** — `docs/architecture.md` diagrams the platform in
  Mermaid (system context, daily batch sequence, streaming ADT path,
  silver→gold data model, deployment view) with a component map tying
  every box to a real file, the idempotency/quarantine/reconciliation
  decisions, failure-and-replay behaviour, and an explicit
  not-built-yet list. Tests pin the doc to the repo so the diagram
  cannot drift from the code.
- **Data contracts** — `contracts/` holds one YAML contract per source
  feed (FHIR Patient/Encounter/Claim/Condition/Observation/
  MedicationRequest/Procedure/DiagnosticReport/Coverage/Practitioner + HL7 ADT): schema with per-field PHI flags,
  freshness/completeness SLAs (24 h batch, 1 h ADT lateness), owners,
  and quality rules naming the exact quarantine reason each violation
  produces and the module that enforces it. `contracts/README.md`
  covers enforcement points, semantic versioning/breaking changes,
  and PHI handling; tests pin every contract to the generator fields,
  conformance quarantine reasons, and quality-gate SLA defaults so
  contracts cannot drift from the code.
- **Results** — the Results section below is generated by
  `healthcare_de.results` from a seeded synthetic run (200 patients),
  and tests pin it verbatim so published metrics cannot drift.
- **Infrastructure (Terraform)** — `infra/` builds the production-style
  platform one module at a time, placeholders only (nothing applied, no
  credentials or subscription IDs committed). `infra/modules/storage`
  is an ADLS Gen2 account with a private container per medallion zone
  (landing/bronze/silver/gold/quarantine/checkpoints), identity-only
  access (shared keys disabled), firewall default-deny, soft delete,
  and lifecycle rules that expire landing/checkpoints but never Delta
  table files; outputs (`abfss://` container URLs, account ID) feed the
  Databricks workspace, Unity Catalog, and IAM modules that follow.
  `infra/modules/databricks-workspace` is a premium workspace (Unity
  Catalog requires premium) injected into its own VNet — delegated
  host/container subnets, secure cluster connectivity (no public IPs),
  public network access disabled with the UI/API over a Private Link
  endpoint, and a system-assigned access connector whose identity the
  IAM module will grant on storage; its subnet IDs feed the storage
  firewall. `infra/modules/unity-catalog` assigns a metastore
  (Delta Sharing internal-only, no force-destroy) to that workspace,
  registers the access connector as the storage credential, exposes
  the storage containers as external locations (landing read-only),
  and creates the isolated `healthcare` catalog with bronze/silver/
  gold/quarantine schemas matching the notebooks' widget defaults —
  owner only, no data grants yet. `infra/modules/iam` grants the
  storage data plane, container-scoped: the access connector and the
  pipeline identity read landing and write bronze/silver/gold/
  quarantine/checkpoints, a separate ingestion identity writes landing
  alone, and humans get no direct storage access (optional read-only
  break-glass group, off by default) so Unity Catalog masking cannot
  be bypassed. Tests pin the security settings in plain Python.
- **Delta DDL + maintenance** — `sql/delta/` declares the seven
  medallion Delta tables the notebooks write (bronze partitioned by
  `(ingested_date, record_type)` exactly as the bronze notebook writes,
  silver/gold unpartitioned keyed tables, `DECIMAL(18,2)` money, CHECK
  constraints mirroring the conformance rules, 30-day log/deleted-file
  retention, auto-compaction), all `CREATE TABLE IF NOT EXISTS` so
  table shape is reviewed before the first write instead of inferred
  from it. `notebooks/04_delta_maintenance.py` is the weekly
  maintenance job — `OPTIMIZE ... ZORDER` on each table's lookup/MERGE
  key, `ANALYZE`, then `VACUUM RETAIN 720 HOURS` matching the DDL
  retention (never inside it), dry-run by default;
  `sql/delta/04_maintenance.sql` carries the same plan for ad-hoc SQL.
  Tests pin DDL columns to the notebook column constants and the SQL
  plan to the notebook's generated statements.
- **Unity Catalog grants** — `infra/modules/unity-catalog-grants`
  applies the reviewed grant matrix on the catalog the unity-catalog
  module created grant-free, minimum-necessary as if it held PHI: the
  pipeline service principal is the only writer (bronze/silver/gold/
  quarantine, plus `READ_FILES` on the read-only landing external
  location), data engineers read silver/gold/quarantine (never raw
  bronze), analysts and the Power BI service principal read gold marts
  only, and nobody gets `ALL_PRIVILEGES`, `MANAGE`, or direct file
  access to the medallion containers — file access would bypass table
  grants and PHI masking. `databricks_grants` is
  authoritative, so out-of-band UI grants are removed on apply and
  access changes go through code review; tests pin the exact matrix.
- **PHI masks + row filters** — `sql/governance/` layers fine-grained
  control on the grant matrix: only the `healthcare-phi-unmasked`
  break-glass group (pipeline service principal + time-boxed humans)
  sees raw PHI. Everyone else gets names redacted, patient ids as
  deterministic `pat-…` pseudonyms (joins still work), birth dates
  year-only and service dates month-only on `silver.dim_patient`,
  quarantine, `gold.patient_360`, and `gold.readmissions`; row
  filters limit non-privileged readers to current SCD2 versions and
  90 days of quarantine. Gold marts carry no row filter (full-
  population PMPM/readmission aggregates must not lose rows) and
  bronze relies on the grant boundary (no human `SELECT`, no file
  access). Tests pin every attachment to a real DDL column/type and
  the silver/gold function copies to each other.
- **Lineage** — `docs/lineage.md` is the reviewed lineage record:
  Mermaid table graph from the contracted source feeds through
  bronze/silver/gold to Power BI, an edge catalogue naming the
  transform code and merge key per hop, column lineage for the PMPM /
  readmissions / patient-360 marts, dbt lineage, how Unity Catalog
  observed lineage (`system.access.table_lineage` /
  `column_lineage`) complements the reviewed record, and the
  downstream impact-analysis order for contract, silver, gold, and
  PHI changes. Tests pin every Delta table, contract, notebook, and
  dbt model to the doc so it cannot drift from the code.
- **Pipeline SLA monitoring** — `healthcare_de.monitoring` judges
  one logical date's stage runs (bronze → silver → gold → quality,
  the Airflow task chain) against explicit SLAs: per-stage deadlines
  (6/8/10/12 h after logical-date midnight UTC) and duration budgets,
  completeness, latest-attempt status, strict stage order, and retry
  counts capped at the DAG's initial try + 2 retries, with the
  quality gate's midday deadline as the consumer-facing pipeline
  SLA. Missing stages warn before their deadline and fail after it;
  finishing inside the last 20% of a window warns (no retry
  headroom). The evaluation clock is explicit, run metadata carries
  no patient data, and the report renders as JSON + Markdown with a
  gating exit code (`docs/monitoring.md`).
- **Feed health + alerts** — `evaluate_feed_health` judges the
  landed data per feed: freshness against the contract SLAs (24 h
  daily FHIR batch, 1 h HL7 ADT lateness; last-20% warns, future
  timestamps beyond clock skew fail as bad metadata) and volume
  against the median of prior logical dates (warn outside
  0.7–1.3x, fail outside 0.4–1.6x; empty feeds always fail,
  insufficient history warns instead of guessing). Missing,
  duplicate, unknown, or future-dated feed records fail loudly.
  `build_alert_payload` aggregates every non-pass SLA/feed check
  into one vendor-neutral payload — severity critical (fail) or
  warning, deterministic `dedupe_key` from logical date + check
  names/statuses so re-evaluations deduplicate, no endpoints or
  credentials; all-pass produces no alert.
- **Incremental CDC loads** — `healthcare_de.cdc` applies
  insert/update/delete change events to keyed silver state instead
  of rebuilding by logical date: merge keys declared once per entity
  (`MERGE_KEYS`, pinned by tests to the silver row fields, composite
  `(patient_id, code)` for condition/medication grains), events
  applied in source-sequence order with stale changes skipped,
  deletes leaving tombstones so a stale insert cannot resurrect a
  row, whole-batch replay a counted no-op via remembered event ids,
  malformed events quarantined with reasons, and a per-entity
  checkpoint that only advances past applied work.
  `diff_snapshots` captures CDC events from two full snapshots
  (deterministic event ids, so re-diffs replay as duplicates), and
  `merge_sql` renders the matching Delta `MERGE` — sequence guard,
  tombstone deletes (`_cdc_deleted`), validated identifiers — so
  local semantics and the Databricks statement cannot drift.
- **Backfill / replay** — `healthcare_de.backfill` reprocesses a
  range of logical dates, oldest first and sequential, with the two
  repairs kept distinct: backfill re-runs bronze → silver → gold →
  quality for days that never ran, replay re-runs downstream stages
  only from landed bronze after a transform fix and never rewrites
  bronze. Dry-run plans write nothing, ranges over 366 days need an
  explicit cap raise, a JSON manifest is written after every date so
  `--resume` skips only succeeded dates whose outputs still exist
  (parameter-mismatched manifests are refused), and the first failure
  stops the run with later dates marked `not_run` unless
  `--continue-on-error` is opted into (`docs/backfill.md`).
- **Performance tuning** — `docs/performance.md` records the
  partition/clustering choice per Delta table and the query pattern
  it serves: bronze partitioned by `(ingested_date, record_type)`
  with ZORDER on the replay identity, silver/gold unpartitioned and
  ZORDERed on their MERGE/lookup keys, `gold.pmpm` plain OPTIMIZE
  (12 rows/year), plus a liquid-clustering assessment (adopt for new
  tables, migrate existing ones only on a measured trigger) and the
  five measurements to take before any relayout. Tests pin every
  layout claim to the DDL and maintenance plan.
- **CI** — GitHub Actions workflow (`.github/workflows/ci.yml`) runs
  the unit tests on Python 3.10/3.12 plus an end-to-end pipeline smoke
  test on every push and pull request.

## Results

<!-- results:start -->

Generated by `python -m healthcare_de.results` from a seeded synthetic run (seed 42, 200 patients, logical date 2026-01-15). Tests pin this section to the code, so these numbers are what the pipeline actually produces today — synthetic data only, no real patients.

| Layer | Result |
| --- | --- |
| Bronze | 1,264 records landed (200 Patient, 532 Encounter, 532 Claim) |
| Silver patients | 200 SCD2 rows, 200 current, 0 quarantined, 0 duplicates removed |
| Silver conditions | 299 (patient, ICD-10) rows, 184 active chronic |
| Silver observations | 610 rows, 465 abnormal (76.2%) |
| Silver medications | 714 current (patient, RxNorm) rows, 515 active, 39 polypharmacy (≥5 active) patients |
| Gold facts | 532 encounter facts (187 inpatient), 532 claim facts, 0 quarantined |
| Gold marts | patient 360: 200 rows; PMPM: 12 service months; readmissions: 10 rows |
| Quality gate | PASS — 11 reconciliation checks (11 pass) |

**Cost.** Total claim cost $3,094,625.02 over 2,400 member-months = $1,289.43 PMPM overall; monthly PMPM ranges $889.24 (2025-05) to $1,750.13 (2025-01). PMPM is a ratio of sums with the member denominator, per `docs/powerbi.md`.

**Readmissions.** 10 inpatient readmissions within 30 days of a prior discharge (5.3% of 187 inpatient encounters; same-day transfers excluded). The Power BI rate additionally restricts the denominator to discharges matured by 2025-12-01 (30 days before the latest encounter, 2025-12-31).

**Most prevalent active conditions** (distinct patients):

| ICD-10 | Condition | Patients | Prevalence |
| --- | --- | ---: | ---: |
| E11.9 | Type 2 diabetes mellitus without complications | 35 | 17.50% |
| J45.909 | Unspecified asthma, uncomplicated | 34 | 17.00% |
| I10 | Essential (primary) hypertension | 31 | 15.50% |
| I50.9 | Heart failure, unspecified | 31 | 15.50% |
| N18.3 | Chronic kidney disease, stage 3 | 27 | 13.50% |

<!-- results:end -->

## Stack

Python · PySpark · Delta Lake · dbt · SQL · Airflow · pytest

## Layout

```
src/healthcare_de/   ingestion, transforms, quality, pipeline, results
dags/                Airflow DAG (thin: calls healthcare_de.pipeline)
notebooks/           Databricks PySpark notebooks (bronze/silver/gold)
tests/               unit tests (pytest)
docs/                architecture, Power BI spec, lineage, monitoring, backfill, performance
contracts/           YAML data contract per source feed
infra/               Terraform modules + examples (placeholders only)
sql/delta/           Delta table DDL + maintenance statements
sql/governance/      Unity Catalog PHI masks + row filters
data/synthetic/      generated sample data (git-ignored outputs)
```

## Contributing

See `CONTRIBUTING.md` for setup, run/test commands, and the project
invariants (synthetic data only, deterministic seeds, quarantine with
reasons, idempotent by logical date, docs pinned to code by tests).

## License

MIT — see `LICENSE`.

## Roadmap

- [x] Project scaffold + synthetic FHIR generator
- [x] Bronze ingestion for FHIR bundles and HL7 ADT feeds
- [x] Silver conformance: dedupe, SCD2 patient dimension, quarantine
- [x] Gold marts: patient 360, PMPM claims, readmissions
- [x] dbt models + tests for gold layer
- [x] Data-quality reconciliation report
- [x] Airflow DAGs
- [ ] CI (workflow written; pending GitHub App `workflows` permission to push it)
- [x] FHIR Condition: synthetic problem list, silver conformance, prevalence
- [x] FHIR Observation (vitals/labs) + MedicationRequest
- [x] Streaming ingestion (Kafka-style micro-batch) for ADT events

### Phase 2 — Portfolio-grade

- [x] Databricks/PySpark notebooks: bronze, silver, gold (Delta MERGE,
      medallion tables in Unity Catalog)
- [x] Power BI dashboard spec (`docs/powerbi.md`): data model + DAX
      measures for PMPM, readmissions, prevalence
- [x] Architecture diagram (`docs/architecture.md`): Mermaid + narrative
- [x] Data contracts (`contracts/`): YAML per source — schema, SLAs,
      quality rules, owners
- [x] README results section with real run outputs/metrics from
      synthetic data (`healthcare_de.results`, test-pinned)
- [x] CONTRIBUTING + LICENSE polish

### Phase 3 — Production-style

- [x] Terraform: storage module (`infra/modules/storage`)
- [x] Terraform: Databricks workspace module (`infra/modules/databricks-workspace`)
- [x] Terraform: Unity Catalog metastore, catalogs, schemas (`infra/modules/unity-catalog`)
- [x] Terraform: IAM/roles (`infra/modules/iam`)
- [x] Delta Lake table DDL + OPTIMIZE/ZORDER/VACUUM maintenance jobs
- [x] Unity Catalog governance: grants
- [x] Unity Catalog governance: row filters / PHI column masking
- [x] Lineage documentation (`docs/lineage.md`)
- [x] Monitoring/alerting: pipeline SLA checks
- [x] Monitoring/alerting: freshness + volume anomaly checks, alert payloads
- [x] FHIR Encounter expansion (generator + silver + tests)
- [x] FHIR Procedure (generator + silver + tests)
- [x] FHIR DiagnosticReport (generator + silver + tests)
- [x] FHIR Coverage (generator + silver + tests)
- [x] FHIR Practitioner (generator + silver + tests)
- [x] Incremental CDC-style loads with merge keys
- [x] Backfill/replay tooling
- [x] Performance tuning notes: partition/clustering choices

