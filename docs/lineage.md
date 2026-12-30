# Data lineage

Where every table in this platform comes from, what transforms it, and
what breaks downstream when a source changes. This document is the
reviewed, code-pinned lineage record: tests
(`tests/test_lineage_doc.py`) fail if a Delta table, data contract,
notebook, or dbt model exists in the repo but is missing here, so the
graph below cannot silently drift from the code.

Synthetic data only, as everywhere in this repository. Catalog names
use the placeholder `healthcare` catalog from the notebooks and
`sql/delta/` DDL; no credentials, account IDs, or endpoints appear
here.

## How to read this

- **Table lineage** — one edge per (source → target) pair, with the
  code that performs the transform and the key the write merges on.
  If an edge is not in the table, the data does not flow that way.
- **Column lineage** — for the three gold marts, where each output
  column comes from and how it is derived. This is the level an
  auditor or a metric owner actually asks about.
- **Runtime lineage** — what Unity Catalog captures automatically at
  query time in a real deployment, and how it complements (not
  replaces) this reviewed record.
- **Impact analysis** — the change process: what to check, in what
  order, when a source contract or a transform changes.

Two execution paths implement the same lineage: the local Python
package (`src/healthcare_de/`, orchestrated by
`healthcare_de.pipeline` / the Airflow DAG) and the Databricks
notebooks (`notebooks/`) writing Unity Catalog Delta tables. The dbt
project is a third, SQL-only path from silver to the same gold marts.
All three are pinned to the same definitions by tests (see
`docs/powerbi.md` tie-out checks and `healthcare_de.results`).

## Table lineage graph

```mermaid
flowchart LR
    subgraph sources["Source feeds (contracts/)"]
        PAT["FHIR Patient<br/>fhir-patient"]
        ENC["FHIR Encounter<br/>fhir-encounter"]
        CLM["FHIR Claim<br/>fhir-claim"]
        CON["FHIR Condition<br/>fhir-condition"]
        OBS["FHIR Observation<br/>fhir-observation"]
        MED["FHIR MedicationRequest<br/>fhir-medication-request"]
        PROC["FHIR Procedure<br/>fhir-procedure"]
        DIAG["FHIR DiagnosticReport<br/>fhir-diagnostic-report"]
        COV["FHIR Coverage<br/>fhir-coverage"]
        PRAC["FHIR Practitioner<br/>fhir-practitioner"]
        ADT["HL7 v2 ADT<br/>hl7-adt"]
    end

    BRONZE[("healthcare.bronze.<br/>bronze_fhir_resources")]
    DIM[("healthcare.silver.<br/>dim_patient")]
    QP[("healthcare.silver.<br/>quarantine_patient")]
    QF[("healthcare.silver.<br/>quarantine_fact")]
    FACTS["silver fact_encounter /<br/>fact_claim (conformed)"]
    P360[("healthcare.gold.<br/>patient_360")]
    PMPM[("healthcare.gold.<br/>pmpm")]
    READM[("healthcare.gold.<br/>readmissions")]
    CENSUS["streaming inpatient<br/>census (in-memory)"]
    QUALITY["quality report<br/>(JSON + Markdown)"]
    PBI["Power BI semantic<br/>model (docs/powerbi.md)"]

    PAT --> BRONZE
    ENC --> BRONZE
    CLM --> BRONZE
    CON --> BRONZE
    OBS --> BRONZE
    MED --> BRONZE
    PROC --> BRONZE
    DIAG --> BRONZE
    COV --> BRONZE
    PRAC --> BRONZE
    ADT --> BRONZE
    ADT --> CENSUS

    BRONZE -->|"Patient records"| DIM
    BRONZE -->|"invalid Patient"| QP
    BRONZE -->|"Encounter / Claim"| FACTS
    BRONZE -->|"invalid fact"| QF
    DIM --> P360
    FACTS --> P360
    FACTS --> PMPM
    DIM -->|"member denominator"| PMPM
    FACTS --> READM
    DIM --> QUALITY
    FACTS --> QUALITY
    BRONZE --> QUALITY
    P360 --> PBI
    PMPM --> PBI
    READM --> PBI
```

Condition, Observation, MedicationRequest, Procedure,
DiagnosticReport, Coverage, and Practitioner are conformed in
silver by `healthcare_de.conditions`, `healthcare_de.observations`,
`healthcare_de.medications`, `healthcare_de.procedures`,
`healthcare_de.diagnostic_reports`, `healthcare_de.coverage`, and
`healthcare_de.practitioners` respectively (prevalence, abnormal
flags, active-med/polypharmacy derivations, completed-only
procedure volume/top-CPT aggregates, final-only report
volume/turnaround/abnormal-share aggregates, active-primary
eligibility member-months -- the PMPM denominator -- and coverage
mix, active specialty mix and the recredentialing worklist). They land in bronze under the
same contract as every other FHIR feed; their silver outputs feed the
Power BI prevalence measures and the README results, and are not yet
materialised as Unity Catalog Delta tables — the DDL in `sql/delta/`
covers the seven tables the notebooks write. That gap is deliberate
and visible here rather than implied away.

## Edge catalogue

| # | Source | Target | Transform (code) | Grain / merge key | Refresh |
| --- | --- | --- | --- | --- | --- |
| 1 | FHIR Patient / Encounter / Claim / Condition / Observation / MedicationRequest / Procedure / DiagnosticReport / Coverage / Practitioner bundles (`contracts/fhir-*.yaml`) | `healthcare.bronze.bronze_fhir_resources` | `notebooks/01_bronze_ingestion.py`; locally `healthcare_de.bronze.ingest_fhir_bundle` | one row per resource; Delta `MERGE` on `(record_type, natural_key, payload_hash)` | daily batch, replay-safe |
| 2 | HL7 v2 ADT messages (`contracts/hl7-adt.yaml`) | `healthcare.bronze.bronze_fhir_resources` (batch) and streaming census | `healthcare_de.bronze.parse_hl7_adt`; `healthcare_de.streaming` micro-batch consumer | one row per message; stream dedupes on control id | batch daily; stream continuous |
| 3 | `bronze_fhir_resources` where `record_type = 'Patient'` | `healthcare.silver.dim_patient` | `notebooks/02_silver_conformance.py`; locally `healthcare_de.silver.conform_patients` | SCD Type 2 versions; `MERGE` on surrogate `patient_key` | daily, idempotent by logical date |
| 4 | `bronze_fhir_resources` Patient rows failing validation | `healthcare.silver.quarantine_patient` | same silver conformance step, quarantine branch with reason codes from `contracts/fhir-patient.yaml` | one row per rejected record + reason | daily |
| 5 | `bronze_fhir_resources` Encounter / Claim rows | conformed `fact_encounter` / `fact_claim` (dbt sources in `dbt/models/sources.yml`) | `notebooks/03_gold_marts.py` fact conformance; locally `healthcare_de.gold.conform_facts` | one row per `encounter_id` / `claim_id`; money `DECIMAL(18,2)` | daily |
| 6 | Encounter / Claim rows failing validation | `healthcare.silver.quarantine_fact` | same gold-notebook conformance step, quarantine branch | one row per rejected record + reason | daily |
| 7 | `silver.dim_patient` (current) + conformed facts | `healthcare.gold.patient_360` | `notebooks/03_gold_marts.py`; locally `healthcare_de.gold.patient_360`; dbt `mart_patient_360` | one row per patient; full-rebuild `MERGE` on `patient_key` | daily |
| 8 | conformed `fact_claim` + `silver.dim_patient` | `healthcare.gold.pmpm` | `notebooks/03_gold_marts.py`; locally `healthcare_de.gold.pmpm`; dbt `mart_pmpm` | one row per service month; `MERGE` on `service_month` | daily |
| 9 | conformed `fact_encounter` (inpatient) | `healthcare.gold.readmissions` | `notebooks/03_gold_marts.py`; locally `healthcare_de.gold.readmissions`; dbt `mart_readmissions` | one row per readmission; `MERGE` on `readmission_encounter_id` | daily |
| 10 | bronze + silver + gold row counts and keys | quality report | `healthcare_de.quality.build_reconciliation` | 11 reconciliation checks, pass/warn/fail | every pipeline run, gates consumption |
| 11 | `gold.patient_360`, `gold.pmpm`, `gold.readmissions` (+ silver condition prevalence) | Power BI semantic model | spec in `docs/powerbi.md` (DAX measures, RLS) | measures are ratios of sums over the marts | scheduled refresh after gold |
| 12 | all seven Delta tables | (maintenance, no data change) | `notebooks/04_delta_maintenance.py`, `sql/delta/04_maintenance.sql` | `OPTIMIZE ... ZORDER`, `ANALYZE`, `VACUUM RETAIN 720 HOURS` | weekly, dry-run by default |
| 13 | source change events (insert/update/delete + source sequence), or two full snapshots via `diff_snapshots` | keyed silver state per entity (Delta silver tables on Databricks) | `healthcare_de.cdc.apply_cdc_batch`; `merge_sql` renders the Delta `MERGE` | merge key per `MERGE_KEYS` (composite `(patient_id, icd10_code)` / `(patient_id, rxnorm_code)`); sequence guard + `_cdc_deleted` tombstones | incremental, replay-safe; per-entity checkpoint |
| 14 | logical-date partitions (bronze for replay; source feeds for backfill) | same medallion partitions, replaced per logical date | `healthcare_de.backfill.run_backfill` (backfill: full pipeline; replay: downstream stages only, bronze untouched) | one logical date; stage idempotency / Delta `MERGE` keys as edges 1-10 | on demand; manifest + resume, oldest first |

Governance overlays every edge into silver and gold without changing
lineage: Unity Catalog grants (`infra/modules/unity-catalog-grants`)
decide who can read each table, and PHI masks / row filters
(`sql/governance/01_phi_masks_and_row_filters.sql`) decide what
non-privileged readers see inside `silver.dim_patient`,
`silver.quarantine_patient`, `silver.quarantine_fact`,
`gold.patient_360`, and `gold.readmissions`. `gold.pmpm` carries no
mask (month aggregates, no patient columns) and bronze relies on the
grant boundary (no human `SELECT`).

## dbt lineage

The dbt project (`dbt/`) rebuilds the same gold marts in SQL from the
conformed silver sources declared in `dbt/models/sources.yml`
(`silver.dim_patient`, `silver.fact_encounter`, `silver.fact_claim`):

```mermaid
flowchart LR
    SD[("source silver.dim_patient")] --> STG_D["stg_dim_patient"]
    SE[("source silver.fact_encounter")] --> STG_E["stg_fact_encounter"]
    SC[("source silver.fact_claim")] --> STG_C["stg_fact_claim"]
    STG_D --> M360["mart_patient_360"]
    STG_E --> M360
    STG_C --> M360
    STG_C --> MPMPM["mart_pmpm"]
    STG_D -->|"member denominator"| MPMPM
    STG_E --> MREAD["mart_readmissions"]
```

Singular tests in `dbt/tests/` guard the edges: PMPM reconciles to
claims, readmissions respect the 30-day window, and patient 360 covers
every current patient. `dbt docs generate` renders this graph from
the same `ref()`/`source()` declarations the tests here pin.

## Column lineage — gold marts

### `gold.pmpm` (cost per member per month)

| Output column | Source | Derivation |
| --- | --- | --- |
| `service_month` | `fact_claim` service period | month truncation of claim service start |
| `total_cost` | `fact_claim.total` | `SUM` of exact `DECIMAL(18,2)` claim totals in the month |
| `member_months` | `silver.dim_patient` current population | member denominator for the month: enrolled/current member count (ratio of sums, never an average of ratios); months with no claims are omitted, not zero-filled |
| `pmpm` | `total_cost`, `member_months` | `total_cost / member_months`, rounded half-up to cents |

### `gold.readmissions` (30-day inpatient readmissions)

| Output column | Source | Derivation |
| --- | --- | --- |
| `patient_id` | `fact_encounter.patient_id` | carried through; pseudonymised by mask for non-privileged readers |
| `index_encounter_id`, `readmission_encounter_id`, `index_discharge_date`, `readmission_date` | `fact_encounter` where `encounter_class = 'IMP'` | prior discharge paired with next inpatient admission for the same patient |
| `days_since_discharge` | `index_discharge_date`, `readmission_date` | date difference against the most recent prior inpatient discharge; row kept only when `1 <= days_since_discharge <= 30` (same-day transfers excluded) |

The Power BI readmission rate additionally restricts the denominator
to discharges matured 30 days before the latest encounter — see
`docs/powerbi.md`; the mart itself keeps every qualifying pair.

### `gold.patient_360`

| Output column | Source | Derivation |
| --- | --- | --- |
| `patient_id`, name, `birth_date`, `gender` | `silver.dim_patient` current SCD2 version | carried through; name/birth-date masked for non-privileged readers |
| encounter counts / last encounter | `fact_encounter` | per-patient aggregates over conformed encounters |
| claim count / total cost | `fact_claim` | per-patient aggregates; `DECIMAL(18,2)` sums |

## Runtime lineage in a real deployment

This document is the *reviewed* lineage. A deployed Unity Catalog
workspace also captures *observed* lineage automatically for every
query run through it, exposed in the system tables
`system.access.table_lineage` and `system.access.column_lineage`
(source/target table and column, run by whom, when). The two views
answer different questions and both are needed:

- Reviewed lineage (this file) says what *should* flow, including
  feeds and quarantine branches that may have no rows on a given day,
  and the local/dbt paths Unity Catalog never sees.
- Observed lineage says what *did* flow, and catches ad-hoc queries
  and notebooks outside the pipeline writing to governed tables.

Operating rule: if observed lineage shows an edge that is not in the
catalogue above, it is either a new pipeline that must be documented
here (and in `contracts/` if it is a new source) or an unreviewed
write to investigate. Column-level observed lineage is also the
evidence for PHI-mask coverage: every column carrying a PHI flag in
`contracts/*.yaml` must trace to a masked column or to a table no
human can read (bronze).

The local pipeline emits the same idea without a catalog: each run is
idempotent by logical date, bronze rows carry `batch_id`,
`ingested_at`, source system, and a SHA-256 `payload_hash`, and the
quality report reconciles bronze → silver → gold counts per run, so
any gold row can be traced back to the exact bronze payload and batch
that produced it.

## Impact analysis — changing something safely

When a source or transform changes, walk the graph downstream in
this order before merging:

1. **Contract first.** A source schema/SLA change starts in
   `contracts/<feed>.yaml` (semantic version bump; breaking changes
   per `contracts/README.md`). The contract tests pin schema fields,
   PHI flags, and quarantine reasons to the generators and
   conformance code, so a contract-only change fails tests until the
   code follows — that is intentional.
2. **Bronze is append-only.** New fields land in bronze without
   breaking existing rows; a renamed/removed field breaks silver
   conformance, which quarantines with a reason rather than dropping
   silently. Check `quarantine_patient` / `quarantine_fact` volume
   after the first run (`healthcare_de.monitoring` feed-health
   volume checks alert on the shift).
3. **Silver shape changes** (new `dim_patient` column, SCD2 rule
   change) propagate to `gold.patient_360`, the PMPM member
   denominator, dbt staging models, and the Power BI model. Update
   `sql/delta/02_silver.sql`, the silver notebook, and the dbt
   `sources.yml` column tests together.
4. **Gold definition changes** (PMPM denominator, readmission window)
   must move in all three implementations — Python
   (`healthcare_de.gold`), notebook (`03_gold_marts.py`), dbt marts —
   plus the DAX measures in `docs/powerbi.md` and the pinned README
   results (`healthcare_de.results`). Tests enforce the tie-out.
5. **New PHI column** anywhere downstream of bronze needs a mask in
   `sql/governance/` (or a documented reason it needs none, like
   `gold.pmpm`) and a grant-matrix review before it is readable.
6. **Retiring a table or feed** removes its edges here, its contract,
   and its grants in the same change; observed lineage with no
   reviewed edge is treated as an incident, not documentation debt.

## What lineage does not cover yet

- Condition / Observation / MedicationRequest silver outputs are not
  yet Unity Catalog tables (see the note under the graph); when they
  are materialised, their DDL, grants, masks, and edges land together.
- Streaming census state is in-memory with checkpoint/restore
  (`healthcare_de.streaming`); persisting census snapshots to a gold
  table is future work and would add an ADT → gold edge.
- External BI workbooks beyond the Power BI spec, and any reverse-ETL
  out of gold, do not exist; if they ever do, they are new edges and
  need contract + grant review first.
