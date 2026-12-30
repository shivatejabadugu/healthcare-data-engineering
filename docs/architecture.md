# Architecture

A medallion lakehouse for healthcare data: FHIR R4 and HL7 v2 sources
land raw in bronze, conform in silver, and publish analytics marts in
gold. The same transforms exist twice on purpose — as dependency-free
Python in `src/healthcare_de/` (unit-tested, runnable anywhere) and as
Databricks PySpark notebooks in `notebooks/` against Unity Catalog
Delta tables — so the logic is reviewable without a cluster and
deployable with one.

**Synthetic data only.** No real patient data, credentials, workspace
URLs, or account identifiers appear in this repository. Connection
values in notebooks and specs are placeholders (widgets / `<...>`
tokens) filled in at deploy time.

## System context

```mermaid
flowchart LR
    subgraph sources["Sources (synthetic generators stand in)"]
        FHIR["FHIR R4 bundles / NDJSON<br/>Patient, Encounter, Claim,<br/>Condition, Observation,<br/>MedicationRequest, Procedure,<br/>DiagnosticReport, Coverage,<br/>Practitioner"]
        HL7["HL7 v2 ADT feed<br/>A01 / A08 / A03"]
    end

    subgraph lakehouse["Lakehouse (Delta Lake, Unity Catalog)"]
        BRONZE[("bronze<br/>bronze_fhir_resources<br/>append-only, payload hash")]
        SILVER[("silver<br/>dim_patient (SCD2)<br/>fact_encounter, fact_condition,<br/>observations, medications")]
        GOLD[("gold<br/>patient_360, pmpm,<br/>readmissions")]
        QUAR[("quarantine<br/>quarantine_patient<br/>quarantine_fact<br/>with reason codes")]
    end

    subgraph consume["Consumption"]
        DBT["dbt models<br/>staging + marts + tests"]
        PBI["Power BI semantic model<br/>(docs/powerbi.md)"]
        QUALITY["Quality report<br/>pass / warn / fail<br/>JSON + Markdown"]
    end

    FHIR --> BRONZE
    HL7 --> BRONZE
    BRONZE --> SILVER
    BRONZE --> GOLD
    SILVER --> GOLD
    SILVER -.->|validation failures| QUAR
    GOLD -.->|validation failures| QUAR
    GOLD --> DBT
    GOLD --> PBI
    BRONZE --> QUALITY
    SILVER --> QUALITY
    GOLD --> QUALITY
```

Gold reads encounter/claim facts from bronze (conformed on the way in,
`healthcare_de.gold.conform_facts`) and the patient dimension from
silver; that is why both arrows enter gold. Everything else flows
strictly bronze → silver → gold.

## Medallion layers

| Layer  | Contents | Rules |
|--------|----------|-------|
| Bronze | Raw FHIR JSON bundles, HL7 v2 messages, claim files, exactly as received | Append-only. Add `ingested_at`, `source_system`, `batch_id`, and a SHA-256 `payload_hash`. Never update or delete. |
| Silver | Conformed, deduplicated, typed tables (patient, encounter, observation, condition, claim) | Schema enforced. Bad records go to quarantine with a reason code, never dropped silently. Patient dimension is SCD Type 2. |
| Gold   | Business marts (patient 360, PMPM, readmissions, throughput) | Modeled with dbt, tested, documented. One row per grain, stated in the model. |

## Component map

Every box above is a file in this repository; there is no component
that exists only in the diagram.

| Component | Python (tested locally) | Databricks / other |
|---|---|---|
| Synthetic sources | `src/healthcare_de/synthetic.py` | — |
| Bronze ingestion | `src/healthcare_de/bronze.py` (`ingest_fhir_bundle`, `ingest_hl7_messages`, `parse_hl7_adt`) | `notebooks/01_bronze_ingestion.py` |
| Silver patient conformance | `src/healthcare_de/silver.py` (`conform_patients`, SCD2 `build_patient_dimension`) | `notebooks/02_silver_conformance.py` |
| Silver Encounter / Condition / Observation / MedicationRequest / Procedure / DiagnosticReport / Coverage / Practitioner | `src/healthcare_de/encounters.py`, `src/healthcare_de/conditions.py`, `src/healthcare_de/observations.py`, `src/healthcare_de/medications.py`, `src/healthcare_de/procedures.py`, `src/healthcare_de/diagnostic_reports.py`, `src/healthcare_de/coverage.py`, `src/healthcare_de/practitioners.py` | — |
| Gold facts + marts | `src/healthcare_de/gold.py` (`conform_facts`, `patient_360`, `pmpm`, `readmissions`) | `notebooks/03_gold_marts.py`, `dbt/models/marts/` |
| Data quality | `src/healthcare_de/quality.py` (`build_reconciliation`) | `dbt/tests/` singular tests |
| Orchestration | `src/healthcare_de/pipeline.py` (stage functions, `--logical-date`) | `dags/healthcare_medallion_dag.py` (Airflow) |
| Incremental CDC loads | `src/healthcare_de/cdc.py` (`MERGE_KEYS`, `apply_cdc_batch`, `diff_snapshots`, `merge_sql`) | Delta `MERGE` rendered by `merge_sql` |
| Backfill / replay | `src/healthcare_de/backfill.py` (`plan_backfill`, `run_backfill`, dry-run/resume/manifest) | `docs/backfill.md` |
| Streaming ADT | `src/healthcare_de/streaming.py` (Kafka-style micro-batch, census) | — |
| Pipeline SLA + feed-health monitoring | `src/healthcare_de/monitoring.py` (`evaluate_pipeline_sla`, `evaluate_feed_health` freshness/volume anomaly, `build_alert_payload`) | — |
| Run results | `src/healthcare_de/results.py` (seeded run → generated README Results section, test-pinned) | — |
| BI spec | — | `docs/powerbi.md` |

## Daily batch flow

The Airflow DAG is deliberately thin: four tasks
(`bronze_ingest` → `silver_conform` → `gold_marts` → `quality_gate`)
that call the stage functions in `healthcare_de.pipeline`, so the
whole run reproduces outside Airflow with
`python -m healthcare_de.pipeline --logical-date 2026-01-15`.

```mermaid
sequenceDiagram
    participant DAG as Airflow DAG<br/>(logical date = D)
    participant Bronze as bronze
    participant Silver as silver
    participant Gold as gold
    participant Quality as quality gate

    DAG->>Bronze: run_bronze(D) — ingest FHIR + HL7, batch_id from D
    Note over Bronze: replay-safe: MERGE on<br/>(record_type, natural_key, payload_hash)
    DAG->>Silver: run_silver(D) — dedupe, validate, SCD2 dim_patient
    Silver-->>Silver: failures to quarantine_patient with reasons
    DAG->>Gold: run_gold(D) — facts, patient_360, pmpm, readmissions
    Gold-->>Gold: failures to quarantine_fact with reasons
    DAG->>Quality: run_quality(D) — reconciliation bronze/silver/gold
    alt any check fails
        Quality-->>DAG: fail the run (not just a log line)
    else pass / warn
        Quality-->>DAG: publish report (JSON + Markdown)
    end
```

Idempotency is by logical date: re-running day D replaces day D's
partitions instead of duplicating rows, so retries and backfills are
the same operation as the original run. In the notebooks the same
guarantee comes from Delta `MERGE` keys — bronze on
`(record_type, natural_key, payload_hash)`, the patient dimension on
the stable surrogate `patient_key`, each gold mart on its natural
key — never from append-and-hope.

## Streaming ADT path

ADT events take a separate, near-real-time path
(`healthcare_de.streaming`) that maintains a live inpatient census
instead of waiting for the daily batch:

```mermaid
flowchart LR
    ADT["HL7 ADT events<br/>A01 admit, A08 update,<br/>A03 discharge"] --> PART["Partition by patient<br/>stable CRC32 hash"]
    PART --> BATCH["Micro-batch consumer<br/>offsets committed per batch"]
    BATCH --> DEDUPE{"control-id<br/>seen before?"}
    DEDUPE -->|yes| SKIP["skip (exactly-once effect)"]
    DEDUPE -->|no| WM{"inside<br/>watermark?"}
    WM -->|late| LATE[("late-event<br/>quarantine")]
    WM -->|on time| CENSUS[("inpatient census<br/>checkpoint / restore")]
    BATCH -.->|poison pill| LATE
```

The batch bronze layer remains the system of record; the census is a
derived view that can be rebuilt by replaying the feed, which is why
checkpoint/restore and replay protection matter more here than raw
throughput.

## Data model (silver → gold)

```mermaid
erDiagram
    dim_patient ||--o{ fact_encounter : "patient_id"
    dim_patient ||--o{ fact_claim : "patient_id"
    dim_patient ||--o{ fact_condition : "patient_id"
    fact_encounter ||--o{ fact_claim : "encounter_id (nullable)"
    dim_patient ||--o| patient_360 : "patient_id"
    fact_encounter ||--o{ readmissions : "index / readmission encounter"

    dim_patient {
        string patient_key "surrogate, one per version"
        string patient_id "natural key"
        date effective_from
        date effective_to
        boolean is_current
    }
    fact_encounter {
        string encounter_id
        string patient_id
        string encounter_class "IMP / AMB / EMER"
        date start_date
        date end_date
    }
    fact_claim {
        string claim_id
        string patient_id
        string service_month
        decimal total "DECIMAL(18,2)"
    }
    fact_condition {
        string patient_id
        string icd10_code
        string clinical_status
        boolean is_chronic
    }
    patient_360 {
        string patient_id
        int encounter_count
        decimal total_claim_cost
    }
    pmpm {
        string service_month
        decimal total_cost
        int member_months "member denominator"
        decimal pmpm
    }
    readmissions {
        string patient_id
        string index_encounter_id
        string readmission_encounter_id
        int days_since_discharge "1-30, inpatient only"
    }
```

Grains are the contract: `dim_patient` one row per patient version,
`fact_condition` one row per (patient, ICD-10 code) with the latest
clinical status winning, `pmpm` one row per service month with
enrolled members — never claimants — in the denominator, and
`readmissions` one row per 30-day inpatient readmission. The Power BI
model in `docs/powerbi.md` mirrors these grains exactly and is tested
against them.

## Key design decisions

1. **Idempotency first.** Every load is keyed by `batch_id` + natural key,
   so re-running a day replaces that day's partition instead of
   duplicating rows.
2. **Quarantine, don't drop.** A record that fails validation is evidence
   about the source system. It lands in `quarantine_*` with the failure
   reason so it can be replayed after a fix.
3. **PHI hygiene by construction.** Only synthetic data exists here, but
   the code treats identifiers as if they were real: names live only in
   the silver patient dimension (dropped at BI import, see
   `docs/powerbi.md`), facts and marts key on `patient_id`, and no gold
   mart carries free-text clinical notes.
4. **Reconciliation is a deliverable.** Bronze, silver and gold row counts
   are reconciled per batch; a mismatch fails the run, not just a log line.
5. **Logic twice, definitions once.** Python modules, Databricks
   notebooks, dbt models, and the Power BI spec implement the same
   definitions (PMPM denominator, readmission window, prevalence);
   tests pin the specs to the code so the copies cannot drift silently.

## Deployment view

```mermaid
flowchart TB
    subgraph dev["Local / CI"]
        PY["Python package + pytest<br/>src/healthcare_de, tests/"]
        DBTDEV["dbt project<br/>dbt/ (profiles.yml.example)"]
    end
    subgraph cloud["Cloud (placeholder values, Phase 3 Terraform)"]
        UC["Unity Catalog<br/>catalog: &lt;catalog&gt;<br/>schemas: bronze / silver / gold"]
        DBX["Databricks workspace<br/>notebooks/01-03 as jobs"]
        AF["Airflow<br/>dags/healthcare_medallion_dag.py"]
        BI["Power BI workspace<br/>semantic model over gold"]
    end
    PY -->|same transforms| DBX
    DBTDEV --> UC
    AF --> DBX
    DBX --> UC
    UC --> BI
```

Nothing in the cloud box is provisioned by this repository yet —
catalog, schema, and path are notebook widgets with placeholder
defaults, and the Terraform that would create the workspace, storage,
and Unity Catalog objects is Phase 3 roadmap work. The diagram shows
where each artifact lands, not infrastructure that exists.

## Failure and replay

- **Bad source records** → quarantine with a reason code; fix the
  source or the rule, then replay the quarantined rows. Bronze keeps
  the original payload, so replay never needs the source system.
- **Failed daily run** → re-run the same logical date; partition
  replacement and MERGE keys make the retry converge to the same
  state as a clean run.
- **Duplicate / replayed stream events** → control-id dedupe gives an
  exactly-once effect on the census; late events past the watermark
  are quarantined rather than silently rewriting history.
- **Incremental CDC batch** → `healthcare_de.cdc` applies
  insert/update/delete events on the declared merge key in
  source-sequence order; stale changes skip, deletes tombstone,
  replayed batches count as duplicates and change nothing, and the
  per-entity checkpoint only advances past applied work. The same
  semantics render as a Delta `MERGE` (`merge_sql`) for Databricks.
- **Range repair** → `healthcare_de.backfill` reprocesses logical
  dates oldest-first: backfill (full pipeline) for days that never
  ran, replay (downstream only, bronze untouched) after a transform
  fix. Dry-run first, 366-day cap unless raised explicitly, JSON
  manifest after every date, `--resume` skips only succeeded dates
  whose outputs still exist, first failure stops the run
  (`docs/backfill.md`).
- **Reconciliation mismatch** → the quality gate fails the run before
  gold is consumed, with the failing check named in the report.

## What is not built yet

Tracked in the README roadmap, not hidden: CI workflow push (pending
GitHub App `workflows` permission) and the rest of the Phase 3
production layer. Built so far: Terraform (storage, Databricks
workspace, Unity Catalog, IAM, Unity Catalog grants), Delta table DDL
with OPTIMIZE/ZORDER/VACUUM maintenance (`sql/delta/`,
`notebooks/04_delta_maintenance.py`), and Unity Catalog PHI column
masking + row filters (`sql/governance/`), lineage documentation
(`docs/lineage.md`), and pipeline SLA monitoring
(`healthcare_de.monitoring`, `docs/monitoring.md`, including
freshness/volume anomaly checks and alert payloads), and the
expanded Encounter feed with silver conformance
(`healthcare_de.encounters`), the FHIR Procedure feed with
silver conformance (`healthcare_de.procedures`), and the FHIR
DiagnosticReport feed with silver conformance
(`healthcare_de.diagnostic_reports`), the FHIR Coverage feed
with silver conformance (`healthcare_de.coverage`), and the FHIR
Practitioner feed with silver conformance
(`healthcare_de.practitioners`), and incremental CDC-style loads
with merge keys (`healthcare_de.cdc`), backfill/replay tooling
(`healthcare_de.backfill`, `docs/backfill.md`), and performance-
tuning notes (`docs/performance.md`: per-table partition/clustering
choices pinned to the DDL, liquid-clustering assessment). That
completes the Phase 2 and Phase 3 roadmap. Not built yet: nothing
else in Phase 2/3 — only the CI workflow push above remains.
