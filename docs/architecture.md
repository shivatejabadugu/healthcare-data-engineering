# Architecture

## Medallion layers

| Layer  | Contents | Rules |
|--------|----------|-------|
| Bronze | Raw FHIR JSON bundles, HL7 v2 messages, claim files, exactly as received | Append-only. Add `ingested_at`, `source_system`, `batch_id`. Never update or delete. |
| Silver | Conformed, deduplicated, typed tables (patient, encounter, observation, condition, claim) | Schema enforced. Bad records go to quarantine with a reason code, never dropped silently. Patient dimension is SCD Type 2. |
| Gold   | Business marts (patient 360, PMPM, readmissions, throughput) | Modeled with dbt, tested, documented. One row per grain, stated in the model. |

## Key design decisions

1. **Idempotency first.** Every load is keyed by `batch_id` + natural key,
   so re-running a day replaces that day's partition instead of
   duplicating rows.
2. **Quarantine, don't drop.** A record that fails validation is evidence
   about the source system. It lands in `quarantine_*` with the failure
   reason so it can be replayed after a fix.
3. **PHI hygiene by construction.** Only synthetic data exists here, but
   the code treats identifiers as if they were real: direct identifiers
   are hashed in silver, and gold marts carry no free-text fields.
4. **Reconciliation is a deliverable.** Bronze, silver and gold row counts
   are reconciled per batch; a mismatch fails the run, not just a log line.

## Data flow

```
FHIR R4 API / files ─┐
HL7 v2 ADT feed ─────┼─> bronze (raw) ─> silver (conformed) ─> gold (marts) ─> BI
Claims files ────────┘        │                │
                              └─ quarantine    └─ data-quality checks
```
