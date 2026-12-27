# Monitoring: pipeline SLA checks

The quality gate (`healthcare_de.quality`) proves the data is right.
This layer proves the pipeline itself behaved: every stage ran, in
order, inside its runtime budget, and the quality gate published by
the deadline downstream consumers plan around.
`healthcare_de.monitoring` evaluates stage-run metadata for one
logical date and renders the same pass/warn/fail report shape as the
reconciliation report (JSON + Markdown).

## The SLA table

Deadlines are hours after midnight UTC on the logical date — the
same clock the pipeline itself uses (bronze `ingested_at` is
logical-date midnight; quality freshness is judged as of midday).
Budgets cap a single attempt and leave room for the DAG's two
retries inside each deadline window.

| Stage | Airflow task | Deadline | Duration budget |
|---|---|---|---|
| bronze | `bronze_ingest` | 6 h | 60 min |
| silver | `silver_conform` | 8 h | 60 min |
| gold | `gold_marts` | 10 h | 60 min |
| quality | `quality_gate` | 12 h | 30 min |

Tests pin this table to `DEFAULT_STAGE_SLAS` in
`healthcare_de.monitoring` and the task ids / retry count to
`dags/healthcare_medallion_dag.py`, so the doc, the code, and the
DAG cannot drift apart silently.

## What is checked

- **Completeness** — a stage with no run record warns while its
  deadline is still ahead and fails once the deadline passes.
- **Status** — the latest attempt of each stage succeeded; failed
  or skipped fails, still-running warns.
- **Stage deadlines** — finishing late fails; finishing inside the
  last 20% of the window warns, because the SLA was met with no
  headroom left for a retry.
- **Stage durations** — over budget fails, over 80% of budget
  warns; a running stage is judged on elapsed time so far.
- **Order** — the DAG is a strict chain, so a stage starting before
  its predecessor finished fails.
- **Attempts** — any retry warns; more attempts than the DAG
  allows (initial try + 2 retries = 3) fails. Earlier attempts are
  counted, the latest attempt is judged.
- **Pipeline deadline** — the quality gate succeeded by 12 h. This
  is the consumer-facing contract; the per-stage deadlines exist so
  a breach is attributable to the stage that caused it.

Run records for a different logical date, or for an unknown stage,
fail the `run_records` check instead of being ignored — silently
dropping them is how a typo'd stage name hides a missing stage.
The evaluation clock (`as_of`) is always explicit, never `now()`,
so a report is reproducible for a given input and a backfill is
judged against its own day.

## Input and usage

Input is JSON: a list of stage runs, or an object with a `runs`
list. Each run carries `stage`, `logical_date`, `started_at`,
`finished_at` (omitted while running), `status`
(`success` / `failed` / `running` / `skipped`), and `attempt`.
Timestamps are ISO-8601 with a timezone offset. Run metadata holds
no patient data — stage names, timestamps, statuses, and attempt
numbers only — so reports are safe to attach to an incident ticket.

```bash
python -m healthcare_de.monitoring \
  --input runs.json \
  --logical-date 2026-01-15 \
  --as-of 2026-01-15T13:00:00+00:00 \
  --output-dir data/pipeline/monitoring/logical_date=2026-01-15
```

Exit code is 0 when nothing failed (warnings included) and 1 on
any failure, so the check can gate a scheduler task or a CI step.
In Airflow, the same evaluation runs over the four tasks' try
records for the run's logical date; locally and in tests it runs
over plain JSON with no Airflow installed.

## Not built yet

Freshness and volume anomaly checks over the landed data, and the
alert payloads that would page on a breach, are the next roadmap
item. This module deliberately stops at the SLA verdict those
alerts will fire on: check names (`bronze_deadline`,
`pipeline_deadline`, …) are stable identifiers an alert rule can
key on without parsing report prose.
