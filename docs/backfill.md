# Backfill and replay

`healthcare_de.backfill` reprocesses a range of logical dates. It
exists because the two repair operations are different and picking
the wrong one destroys evidence:

| Operation | Stages per date | When |
|---|---|---|
| **Backfill** (`--mode backfill`, default) | bronze → silver → gold → quality | A day never ran, or its bronze partition is missing or wrong. Regenerates bronze from the source. |
| **Replay** (`--mode replay`) | silver → gold → quality (or `--from-stage gold` / `quality`) | A transform, conformance rule, or quality check was fixed. Rebuilds downstream from the bronze already landed. |

Replay never rewrites bronze: bronze is the immutable record of what
the source sent (payload hash, ingestion metadata), so a replay
proves the fix against the original input and never needs the source
system. If a replay fails because bronze is missing, that date needs
a backfill, not a replay.

## Usage

Always dry-run first — it prints the plan (dates, stages) and writes
nothing:

```bash
python -m healthcare_de.backfill \
  --start 2026-01-13 --end 2026-01-15 --dry-run

# Backfill three days (full pipeline per date)
python -m healthcare_de.backfill \
  --start 2026-01-13 --end 2026-01-15 --patients 200

# Replay downstream only, after a silver/gold fix
python -m healthcare_de.backfill \
  --start 2026-01-13 --end 2026-01-15 --mode replay

# Resume an interrupted run; skip dates already succeeded
python -m healthcare_de.backfill \
  --start 2026-01-13 --end 2026-01-15 --resume
```

Exit codes: `0` every date succeeded (or dry run), `1` at least one
date failed, `2` invalid request (reversed range, over the cap, bad
stage combination). The JSON report prints either way.

## Safety rules

- **Inclusive range, oldest first, sequential.** Dates run in logical
  order so SCD2 and readmission logic see history as it happened.
  There is no parallelism knob; the daily DAG caps itself at one
  active run for the same reason.
- **Range cap.** Ranges over 366 days are refused unless `--max-days`
  is raised explicitly, so a typo'd year cannot quietly reprocess a
  decade. Split long repairs into chunks.
- **Idempotent per date.** Every stage replaces its logical-date
  partition (Delta `MERGE` keys on Databricks), so re-running a date
  converges to the clean-run state instead of duplicating rows.
  Running the same backfill twice produces identical partitions.
- **Manifest after every date.** Each run writes
  `<base-dir>/backfill/<mode>-<start>_<end>.json` as dates complete:
  plan, parameters, per-date status, completed stages, stage
  summaries (counts and paths only, never patient records), and the
  error for a failed date.
- **Resume verifies, not trusts.** `--resume` skips a date only if
  the manifest says it succeeded *and* its output partitions still
  exist. A manifest written for different parameters (seed, patient
  count, stages) is refused rather than silently applied.
- **Fail loud, stop by default.** The first failed date stops the run
  and remaining dates are reported `not_run`. `--continue-on-error`
  is opt-in for repairs where dates are independent; `passed` stays
  false if any date failed.

## On Databricks

The same distinction applies to the notebooks: a backfill re-runs
`01_bronze_ingestion.py` for the affected `ingested_date` partitions
(the bronze `MERGE` on `(record_type, natural_key, payload_hash)`
makes re-landing safe), while a replay starts at
`02_silver_conformance.py` / `03_gold_marts.py` against the bronze
Delta table as landed. Unity Catalog grants already encode this:
only the pipeline service principal can write bronze, so an analyst
replay cannot rewrite raw history even by accident.
