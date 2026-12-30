# Performance tuning: partitioning and clustering choices

Why each Delta table is laid out the way it is, what query pattern
that layout serves, and the signal that would justify changing it.
This is the assessment `sql/delta/README.md` pointed at; the layout
itself lives in `sql/delta/` (DDL) and
`notebooks/04_delta_maintenance.py` (weekly OPTIMIZE/ZORDER/VACUUM),
and tests pin this doc to both so the reasoning cannot drift from
the statements.

Synthetic data only. Volumes below are the seeded demo run in the
README Results section (200 patients, ~1.3k bronze records); the
choices are made for the production shape of the same feeds, and
each one names the threshold at which it should be revisited
rather than pretending the demo volume proves anything.

## Principles

1. **Partition only for date/type scans, never for lookups.**
   Partitioning prunes whole directories; it pays when a read
   filters on the partition columns and the surviving partitions
   are still large. On a keyed lookup table it only multiplies
   small files and slows every MERGE.
2. **Cluster (ZORDER) on the MERGE/lookup key.** Every silver/gold
   write is a Delta `MERGE` on a natural key, and every read is a
   key lookup or a full-mart scan for BI. Co-locating rows by that
   key makes MERGE file-pruning and point lookups cheap via
   min/max statistics — provided statistics are fresh (`ANALYZE`
   in the maintenance job).
3. **One layout mechanism per table.** A table gets partitioning
   *or* ZORDER as its primary layout, not both stacked: combined
   layouts fragment files and make OPTIMIZE rewrite more than it
   saves. Bronze is the one table that carries both, for the
   reason given below.
4. **File size before exotic tuning.** Write-time
   `optimizeWrite`/`autoCompact` (DDL `TBLPROPERTIES` on every
   table) plus weekly OPTIMIZE keep files in a sane range between
   runs. Most "slow table" reports at this scale are small-file
   problems, not layout problems.
5. **No layout change without a measured signal.** Each table
   below names its revisit trigger (partition count, file count,
   MERGE duration, scan bytes). Changing layout on a hunch costs a
   full rewrite and invalidates the maintenance plan.

## Per-table choices

| Table | Layout | Serves | Revisit when |
| --- | --- | --- | --- |
| `bronze.bronze_fhir_resources` | `PARTITIONED BY (ingested_date, record_type)` + ZORDER `(natural_key, payload_hash)` | Silver reads "one resource type landed on/after a date"; bronze MERGE replay check on `(record_type, natural_key, payload_hash)` | A single day's partition stays small (< ~1 GB/day landed) for weeks — drop to `ingested_date` only; or `record_type` cardinality explodes |
| `silver.dim_patient` | No partition; ZORDER `(patient_id, is_current)` | SCD2 MERGE on `patient_key`, current-version lookups by `patient_id`, row filter on `is_current` | History depth makes current-row scans read mostly closed versions despite ZORDER |
| `silver.quarantine_patient` | No partition; ZORDER `(record_type, natural_key)` | Replay-identity MERGE; operator lookup of one refused record | Quarantine volume rivals conformed volume (a data-quality incident, not a tuning problem) |
| `silver.quarantine_fact` | No partition; ZORDER `(record_type, natural_key)` | Same as `quarantine_patient`, for Encounter/Claim refusals | Same as above |
| `gold.patient_360` | No partition; ZORDER `(patient_id)` | Full-rebuild MERGE on `patient_key`; BI drill-through by patient | Mart outgrows single-file-per-OPTIMIZE comfort (multi-GB) |
| `gold.pmpm` | No partition; plain OPTIMIZE, no ZORDER | One row per `service_month`; read whole by BI | Never at this grain — 12 rows/year cannot benefit from clustering |
| `gold.readmissions` | No partition; ZORDER `(patient_id, readmission_date)` | Full-rebuild MERGE; per-patient readmission history, date-ordered | Row count reaches millions and date-range scans dominate |

Notes on the non-obvious ones:

- **Bronze carries both mechanisms deliberately.** Partitioning
  `(ingested_date, record_type)` matches the silver read pattern
  exactly (and the bronze notebook's `partitionBy`), while the
  replay-protection MERGE probes by `(natural_key, payload_hash)`
  *within* the partitions a replay touches. ZORDER inside each
  partition is what keeps that probe from scanning a whole day of
  payloads. This is the exception to principle 3 because the two
  mechanisms serve two different, both-hot access paths.
- **`dim_patient` is not partitioned by `is_current` or gender.**
  Both are low-cardinality; partitioning would create a handful of
  ever-growing partitions, force every SCD2 close/open pair to
  touch two of them, and buy nothing ZORDER + statistics don't
  already give. The PHI row filter (`is_current` for
  non-privileged readers, `sql/governance/`) is a security
  boundary, not a layout hint.
- **`pmpm` gets plain OPTIMIZE.** ZORDER on a 12-row table is
  ceremony. The maintenance notebook encodes this as an empty
  ZORDER list, and the test suite pins it.
- **Gold marts are unpartitioned because they are rebuilt whole.**
  Partitioning a full-rebuild MERGE target makes every rebuild
  rewrite every partition anyway, while adding small-file overhead
  to BI scans that read the mart entire.

## Liquid clustering assessment

Databricks liquid clustering (`CLUSTER BY`) is the modern
replacement for both partitioning and ZORDER: it clusters
incrementally on write/OPTIMIZE, allows changing clustering keys
without a full rewrite, and avoids partition-directory explosion.

Assessment for this platform: **adopt liquid clustering for new
tables; migrate existing tables only on a trigger, not on
principle.**

- The silver/gold keyed tables are the natural fit — `CLUSTER BY
  (patient_id)` etc. replaces the weekly ZORDER rewrite with
  incremental clustering, and key changes (e.g. adding
  `service_month` if PMPM-style date scans ever dominate a fact
  table) stop being a migration project.
- Bronze is the weakest fit today: the `(ingested_date,
  record_type)` partition pruning maps to `CLUSTER BY
  (ingested_date, record_type, natural_key)`, but partition
  directories also give cheap whole-day expiry/replay boundaries
  that clustering does not. Keep bronze partitioned until landed
  volume per day is large enough that partition count, not file
  size, is the pain.
- Migration triggers, any one of which is sufficient: weekly
  OPTIMIZE duration grows faster than table size (ZORDER rewrites
  too much), MERGE file-pruning stops helping because writes
  scatter keys faster than weekly OPTIMIZE re-clusters them, or a
  table needs a second clustering dimension that ZORDER handles
  poorly.
- Migration is per-table and reversible in planning terms only —
  it is a table rewrite, so it goes through the same review as a
  DDL change: update `sql/delta/`, the maintenance notebook spec,
  and this doc in one commit, with tests pinning all three.

No table is migrated in this commit: at demo volume there is no
measured signal, and principle 5 applies to this doc's own
recommendation.

## Write-path tuning

- **MERGE keys are declared once** (`healthcare_de.cdc`
  `MERGE_KEYS`, notebook MERGE conditions) and layout follows
  them — never the reverse. If a merge key changes, the ZORDER /
  clustering key is reviewed in the same change.
- **Idempotent replays must stay cheap.** Bronze and quarantine
  MERGEs probe by replay identity `(record_type, natural_key,
  payload_hash)`; that probe is why those tables cluster on
  `natural_key` first. A replay that scans is a replay nobody
  dares run.
- **Backfill/replay ranges** (`healthcare_de.backfill`) rewrite
  whole logical dates; bronze partitioning by `ingested_date` is
  what bounds that rewrite to the affected days instead of the
  table. This is the second job partitioning does here, after
  read pruning.
- **Small files:** auto-compaction at write time, weekly OPTIMIZE
  as the backstop, VACUUM `RETAIN 720 HOURS` matching the 30-day
  retention in DDL. Never vacuum inside retention to "save
  storage" — it destroys the replay/audit window the retention
  exists for.

## What to measure before tuning further

In order, when a stage or query feels slow:

1. File count and average file size per table (small files first).
2. Bytes scanned vs bytes returned for the slow query — poor
   pruning shows up here before anywhere else.
3. MERGE duration trend per table against rows merged — layout
   decay shows as duration growing faster than volume.
4. Partition count and per-partition size for bronze — the
   signal to simplify or (rarely) extend its partitioning.
5. Statistics freshness — `ANALYZE` runs in weekly maintenance;
   a table written heavily between runs may need it more often,
   which is cheaper than any relayout.

Only after those five point at layout does a partitioning or
clustering change get proposed, with the measurement attached.
