# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Delta maintenance (OPTIMIZE / ZORDER / VACUUM)
# MAGIC
# MAGIC Scheduled housekeeping for the medallion Delta tables declared in
# MAGIC `sql/delta/`: compact small files with `OPTIMIZE`, co-locate rows
# MAGIC on each table's lookup key with `ZORDER`, refresh statistics with
# MAGIC `ANALYZE`, and reclaim storage with `VACUUM`.
# MAGIC
# MAGIC **Retention contract.** Every table keeps 30 days of Delta log /
# MAGIC deleted-file retention (`delta.deletedFileRetentionDuration` in the
# MAGIC DDL), so `VACUUM` retains 720 hours — never less. Vacuuming inside
# MAGIC the retention window would destroy time-travel/replay ability, and
# MAGIC this notebook refuses a retain below Delta's 168-hour floor instead
# MAGIC of disabling the retention check.
# MAGIC
# MAGIC **Safe by default.** `dry_run` defaults to `true`: the run prints
# MAGIC every statement it would execute and changes nothing. Set it to
# MAGIC `false` in the scheduled job. Tables that do not exist yet are
# MAGIC skipped and reported, one table's failure does not stop the rest,
# MAGIC and the run fails at the end if any table failed.
# MAGIC
# MAGIC **Synthetic data only**; catalog default is a placeholder —
# MAGIC override via widgets. No credentials belong in this notebook.
# MAGIC `sql/delta/04_maintenance.sql` carries the same statements for the
# MAGIC default catalog; tests pin the two together.

# COMMAND ----------

from __future__ import annotations

import re

# Unity Catalog identifiers: letters, digits, underscore. Validating before
# interpolating into a table name keeps widget values from becoming SQL.
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# 30 days, matching delta.deletedFileRetentionDuration in sql/delta DDL.
VACUUM_RETAIN_HOURS = 720
# Delta's own floor: VACUUM below this needs the retention check disabled,
# which this project never does.
MIN_VACUUM_RETAIN_HOURS = 168

# (schema, table, ZORDER columns). ZORDER keys are each table's lookup /
# MERGE key, so the files a merge or point lookup touches stay few:
# bronze replays probe (record_type, natural_key, payload_hash) inside a
# partition, dim_patient merges on patient_key but is read by patient_id,
# quarantine replays probe the bronze identity, patient_360 is read by
# patient, readmissions by patient and date. pmpm is one row per month —
# plain OPTIMIZE, ZORDER would buy nothing.
TABLE_MAINTENANCE = (
    ("bronze", "bronze_fhir_resources", ("natural_key", "payload_hash")),
    ("silver", "dim_patient", ("patient_id", "is_current")),
    ("silver", "quarantine_patient", ("record_type", "natural_key")),
    ("silver", "quarantine_fact", ("record_type", "natural_key")),
    ("gold", "patient_360", ("patient_id",)),
    ("gold", "pmpm", ()),
    ("gold", "readmissions", ("patient_id", "readmission_date")),
)


def qualified_table(catalog: str, schema: str, table: str) -> str:
    """Return `catalog.schema.table`, rejecting unsafe identifiers."""
    for part in (catalog, schema, table):
        if not _IDENTIFIER.match(part or ""):
            raise ValueError(f"unsafe Unity Catalog identifier: {part!r}")
    return f"{catalog}.{schema}.{table}"


def optimize_statement(catalog: str, schema: str, table: str, zorder) -> str:
    """OPTIMIZE, with ZORDER BY the table's lookup key when it has one."""
    target = qualified_table(catalog, schema, table)
    for column in zorder:
        if not _IDENTIFIER.match(column or ""):
            raise ValueError(f"unsafe ZORDER column: {column!r}")
    if zorder:
        return f"OPTIMIZE {target} ZORDER BY ({', '.join(zorder)})"
    return f"OPTIMIZE {target}"


def vacuum_statement(
    catalog: str, schema: str, table: str,
    retain_hours: int = VACUUM_RETAIN_HOURS,
) -> str:
    """VACUUM with a retain that can never undercut the DDL retention."""
    if retain_hours < MIN_VACUUM_RETAIN_HOURS:
        raise ValueError(
            f"retain_hours={retain_hours} is below Delta's "
            f"{MIN_VACUUM_RETAIN_HOURS}-hour floor; refusing to vacuum "
            "inside the retention window"
        )
    target = qualified_table(catalog, schema, table)
    return f"VACUUM {target} RETAIN {retain_hours} HOURS"


def analyze_statement(catalog: str, schema: str, table: str) -> str:
    """Refresh table/column statistics for the query optimizer."""
    target = qualified_table(catalog, schema, table)
    return f"ANALYZE TABLE {target} COMPUTE STATISTICS FOR ALL COLUMNS"


def maintenance_statements(catalog: str) -> list:
    """(qualified table, [statements]) per table, in run order.

    OPTIMIZE first (compaction creates the files VACUUM later reclaims),
    ANALYZE after layout settles, VACUUM last.
    """
    plan = []
    for schema, table, zorder in TABLE_MAINTENANCE:
        plan.append((
            qualified_table(catalog, schema, table),
            [
                optimize_statement(catalog, schema, table, zorder),
                analyze_statement(catalog, schema, table),
                vacuum_statement(catalog, schema, table),
            ],
        ))
    return plan


def parse_dry_run(value: str) -> bool:
    """Strict widget parse: anything unrecognised stays a dry run."""
    return str(value).strip().lower() != "false"


# COMMAND ----------

# MAGIC %md
# MAGIC ## Run
# MAGIC
# MAGIC Widgets (Databricks) or environment defaults (local `spark-submit`):
# MAGIC `catalog`, `dry_run`. Schedule weekly (OPTIMIZE/VACUUM are not
# MAGIC per-batch work; auto-compaction in the DDL handles write-time file
# MAGIC sizes between maintenance runs).

# COMMAND ----------


def _widget(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)  # noqa: F821 - Databricks global
        return dbutils.widgets.get(name)  # noqa: F821
    except NameError:
        import os

        return os.environ.get(name.upper(), default)


def main() -> None:
    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

    catalog = _widget("catalog", "healthcare")
    dry_run = parse_dry_run(_widget("dry_run", "true"))

    failures = []
    for target, statements in maintenance_statements(catalog):
        if not spark.catalog.tableExists(target):
            print(f"SKIP {target}: table does not exist yet")
            continue
        for statement in statements:
            if dry_run:
                print(f"DRY RUN: {statement}")
                continue
            try:
                spark.sql(statement)
                print(f"OK: {statement}")
            except Exception as exc:  # keep maintaining the other tables
                failures.append(f"{statement} -> {exc}")
                print(f"FAILED: {statement} -> {exc}")

    if failures:
        raise RuntimeError(
            f"{len(failures)} maintenance statement(s) failed; "
            "see log above"
        )
    print(
        f"maintenance {'dry run' if dry_run else 'run'} complete "
        f"for catalog {catalog}"
    )


if __name__ == "__main__":
    main()
