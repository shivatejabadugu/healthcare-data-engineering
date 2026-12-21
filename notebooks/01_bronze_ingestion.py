# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze ingestion (FHIR R4 → Delta)
# MAGIC
# MAGIC Lands raw FHIR resources from a Unity Catalog Volume into the bronze
# MAGIC Delta table, faithful to the source: the original JSON payload is kept
# MAGIC verbatim and wrapped with ingestion metadata (`batch_id`,
# MAGIC `source_system`, `ingested_at`) plus a SHA-256 `payload_hash`.
# MAGIC
# MAGIC **Replay safety.** Writes go through a Delta `MERGE` keyed on
# MAGIC `(record_type, natural_key, payload_hash)`, so re-running a batch (or
# MAGIC re-sending a bundle) inserts nothing twice, while a changed resource
# MAGIC with the same id lands as a new bronze row for silver to reconcile.
# MAGIC No conformance or cleaning happens here — that is the silver layer.
# MAGIC
# MAGIC **Synthetic data only.** Point `source_path` at generated sample data;
# MAGIC no real patient data and no credentials belong in this notebook.
# MAGIC Catalog/schema defaults are placeholders — override via widgets.

# COMMAND ----------

from __future__ import annotations

import re

# Unity Catalog identifiers: letters, digits, underscore. Validating before
# interpolating into a table name keeps widget values from becoming SQL.
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

BRONZE_TABLE = "bronze_fhir_resources"

# Columns every bronze row carries, in table order.
BRONZE_COLUMNS = [
    "batch_id",
    "source_system",
    "ingested_at",
    "ingested_date",
    "record_type",   # FHIR resourceType, e.g. "Patient"
    "natural_key",   # FHIR resource id
    "payload_hash",  # SHA-256 of the raw payload
    "payload",       # raw resource JSON, exactly as received
]


def qualified_table(catalog: str, schema: str, table: str = BRONZE_TABLE) -> str:
    """Return `catalog.schema.table`, rejecting unsafe identifiers."""
    for part in (catalog, schema, table):
        if not _IDENTIFIER.match(part or ""):
            raise ValueError(f"unsafe Unity Catalog identifier: {part!r}")
    return f"{catalog}.{schema}.{table}"


def merge_condition() -> str:
    """Delta MERGE key: same resource with identical content is a replay."""
    return (
        "target.record_type = source.record_type "
        "AND target.natural_key = source.natural_key "
        "AND target.payload_hash = source.payload_hash"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform: raw NDJSON lines → bronze rows
# MAGIC
# MAGIC The landing files are newline-delimited FHIR resources (one resource
# MAGIC per line, as produced by the synthetic generator). Reading them as
# MAGIC text and lifting `resourceType`/`id` with `get_json_object` keeps the
# MAGIC payload byte-faithful instead of round-tripping through a schema.

# COMMAND ----------


def to_bronze_rows(df, *, batch_id: str, source_system: str):
    """Wrap raw NDJSON lines (single `value` column) as bronze rows.

    Raises nothing here; rows whose payload has no resourceType/id are
    kept with NULL keys so the quality gate can count and quarantine them
    rather than bronze silently dropping source records.
    """
    from pyspark.sql import functions as F

    return (
        df.select(
            F.lit(batch_id).alias("batch_id"),
            F.lit(source_system).alias("source_system"),
            F.current_timestamp().alias("ingested_at"),
            F.current_date().alias("ingested_date"),
            F.get_json_object("value", "$.resourceType").alias("record_type"),
            F.get_json_object("value", "$.id").alias("natural_key"),
            F.sha2(F.col("value"), 256).alias("payload_hash"),
            F.col("value").alias("payload"),
        )
        # Exact duplicates inside one batch land once.
        .dropDuplicates(["record_type", "natural_key", "payload_hash"])
    )


def merge_into_bronze(spark, bronze_df, target_table: str) -> None:
    """Insert new bronze rows; skip replays already in the Delta table."""
    from delta.tables import DeltaTable

    if spark.catalog.tableExists(target_table):
        (
            DeltaTable.forName(spark, target_table)
            .alias("target")
            .merge(bronze_df.alias("source"), merge_condition())
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            bronze_df.write.format("delta")
            .partitionBy("ingested_date", "record_type")
            .saveAsTable(target_table)
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run
# MAGIC
# MAGIC Widgets (Databricks) or environment defaults (local `spark-submit`):
# MAGIC `catalog`, `schema`, `source_path`, `batch_id`, `source_system`.
# MAGIC `source_path` is a placeholder Volume path — set it to wherever the
# MAGIC synthetic NDJSON landed, e.g.
# MAGIC `/Volumes/<catalog>/<schema>/landing/fhir/`.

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
    schema = _widget("schema", "bronze")
    source_path = _widget(
        "source_path", "/Volumes/healthcare/bronze/landing/fhir/"
    )
    batch_id = _widget("batch_id", "synthetic-2026-01-15")
    source_system = _widget("source_system", "synthetic-fhir-generator")

    target_table = qualified_table(catalog, schema)
    raw = spark.read.text(source_path).where("trim(value) <> ''")
    bronze = to_bronze_rows(raw, batch_id=batch_id, source_system=source_system)
    merge_into_bronze(spark, bronze, target_table)

    from pyspark.sql import functions as F

    landed = (
        spark.table(target_table).where(F.col("batch_id") == batch_id).count()
    )
    print(f"{target_table}: {landed} bronze rows for batch {batch_id}")


if __name__ == "__main__":
    main()
