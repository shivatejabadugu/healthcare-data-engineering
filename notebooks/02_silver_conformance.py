# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver conformance (bronze → SCD2 patient dimension)
# MAGIC
# MAGIC Turns append-only bronze FHIR `Patient` resources into the conformed
# MAGIC silver patient dimension, mirroring `healthcare_de.silver`:
# MAGIC
# MAGIC 1. **Deduplication** — bronze replays (same `record_type`,
# MAGIC    `natural_key`, `payload_hash`) collapse to the earliest landing.
# MAGIC    A changed resource has a different hash and is a new observation,
# MAGIC    not a duplicate.
# MAGIC 2. **Quarantine** — records that fail validation are not dropped and
# MAGIC    do not fail the batch; they land in `quarantine_patient` with a
# MAGIC    machine-readable reason, so bronze → silver counts reconcile.
# MAGIC 3. **SCD Type 2** — every distinct version of the tracked attributes
# MAGIC    (given/family name, birth date, gender) becomes a dimension row
# MAGIC    with `effective_from` / `effective_to` / `is_current`, so gold can
# MAGIC    join an encounter to the patient as known at encounter time.
# MAGIC
# MAGIC **Writes.** The dimension is rebuilt from bronze each run (bronze is
# MAGIC append-only, so history only grows) and applied with a Delta `MERGE`
# MAGIC on the stable surrogate `patient_key`: new versions insert, and a
# MAGIC version that a newer observation has closed updates its
# MAGIC `effective_to` / `is_current`. Quarantine is insert-only `MERGE` on
# MAGIC the bronze replay identity. Re-running the notebook is a no-op.
# MAGIC
# MAGIC Other resource types in bronze (Encounter, Claim, …) get their own
# MAGIC silver builds; this notebook owns the patient dimension only.
# MAGIC **Synthetic data only**; catalog/schema defaults are placeholders —
# MAGIC override via widgets. No credentials belong in this notebook.

# COMMAND ----------

from __future__ import annotations

import re

# Unity Catalog identifiers: letters, digits, underscore. Validating before
# interpolating into a table name keeps widget values from becoming SQL.
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

BRONZE_TABLE = "bronze_fhir_resources"
DIM_PATIENT_TABLE = "dim_patient"
QUARANTINE_TABLE = "quarantine_patient"

# Attributes whose change opens a new SCD2 version (healthcare_de.silver).
TRACKED_ATTRIBUTES = ("given_name", "family_name", "birth_date", "gender")
VALID_GENDERS = ("female", "male", "other", "unknown")

# Validation order matters: the first failing rule is the recorded reason.
QUARANTINE_REASONS = (
    "missing_patient_id",
    "missing_patient_name",
    "invalid_birth_date",
    "birth_date_after_ingestion",
    "invalid_gender",
)

# Columns of silver.dim_patient, in table order.
DIM_PATIENT_COLUMNS = [
    "patient_key",     # surrogate: patkey-<sha256(patient_id|effective_from)[:16]>
    "patient_id",      # natural key (FHIR Patient id)
    "given_name",
    "family_name",
    "birth_date",
    "gender",
    "effective_from",  # ingested_at of the observation that opened the row
    "effective_to",    # NULL while the row is current
    "is_current",
    "source_system",
]

# Columns of silver.quarantine_patient, in table order.
QUARANTINE_COLUMNS = [
    "record_type",
    "natural_key",
    "payload_hash",
    "batch_id",
    "source_system",
    "ingested_at",
    "reason",
]


def qualified_table(catalog: str, schema: str, table: str) -> str:
    """Return `catalog.schema.table`, rejecting unsafe identifiers."""
    for part in (catalog, schema, table):
        if not _IDENTIFIER.match(part or ""):
            raise ValueError(f"unsafe Unity Catalog identifier: {part!r}")
    return f"{catalog}.{schema}.{table}"


def dim_patient_merge_condition() -> str:
    """Delta MERGE key: one row per (patient, version start), forever."""
    return "target.patient_key = source.patient_key"


def quarantine_merge_condition() -> str:
    """Delta MERGE key: the bronze replay identity of the refused record."""
    return (
        "target.record_type = source.record_type "
        "AND target.natural_key = source.natural_key "
        "AND target.payload_hash = source.payload_hash"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform: bronze patients → observations + quarantine
# MAGIC
# MAGIC Dedupe first, then parse the FHIR payload with `get_json_object` and
# MAGIC apply the same validation rules, in the same order, as
# MAGIC `healthcare_de.silver._patient_observation`. Partial FHIR birth dates
# MAGIC (`YYYY`, `YYYY-MM`) do not parse as dates and quarantine as
# MAGIC `invalid_birth_date`, exactly as in the Python module.

# COMMAND ----------


def dedupe_bronze(bronze_df):
    """Collapse exact replays to the earliest landing of each record."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    replay = Window.partitionBy(
        "record_type", "natural_key", "payload_hash"
    ).orderBy(F.col("ingested_at").asc())
    return (
        bronze_df.withColumn("_rn", F.row_number().over(replay))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )


def parse_patients(bronze_df):
    """Normalise deduped bronze Patient rows; tag validation failures.

    Returns one row per record with the parsed attributes plus a `reason`
    column that is NULL for conformed observations.
    """
    from pyspark.sql import functions as F

    parsed = bronze_df.select(
        "record_type",
        "natural_key",
        "payload_hash",
        "batch_id",
        "source_system",
        "ingested_at",
        F.trim(F.coalesce(F.get_json_object("payload", "$.id"), F.lit("")))
        .alias("patient_id"),
        F.trim(
            F.coalesce(
                F.get_json_object("payload", "$.name[0].given[0]"), F.lit("")
            )
        ).alias("given_name"),
        F.trim(
            F.coalesce(
                F.get_json_object("payload", "$.name[0].family"), F.lit("")
            )
        ).alias("family_name"),
        F.to_date(F.get_json_object("payload", "$.birthDate")).alias(
            "birth_date"
        ),
        F.lower(
            F.trim(
                F.coalesce(F.get_json_object("payload", "$.gender"), F.lit(""))
            )
        ).alias("gender"),
    )
    return parsed.withColumn(
        "reason",
        F.when(F.col("patient_id") == "", "missing_patient_id")
        .when(
            (F.col("family_name") == "") | (F.col("given_name") == ""),
            "missing_patient_name",
        )
        .when(F.col("birth_date").isNull(), "invalid_birth_date")
        .when(
            F.col("birth_date") > F.to_date(F.col("ingested_at")),
            "birth_date_after_ingestion",
        )
        .when(~F.col("gender").isin(*VALID_GENDERS), "invalid_gender"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD2 build
# MAGIC
# MAGIC Order each patient's conformed observations by ingestion time; an
# MAGIC observation opens a new version only when a tracked attribute
# MAGIC differs from the previous observation (a re-registration with
# MAGIC identical attributes is not a change). `effective_to` is the next
# MAGIC version's `effective_from`; the last version stays current.

# COMMAND ----------


def build_patient_dimension(observations_df):
    """SCD2 rows from conformed observations (reason IS NULL)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    history = Window.partitionBy("patient_id").orderBy(
        F.col("ingested_at").asc(), F.col("source_system").asc()
    )
    with_previous = observations_df
    for attribute in TRACKED_ATTRIBUTES:
        with_previous = with_previous.withColumn(
            f"_prev_{attribute}", F.lag(attribute).over(history)
        )
    changed = F.col(f"_prev_{TRACKED_ATTRIBUTES[0]}").isNull()
    for attribute in TRACKED_ATTRIBUTES:
        changed = changed | (
            F.col(attribute) != F.col(f"_prev_{attribute}")
        )
    versions = with_previous.where(changed)

    return (
        versions.withColumn(
            "effective_from", F.col("ingested_at")
        )
        .withColumn(
            "effective_to", F.lead("ingested_at").over(history)
        )
        .select(
            F.concat(
                F.lit("patkey-"),
                F.substring(
                    F.sha2(
                        F.concat_ws(
                            "|",
                            F.col("patient_id"),
                            F.col("effective_from").cast("string"),
                        ),
                        256,
                    ),
                    1,
                    16,
                ),
            ).alias("patient_key"),
            "patient_id",
            "given_name",
            "family_name",
            "birth_date",
            "gender",
            "effective_from",
            "effective_to",
            F.col("effective_to").isNull().alias("is_current"),
            "source_system",
        )
    )


def merge_dim_patient(spark, dim_df, target_table: str) -> None:
    """Insert new versions; update rows a newer observation has closed."""
    from delta.tables import DeltaTable

    if spark.catalog.tableExists(target_table):
        (
            DeltaTable.forName(spark, target_table)
            .alias("target")
            .merge(dim_df.alias("source"), dim_patient_merge_condition())
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        dim_df.write.format("delta").saveAsTable(target_table)


def merge_quarantine(spark, quarantine_df, target_table: str) -> None:
    """Insert refused records once; a replayed refusal is already there."""
    from delta.tables import DeltaTable

    if spark.catalog.tableExists(target_table):
        (
            DeltaTable.forName(spark, target_table)
            .alias("target")
            .merge(quarantine_df.alias("source"), quarantine_merge_condition())
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        quarantine_df.write.format("delta").saveAsTable(target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run
# MAGIC
# MAGIC Widgets (Databricks) or environment defaults (local `spark-submit`):
# MAGIC `catalog`, `bronze_schema`, `silver_schema`. The run prints the
# MAGIC reconciliation the quality gate checks: input = duplicates removed
# MAGIC + quarantined + conformed observations.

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
    from pyspark.sql import functions as F

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

    catalog = _widget("catalog", "healthcare")
    bronze_schema = _widget("bronze_schema", "bronze")
    silver_schema = _widget("silver_schema", "silver")

    bronze_table = qualified_table(catalog, bronze_schema, BRONZE_TABLE)
    dim_table = qualified_table(catalog, silver_schema, DIM_PATIENT_TABLE)
    quarantine_table = qualified_table(catalog, silver_schema, QUARANTINE_TABLE)

    bronze_patients = spark.table(bronze_table).where(
        F.col("record_type") == "Patient"
    )
    input_records = bronze_patients.count()

    deduped = dedupe_bronze(bronze_patients)
    parsed = parse_patients(deduped).cache()
    quarantined = parsed.where(F.col("reason").isNotNull())
    observations = parsed.where(F.col("reason").isNull())

    merge_quarantine(
        spark, quarantined.select(*QUARANTINE_COLUMNS), quarantine_table
    )
    dim = build_patient_dimension(observations)
    merge_dim_patient(spark, dim, dim_table)

    deduped_records = parsed.count()
    print(
        f"input={input_records} "
        f"duplicates_removed={input_records - deduped_records} "
        f"quarantined={quarantined.count()} "
        f"conformed_observations={observations.count()}"
    )
    current = spark.table(dim_table).where(F.col("is_current")).count()
    print(f"{dim_table}: {spark.table(dim_table).count()} rows, "
          f"{current} current patients")


if __name__ == "__main__":
    main()
