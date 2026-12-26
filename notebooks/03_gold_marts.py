# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold marts (silver + bronze facts → patient 360, PMPM, readmissions)
# MAGIC
# MAGIC Builds the three gold marts from `healthcare_de.gold` as Unity Catalog
# MAGIC Delta tables:
# MAGIC
# MAGIC 1. **Patient 360** — one row per current patient from the silver SCD2
# MAGIC    dimension, with encounter volume, recency, condition mix, and claim
# MAGIC    cost rolled up. Facts for patients absent from the dimension do not
# MAGIC    invent a patient row.
# MAGIC 2. **PMPM** — claim cost per member per month. The denominator is
# MAGIC    enrolled members (current patients), not claimants, so utilisation
# MAGIC    changes stay visible. Months with no claims are omitted.
# MAGIC 3. **Readmissions** — an inpatient admission 1–30 days after the most
# MAGIC    recent prior inpatient discharge for the same patient. Same-day
# MAGIC    returns are transfers, not readmissions; ambulatory/emergency
# MAGIC    visits never open or close a window.
# MAGIC
# MAGIC Encounter and Claim facts are conformed here from bronze with the same
# MAGIC contract silver uses for patients: dedupe exact replays first,
# MAGIC quarantine invalid records with a machine-readable reason in
# MAGIC `silver.quarantine_fact`, never silently drop. Money is
# MAGIC `DECIMAL(18,2)` end to end; floats never touch a claim total.
# MAGIC
# MAGIC **Writes.** Each mart is a full rebuild applied with a Delta `MERGE`
# MAGIC on its natural key (patient / service month / readmission encounter),
# MAGIC including delete of rows the rebuild no longer produces, so re-running
# MAGIC the notebook is a no-op. Quarantine is insert-only `MERGE` on the
# MAGIC bronze replay identity.
# MAGIC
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
QUARANTINE_FACT_TABLE = "quarantine_fact"
PATIENT_360_TABLE = "patient_360"
PMPM_TABLE = "pmpm"
READMISSIONS_TABLE = "readmissions"

VALID_ENCOUNTER_CLASSES = ("IMP", "AMB", "EMER")
READMISSION_WINDOW_DAYS = 30

# Validation order matters: the first failing rule is the recorded reason.
# Encounter class failures carry the offending code:
# "invalid_encounter_class:<code|missing>".
ENCOUNTER_QUARANTINE_REASONS = (
    "missing_patient_reference",
    "invalid_encounter_class",
    "invalid_encounter_period",
    "encounter_end_before_start",
)
CLAIM_QUARANTINE_REASONS = (
    "missing_patient_reference",
    "invalid_billable_period",
    "invalid_claim_total",
    "negative_claim_total",
)

PATIENT_360_COLUMNS = [
    "patient_key", "patient_id", "given_name", "family_name", "birth_date",
    "gender", "encounter_count", "inpatient_count", "distinct_conditions",
    "last_encounter_date", "claim_count", "total_claim_cost",
    "avg_claim_cost",
]
PMPM_COLUMNS = [
    "service_month", "claim_count", "total_cost", "member_months", "pmpm",
]
READMISSIONS_COLUMNS = [
    "patient_id", "index_encounter_id", "readmission_encounter_id",
    "index_discharge_date", "readmission_date", "days_since_discharge",
]
QUARANTINE_COLUMNS = [
    "record_type", "natural_key", "payload_hash", "batch_id",
    "source_system", "ingested_at", "reason",
]


def qualified_table(catalog: str, schema: str, table: str) -> str:
    """Return `catalog.schema.table`, rejecting unsafe identifiers."""
    for part in (catalog, schema, table):
        if not _IDENTIFIER.match(part or ""):
            raise ValueError(f"unsafe Unity Catalog identifier: {part!r}")
    return f"{catalog}.{schema}.{table}"


def patient_360_merge_condition() -> str:
    return "target.patient_key = source.patient_key"


def pmpm_merge_condition() -> str:
    return "target.service_month = source.service_month"


def readmissions_merge_condition() -> str:
    return (
        "target.readmission_encounter_id = source.readmission_encounter_id"
    )


def quarantine_merge_condition() -> str:
    """Delta MERGE key: the bronze replay identity of the refused record."""
    return (
        "target.record_type = source.record_type "
        "AND target.natural_key = source.natural_key "
        "AND target.payload_hash = source.payload_hash"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fact conformance: bronze Encounter / Claim → facts + quarantine
# MAGIC
# MAGIC Same rules, same order, as `healthcare_de.gold._encounter_fact` and
# MAGIC `_claim_fact`. A missing/unparseable encounter end defaults to the
# MAGIC start date (same-day visit); only a missing start is invalid.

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


def _reference_id(payload_column: str, json_path: str, resource_type: str):
    """`Patient/pat-abc` -> `pat-abc`; anything else -> ''."""
    from pyspark.sql import functions as F

    reference = F.coalesce(
        F.get_json_object(payload_column, json_path), F.lit("")
    )
    return F.when(
        reference.startswith(f"{resource_type}/"),
        F.substring(reference, len(resource_type) + 2, 1000),
    ).otherwise(F.lit(""))


def parse_encounters(bronze_df):
    """Normalise deduped bronze Encounter rows; tag validation failures."""
    from pyspark.sql import functions as F

    start = F.to_date(
        F.substring(F.get_json_object("payload", "$.period.start"), 1, 10)
    )
    end = F.to_date(
        F.substring(F.get_json_object("payload", "$.period.end"), 1, 10)
    )
    parsed = bronze_df.select(
        "record_type", "natural_key", "payload_hash", "batch_id",
        "source_system", "ingested_at",
        F.coalesce(F.get_json_object("payload", "$.id"), F.lit(""))
        .alias("encounter_id"),
        _reference_id("payload", "$.subject.reference", "Patient")
        .alias("patient_id"),
        F.upper(
            F.trim(F.coalesce(
                F.get_json_object("payload", "$.class.code"), F.lit("")
            ))
        ).alias("encounter_class"),
        start.alias("start_date"),
        F.coalesce(end, start).alias("end_date"),
        F.coalesce(
            F.get_json_object("payload", "$.reasonCode[0].text"), F.lit("")
        ).alias("reason_text"),
    )
    return parsed.withColumn(
        "reason",
        F.when(F.col("patient_id") == "", "missing_patient_reference")
        .when(
            ~F.col("encounter_class").isin(*VALID_ENCOUNTER_CLASSES),
            F.concat(
                F.lit("invalid_encounter_class:"),
                F.when(F.col("encounter_class") == "", "missing")
                .otherwise(F.col("encounter_class")),
            ),
        )
        .when(F.col("start_date").isNull(), "invalid_encounter_period")
        .when(
            F.col("end_date") < F.col("start_date"),
            "encounter_end_before_start",
        ),
    )


def parse_claims(bronze_df):
    """Normalise deduped bronze Claim rows; tag validation failures.

    `try_cast` keeps a non-numeric total a quarantined row instead of a
    failed job under ANSI mode; the amount is DECIMAL(18,2), never float.
    """
    from pyspark.sql import functions as F

    billable_start = F.to_date(
        F.substring(
            F.get_json_object("payload", "$.billablePeriod.start"), 1, 10
        )
    )
    parsed = bronze_df.select(
        "record_type", "natural_key", "payload_hash", "batch_id",
        "source_system", "ingested_at",
        F.coalesce(F.get_json_object("payload", "$.id"), F.lit(""))
        .alias("claim_id"),
        _reference_id("payload", "$.patient.reference", "Patient")
        .alias("patient_id"),
        F.date_format(billable_start, "yyyy-MM").alias("service_month"),
        billable_start.alias("_billable_start"),
        F.expr(
            "try_cast(get_json_object(payload, '$.total.value') "
            "as decimal(18,2))"
        ).alias("total"),
        F.nullif(
            _reference_id(
                "payload", "$.item[0].encounter[0].reference", "Encounter"
            ),
            F.lit(""),
        ).alias("encounter_id"),
    )
    return parsed.withColumn(
        "reason",
        F.when(F.col("patient_id") == "", "missing_patient_reference")
        .when(F.col("_billable_start").isNull(), "invalid_billable_period")
        .when(F.col("total").isNull(), "invalid_claim_total")
        .when(F.col("total") < 0, "negative_claim_total"),
    ).drop("_billable_start")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Marts
# MAGIC
# MAGIC Readmissions self-joins inpatient stays: each admission is measured
# MAGIC against the earlier stay with the latest discharge (the index stay),
# MAGIC matching `healthcare_de.gold.readmissions` even when stays overlap —
# MAGIC a plain `lag()` over admission order would pick the wrong index.

# COMMAND ----------


def build_patient_360(dim_patient_df, encounters_df, claims_df):
    """One row per current patient with utilisation and cost rolled up."""
    from pyspark.sql import functions as F

    encounter_agg = encounters_df.groupBy("patient_id").agg(
        F.count("*").alias("encounter_count"),
        F.sum(
            F.when(F.col("encounter_class") == "IMP", 1).otherwise(0)
        ).alias("inpatient_count"),
        F.countDistinct(
            F.when(F.col("reason_text") != "", F.col("reason_text"))
        ).alias("distinct_conditions"),
        F.max("start_date").alias("last_encounter_date"),
    )
    claim_agg = claims_df.groupBy("patient_id").agg(
        F.count("*").alias("claim_count"),
        F.sum("total").alias("total_claim_cost"),
    )
    current = dim_patient_df.where(F.col("is_current"))
    joined = (
        current.join(encounter_agg, "patient_id", "left")
        .join(claim_agg, "patient_id", "left")
    )
    return joined.select(
        "patient_key", "patient_id", "given_name", "family_name",
        "birth_date", "gender",
        F.coalesce(F.col("encounter_count"), F.lit(0)).alias("encounter_count"),
        F.coalesce(F.col("inpatient_count"), F.lit(0)).alias("inpatient_count"),
        F.coalesce(F.col("distinct_conditions"), F.lit(0))
        .alias("distinct_conditions"),
        "last_encounter_date",
        F.coalesce(F.col("claim_count"), F.lit(0)).alias("claim_count"),
        # sum(decimal(18,2)) widens to decimal(28,2); cast back so the
        # MERGE insert matches the DECIMAL(18,2) DDL in sql/delta.
        F.coalesce(F.col("total_claim_cost"), F.lit(0).cast("decimal(18,2)"))
        .cast("decimal(18,2)")
        .alias("total_claim_cost"),
        F.when(
            F.coalesce(F.col("claim_count"), F.lit(0)) > 0,
            F.round(F.col("total_claim_cost") / F.col("claim_count"), 2),
        )
        .otherwise(F.lit(0).cast("decimal(18,2)"))
        .alias("avg_claim_cost"),
    )


def build_pmpm(claims_df, member_count: int):
    """Claim cost per member per month, by service month."""
    from pyspark.sql import functions as F

    if member_count <= 0:
        raise ValueError("member_count must be positive to compute PMPM")
    return (
        claims_df.groupBy("service_month")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("total").alias("total_cost"),
        )
        .select(
            "service_month",
            "claim_count",
            # Cast aggregates to the sql/delta DDL types (DECIMAL(18,2)
            # money, BIGINT denominator) so MERGE inserts match exactly.
            F.col("total_cost").cast("decimal(18,2)").alias("total_cost"),
            F.lit(member_count).cast("bigint").alias("member_months"),
            F.round(F.col("total_cost") / F.lit(member_count), 2)
            .cast("decimal(18,2)")
            .alias("pmpm"),
        )
    )


def build_readmissions(encounters_df, window_days: int = READMISSION_WINDOW_DAYS):
    """Inpatient admissions 1..window_days after a prior discharge."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    inpatient = encounters_df.where(F.col("encounter_class") == "IMP")
    stay = inpatient.alias("stay")
    prior = inpatient.alias("prior")
    earlier = (
        (F.col("prior.start_date") < F.col("stay.start_date"))
        | (
            (F.col("prior.start_date") == F.col("stay.start_date"))
            & (F.col("prior.encounter_id") < F.col("stay.encounter_id"))
        )
    )
    candidates = stay.join(
        prior,
        (F.col("prior.patient_id") == F.col("stay.patient_id")) & earlier,
        "inner",
    ).withColumn(
        "days_since_discharge",
        F.datediff(F.col("stay.start_date"), F.col("prior.end_date")),
    )
    # Index stay = earlier stay with the latest discharge.
    ranked = candidates.withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("stay.encounter_id").orderBy(
                F.col("prior.end_date").desc(),
                F.col("prior.start_date").asc(),
                F.col("prior.encounter_id").asc(),
            )
        ),
    ).where(F.col("_rn") == 1)
    return ranked.where(
        F.col("days_since_discharge").between(1, window_days)
    ).select(
        F.col("stay.patient_id").alias("patient_id"),
        F.col("prior.encounter_id").alias("index_encounter_id"),
        F.col("stay.encounter_id").alias("readmission_encounter_id"),
        F.col("prior.end_date").alias("index_discharge_date"),
        F.col("stay.start_date").alias("readmission_date"),
        "days_since_discharge",
    )


def merge_mart(spark, mart_df, target_table: str, condition: str) -> None:
    """Apply a full-rebuild mart: insert, update, delete vanished rows."""
    from delta.tables import DeltaTable

    if spark.catalog.tableExists(target_table):
        (
            DeltaTable.forName(spark, target_table)
            .alias("target")
            .merge(mart_df.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .whenNotMatchedBySourceDelete()
            .execute()
        )
    else:
        mart_df.write.format("delta").saveAsTable(target_table)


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
# MAGIC `catalog`, `bronze_schema`, `silver_schema`, `gold_schema`. The run
# MAGIC prints the reconciliation the quality gate checks: fact input =
# MAGIC duplicates removed + quarantined + conformed encounters + claims.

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
    gold_schema = _widget("gold_schema", "gold")

    bronze_table = qualified_table(catalog, bronze_schema, BRONZE_TABLE)
    dim_table = qualified_table(catalog, silver_schema, DIM_PATIENT_TABLE)
    quarantine_table = qualified_table(
        catalog, silver_schema, QUARANTINE_FACT_TABLE
    )
    patient_360_table = qualified_table(catalog, gold_schema, PATIENT_360_TABLE)
    pmpm_table = qualified_table(catalog, gold_schema, PMPM_TABLE)
    readmissions_table = qualified_table(
        catalog, gold_schema, READMISSIONS_TABLE
    )

    bronze_facts = spark.table(bronze_table).where(
        F.col("record_type").isin("Encounter", "Claim")
    )
    input_records = bronze_facts.count()
    deduped = dedupe_bronze(bronze_facts).cache()

    parsed_encounters = parse_encounters(
        deduped.where(F.col("record_type") == "Encounter")
    ).cache()
    parsed_claims = parse_claims(
        deduped.where(F.col("record_type") == "Claim")
    ).cache()
    encounters = parsed_encounters.where(F.col("reason").isNull())
    claims = parsed_claims.where(F.col("reason").isNull())
    quarantined = parsed_encounters.where(
        F.col("reason").isNotNull()
    ).select(*QUARANTINE_COLUMNS).unionByName(
        parsed_claims.where(F.col("reason").isNotNull())
        .select(*QUARANTINE_COLUMNS)
    )
    merge_quarantine(spark, quarantined, quarantine_table)

    dim_patient = spark.table(dim_table)
    member_count = dim_patient.where(F.col("is_current")).count()

    merge_mart(
        spark,
        build_patient_360(dim_patient, encounters, claims),
        patient_360_table,
        patient_360_merge_condition(),
    )
    merge_mart(
        spark,
        build_pmpm(claims, member_count),
        pmpm_table,
        pmpm_merge_condition(),
    )
    merge_mart(
        spark,
        build_readmissions(encounters),
        readmissions_table,
        readmissions_merge_condition(),
    )

    deduped_records = deduped.count()
    print(
        f"input={input_records} "
        f"duplicates_removed={input_records - deduped_records} "
        f"quarantined={quarantined.count()} "
        f"encounters={encounters.count()} claims={claims.count()}"
    )
    for table in (patient_360_table, pmpm_table, readmissions_table):
        print(f"{table}: {spark.table(table).count()} rows")


if __name__ == "__main__":
    main()
