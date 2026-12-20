"""Airflow DAG: daily healthcare medallion pipeline.

    bronze_ingest >> silver_conform >> gold_marts >> quality_gate

The DAG is deliberately thin: every task calls one function from
``healthcare_de.pipeline``, which is unit-tested without Airflow and run
end-to-end in CI. Airflow owns scheduling, retries and backfills; the
pipeline functions own the data logic and are idempotent by logical
date, so a retry or a backfill of a past date replaces that date's
partitions instead of duplicating rows.

The quality gate is a real gate: ``run_quality`` raises when any
reconciliation check fails, which fails the task (and the DAG run)
instead of publishing marts built on unreconciled data.

Configuration: set ``HEALTHCARE_DE_BASE_DIR`` in the Airflow environment
to choose where bronze/silver/gold/quality partitions land
(default ``data/pipeline`` relative to the worker's working directory).
The ``healthcare_de`` package must be importable by the worker
(``pip install .`` from this repo). Synthetic data only.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task

from healthcare_de.pipeline import run_bronze, run_gold, run_quality, run_silver

BASE_DIR = os.environ.get("HEALTHCARE_DE_BASE_DIR", "data/pipeline")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    # A stage that cannot reconcile its own row counts will not fix
    # itself on retry, but transient storage errors will; two retries
    # cover the second without masking the first for long.
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="healthcare_medallion_daily",
    description="FHIR bronze -> silver SCD2 -> gold marts -> quality gate",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["healthcare", "medallion", "fhir"],
    doc_md=__doc__,
)
def healthcare_medallion_daily():
    @task(task_id="bronze_ingest")
    def bronze_ingest(**context) -> dict:
        return run_bronze(context["ds"], BASE_DIR)

    @task(task_id="silver_conform")
    def silver_conform(bronze_summary: dict) -> dict:
        return run_silver(bronze_summary["logical_date"], BASE_DIR)

    @task(task_id="gold_marts")
    def gold_marts(silver_summary: dict) -> dict:
        return run_gold(silver_summary["logical_date"], BASE_DIR)

    @task(task_id="quality_gate")
    def quality_gate(gold_summary: dict) -> dict:
        return run_quality(gold_summary["logical_date"], BASE_DIR)

    # Summary dicts flow through XCom; each hand-off is also the
    # dependency edge, so the chain cannot run out of order.
    quality_gate(gold_marts(silver_conform(bronze_ingest())))


healthcare_medallion_daily()
