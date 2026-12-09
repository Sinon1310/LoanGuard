# Databricks notebook source
# DBTITLE 1,Shared lifecycle functions — overview
# MAGIC %md
# MAGIC # LoanGuard — Pipeline Lifecycle Functions
# MAGIC
# MAGIC Verbatim implementations of the four pipeline lifecycle audit functions, extracted from `01_Production_Run_Configuration` (run-level: Cell 5, step-level: Cell 8). Test cells, ad-hoc SQL and notebook-specific configuration are excluded. This notebook is shared via `%run` and defines functions only.
# MAGIC
# MAGIC ## Requirements
# MAGIC
# MAGIC * The calling notebook should define `CATALOG` and `AUDIT_SCHEMA` **before** `%run`-ing this notebook. When they are not already defined (standalone execution), documented defaults `workspace` / `audit` are used (same contract as the Shared DQ Framework).
# MAGIC * `pipeline_run_audit` and `pipeline_step_audit` must already exist in `{CATALOG}.{AUDIT_SCHEMA}` (created by `01_Production_Run_Configuration`, Cell 3).
# MAGIC * This notebook does **not** generate run identifiers, does not start or finish any pipeline run, and does not write any audit records by itself. The calling notebook owns the run identifier and lifecycle.
# MAGIC
# MAGIC ## Functions
# MAGIC
# MAGIC * `start_pipeline_run(run_id, batch_id, as_of_date, run_mode)` — appends a `STARTED` run record; raises on a duplicate run ID; returns `started_at`.
# MAGIC * `finish_pipeline_run(run_id, started_at, status, error=None)` — MERGE-updates the run record to `SUCCESS`/`FAILED` with duration and optional error; returns the duration in seconds.
# MAGIC * `start_pipeline_step(run_id, batch_id, layer, step_name, source_table=None, target_table=None)` — appends a `STARTED` step record; raises on a duplicate (run, step); returns `started_at`.
# MAGIC * `finish_pipeline_step(run_id, step_name, started_at, status, input_rows=None, output_rows=None, rejected_rows=None, error=None)` — MERGE-updates the step record to `SUCCESS`/`FAILED` with metrics and error details; returns the duration in seconds.

# COMMAND ----------

# DBTITLE 1,Run-level lifecycle functions (verbatim)
# ============================================================
# LOANGUARD | PIPELINE RUN LIFECYCLE FUNCTIONS
# Verbatim from 01_Production_Run_Configuration (Cell 5).
# ============================================================

from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F

# ------------------------------------------------------------
# 0. CONFIGURATION CONTRACT
# ------------------------------------------------------------
# Reuse the calling notebook's catalog and audit schema when
# already defined, otherwise fall back to the documented
# defaults below (same pattern as the Shared DQ Framework).

CATALOG = globals().get("CATALOG", "workspace")
AUDIT_SCHEMA = globals().get("AUDIT_SCHEMA", "audit")

RUN_AUDIT_TABLE = f"{CATALOG}.{AUDIT_SCHEMA}.pipeline_run_audit"

# ------------------------------------------------------------
# 1. START PIPELINE RUN
# ------------------------------------------------------------

def start_pipeline_run(run_id, batch_id, as_of_date, run_mode):
    started_at = datetime.now(timezone.utc).replace(tzinfo=None)

    record = {
        "pipeline_run_id": run_id,
        "batch_id": batch_id,
        "as_of_date": datetime.strptime(as_of_date, "%Y-%m-%d").date(),
        "run_mode": run_mode,
        "pipeline_name": "LoanGuard",
        "overall_status": "STARTED",
        "started_at": started_at,
        "completed_at": None,
        "duration_seconds": None,
        "triggered_by": "MANUAL",
        "error_message": None,
        "created_at": started_at
    }

    # Prevent accidental duplicate start for the same run ID.
    existing = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == run_id)
        .limit(1)
        .count()
    )

    if existing:
        raise ValueError(f"Run ID already exists: {run_id}")

    schema = spark.table(RUN_AUDIT_TABLE).schema

    spark.createDataFrame(
        [record], schema=schema
    ).write.mode("append").saveAsTable(RUN_AUDIT_TABLE)

    return started_at


# ------------------------------------------------------------
# 2. COMPLETE PIPELINE RUN
# ------------------------------------------------------------

def finish_pipeline_run(run_id, started_at, status, error=None):

    if status not in ["SUCCESS", "FAILED"]:
        raise ValueError("Status must be SUCCESS or FAILED")

    completed_at = datetime.now(timezone.utc).replace(tzinfo=None)

    duration = (
        completed_at - started_at
    ).total_seconds()

    update_record = {
        "pipeline_run_id": run_id,
        "overall_status": status,
        "completed_at": completed_at,
        "duration_seconds": duration,
        "error_message": str(error)[:4000] if error else None
    }

    update_df = spark.createDataFrame(
        [update_record],
        schema="""
            pipeline_run_id STRING,
            overall_status STRING,
            completed_at TIMESTAMP,
            duration_seconds DOUBLE,
            error_message STRING
        """
    )

    delta_table = DeltaTable.forName(spark, RUN_AUDIT_TABLE)

    (
        delta_table.alias("target")
        .merge(
            update_df.alias("source"),
            "target.pipeline_run_id = source.pipeline_run_id"
        )
        .whenMatchedUpdate(set={
            "overall_status": "source.overall_status",
            "completed_at": "source.completed_at",
            "duration_seconds": "source.duration_seconds",
            "error_message": "source.error_message"
        })
        .execute()
    )

    return duration

# COMMAND ----------

# DBTITLE 1,Step-level lifecycle functions (verbatim)
# ============================================================
# LOANGUARD | STEP-LEVEL AUDIT LIFECYCLE FUNCTIONS
# Verbatim from 01_Production_Run_Configuration (Cell 8).
# ============================================================

from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F

STEP_AUDIT_TABLE = f"{CATALOG}.{AUDIT_SCHEMA}.pipeline_step_audit"


# ------------------------------------------------------------
# 1. START A PIPELINE STEP
# ------------------------------------------------------------

def start_pipeline_step(
    run_id,
    batch_id,
    layer,
    step_name,
    source_table=None,
    target_table=None
):
    started_at = datetime.now(timezone.utc).replace(tzinfo=None)

    record = {
        "pipeline_run_id": run_id,
        "batch_id": batch_id,
        "layer": layer,
        "step_name": step_name,
        "source_table": source_table,
        "target_table": target_table,
        "status": "STARTED",
        "input_rows": None,
        "output_rows": None,
        "rejected_rows": None,
        "started_at": started_at,
        "completed_at": None,
        "duration_seconds": None,
        "error_class": None,
        "error_message": None,
        "created_at": started_at
    }

    existing = (
        spark.table(STEP_AUDIT_TABLE)
        .filter(
            (F.col("pipeline_run_id") == run_id) &
            (F.col("step_name") == step_name)
        )
        .limit(1)
        .count()
    )

    if existing:
        raise ValueError(
            f"Step already exists for this run: {step_name}"
        )

    schema = spark.table(STEP_AUDIT_TABLE).schema

    spark.createDataFrame(
        [record], schema=schema
    ).write.mode("append").saveAsTable(STEP_AUDIT_TABLE)

    return started_at


# ------------------------------------------------------------
# 2. COMPLETE A PIPELINE STEP
# ------------------------------------------------------------

def finish_pipeline_step(
    run_id,
    step_name,
    started_at,
    status,
    input_rows=None,
    output_rows=None,
    rejected_rows=None,
    error=None
):
    if status not in ["SUCCESS", "FAILED"]:
        raise ValueError("Status must be SUCCESS or FAILED")

    completed_at = datetime.now(timezone.utc).replace(tzinfo=None)

    duration = (
        completed_at - started_at
    ).total_seconds()

    error_class = type(error).__name__ if error else None
    error_message = str(error)[:4000] if error else None

    update_record = {
        "pipeline_run_id": run_id,
        "step_name": step_name,
        "status": status,
        "input_rows": input_rows,
        "output_rows": output_rows,
        "rejected_rows": rejected_rows,
        "completed_at": completed_at,
        "duration_seconds": duration,
        "error_class": error_class,
        "error_message": error_message
    }

    update_df = spark.createDataFrame(
        [update_record],
        schema="""
            pipeline_run_id STRING,
            step_name STRING,
            status STRING,
            input_rows BIGINT,
            output_rows BIGINT,
            rejected_rows BIGINT,
            completed_at TIMESTAMP,
            duration_seconds DOUBLE,
            error_class STRING,
            error_message STRING
        """
    )

    delta_table = DeltaTable.forName(spark, STEP_AUDIT_TABLE)

    (
        delta_table.alias("target")
        .merge(
            update_df.alias("source"),
            """
            target.pipeline_run_id = source.pipeline_run_id
            AND target.step_name = source.step_name
            """
        )
        .whenMatchedUpdate(set={
            "status": "source.status",
            "input_rows": "source.input_rows",
            "output_rows": "source.output_rows",
            "rejected_rows": "source.rejected_rows",
            "completed_at": "source.completed_at",
            "duration_seconds": "source.duration_seconds",
            "error_class": "source.error_class",
            "error_message": "source.error_message"
        })
        .execute()
    )

    return duration