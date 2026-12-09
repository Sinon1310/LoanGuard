# Databricks notebook source
# DBTITLE 1,Shared DQ Framework — Overview
# MAGIC %md
# MAGIC # LoanGuard — Shared Data Quality Framework
# MAGIC
# MAGIC Centralized definition of the quality audit table and `record_check_result()`,
# MAGIC shared across notebooks via `%run`.
# MAGIC
# MAGIC ## Requirements
# MAGIC
# MAGIC * The calling notebook should define `CATALOG` and `AUDIT_SCHEMA` **before**
# MAGIC   `%run`-ing this notebook. When they are not already defined (standalone
# MAGIC   execution), documented defaults `workspace` / `audit` are used.
# MAGIC * `pipeline_run_audit` must exist in `{CATALOG}.{AUDIT_SCHEMA}` (created by
# MAGIC   `01_Production_Run_Configuration`, Cell 3). Every quality result must
# MAGIC   reference a parent run recorded there; the writer rejects results whose
# MAGIC   `pipeline_run_id` is missing from the run audit or whose `batch_id` does
# MAGIC   not match the parent run.
# MAGIC * This notebook does **not** generate `PIPELINE_RUN_ID`, does not create
# MAGIC   test pipeline runs, and does not insert test quality records. The calling
# MAGIC   notebook owns the run identifier and lifecycle.
# MAGIC
# MAGIC ## Safety
# MAGIC
# MAGIC `CREATE TABLE IF NOT EXISTS` is idempotent and the function definition is
# MAGIC re-entrant: this notebook is safe to execute repeatedly.

# COMMAND ----------

# DBTITLE 1,Framework: quality audit table + record_check_result()
# ============================================================
# LOANGUARD — SHARED DATA QUALITY FRAMEWORK
# ============================================================
# Extracted from 01_Production_Run_Configuration (Cell 11).
# Function signature and behavior are preserved exactly.

from datetime import datetime, timezone

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

# ------------------------------------------------------------
# 0. CONFIGURATION CONTRACT
# ------------------------------------------------------------
# Reuse the calling notebook's catalog and audit schema when already
# defined (e.g. after running the Production configuration cell),
# otherwise fall back to the documented defaults below.

CATALOG = globals().get("CATALOG", "workspace")
AUDIT_SCHEMA = globals().get("AUDIT_SCHEMA", "audit")

# ------------------------------------------------------------
# 1. CREATE QUALITY AUDIT TABLE
# ------------------------------------------------------------

QUALITY_AUDIT_TABLE = f"{CATALOG}.{AUDIT_SCHEMA}.pipeline_quality_audit"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUALITY_AUDIT_TABLE} (
    pipeline_run_id STRING NOT NULL,
    batch_id STRING NOT NULL,
    layer STRING NOT NULL,
    step_name STRING,
    table_name STRING,
    check_name STRING NOT NULL,
    check_category STRING,
    expected_value STRING,
    actual_value STRING,
    failed_records BIGINT,
    status STRING NOT NULL,
    severity STRING NOT NULL,
    executed_at TIMESTAMP NOT NULL,
    error_message STRING
)
USING DELTA
""")

# ------------------------------------------------------------
# 2. DEFINE VALIDATION ENUMERATIONS
# ------------------------------------------------------------

ALLOWED_QUALITY_STATUSES = ("PASSED", "FAILED", "ERROR")
ALLOWED_QUALITY_SEVERITIES = ("CRITICAL", "WARNING", "INFO")
ALLOWED_QUALITY_LAYERS = ("BRONZE", "SILVER", "GOLD", "CURATED")

# ------------------------------------------------------------
# 3. EXPLICIT SCHEMA
# ------------------------------------------------------------

quality_audit_schema = StructType([
    StructField("pipeline_run_id", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("layer", StringType(), False),
    StructField("step_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("check_name", StringType(), False),
    StructField("check_category", StringType(), True),
    StructField("expected_value", StringType(), True),
    StructField("actual_value", StringType(), True),
    StructField("failed_records", LongType(), True),
    StructField("status", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("executed_at", TimestampType(), False),
    StructField("error_message", StringType(), True)
])

# ------------------------------------------------------------
# 4. REUSABLE QUALITY RESULT WRITER
# ------------------------------------------------------------

def record_check_result(
    pipeline_run_id,
    batch_id,
    layer,
    check_name,
    status,
    severity,
    step_name=None,
    table_name=None,
    check_category=None,
    expected_value=None,
    actual_value=None,
    failed_records=None,
    error_message=None
):
    """
    Persist one data quality check result.

    This function records outcomes only.
    It does not execute business validation logic.
    """

    # Required field validation
    required_fields = {
        "pipeline_run_id": pipeline_run_id,
        "batch_id": batch_id,
        "layer": layer,
        "check_name": check_name
    }

    for field, value in required_fields.items():
        if value is None or not str(value).strip():
            raise ValueError(f"{field} cannot be empty.")

    layer = str(layer).strip().upper()
    status = str(status).strip().upper()
    severity = str(severity).strip().upper()

    if layer not in ALLOWED_QUALITY_LAYERS:
        raise ValueError(f"Invalid layer: {layer}")

    if status not in ALLOWED_QUALITY_STATUSES:
        raise ValueError(f"Invalid status: {status}")

    if severity not in ALLOWED_QUALITY_SEVERITIES:
        raise ValueError(f"Invalid severity: {severity}")

    if failed_records is not None and int(failed_records) < 0:
        raise ValueError("failed_records cannot be negative.")

    # Verify that the parent pipeline run exists
    from pyspark.sql import functions as F

    run_records = (
        spark.table(f"{CATALOG}.{AUDIT_SCHEMA}.pipeline_run_audit")
        .filter(F.col("pipeline_run_id") == str(pipeline_run_id))
        .select("batch_id")
        .limit(1)
        .collect()
    )

    if not run_records:
        raise ValueError(
            f"Pipeline run {pipeline_run_id} does not exist in run audit."
        )

    if run_records[0]["batch_id"] != str(batch_id):
        raise ValueError(
            "Quality result batch_id does not match the parent pipeline run."
        )

    # Build one explicitly typed audit record
    record = (
        str(pipeline_run_id),
        str(batch_id),
        layer,
        step_name,
        table_name,
        str(check_name),
        check_category,
        None if expected_value is None else str(expected_value),
        None if actual_value is None else str(actual_value),
        None if failed_records is None else int(failed_records),
        status,
        severity,
        datetime.now(timezone.utc).replace(tzinfo=None),
        error_message
    )

    quality_df = spark.createDataFrame(
        [record],
        schema=quality_audit_schema
    )

    quality_df.write.format("delta").mode("append").saveAsTable(
        QUALITY_AUDIT_TABLE
    )

    print(
        f"Quality result recorded | "
        f"{layer} | {check_name} | {status} | {severity}"
    )


print(f"Quality audit table ready: {QUALITY_AUDIT_TABLE}")
print("record_check_result() defined successfully.")

# COMMAND ----------

