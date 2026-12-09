# Databricks notebook source
# DBTITLE 1,Cell 1

# ============================================================
# LOANGUARD | PRODUCTION RUN CONFIGURATION
# Purpose: Centralized pipeline parameters
# Mode: Configuration and validation only
# ============================================================

from datetime import datetime, timezone
import re

# ------------------------------------------------------------
# 1. NOTEBOOK PARAMETERS
# ------------------------------------------------------------

default_parameters = {
    "BATCH_ID": "20261104_055641",
    "AS_OF_DATE": "2026-11-02",
    "CATALOG": "workspace",
    "SOURCE_SCHEMA": "default",
    "BRONZE_SCHEMA": "bronze",
    "SILVER_SCHEMA": "silver",
    "GOLD_SCHEMA": "gold",
    "AUDIT_SCHEMA": "audit",
    "SOURCE_VOLUME": "/Volumes/workspace/default/loanguard_source",
    "RUN_MODE": "FULL_REFRESH"
}

# Explicitly defined allowed values for validated parameters.
# Only FULL_REFRESH is supported: the Bronze, Silver and Gold
# layers have not been converted to incremental processing.
ALLOWED_RUN_MODES = ("FULL_REFRESH",)

# Snapshot of already-supplied values (job/notebook parameters or
# pre-set widgets), captured before defaults are materialized.
supplied_parameters = dbutils.widgets.getAll()

for parameter, default_value in default_parameters.items():
    if parameter not in supplied_parameters:
        dbutils.widgets.text(
            parameter,
            default_value,
            parameter.replace("_", " ").title()
        )

# ------------------------------------------------------------
# 2. READ PARAMETERS
# ------------------------------------------------------------

BATCH_ID = dbutils.widgets.get("BATCH_ID").strip()
AS_OF_DATE = dbutils.widgets.get("AS_OF_DATE").strip()

CATALOG = dbutils.widgets.get("CATALOG").strip()
SOURCE_SCHEMA = dbutils.widgets.get("SOURCE_SCHEMA").strip()
BRONZE_SCHEMA = dbutils.widgets.get("BRONZE_SCHEMA").strip()
SILVER_SCHEMA = dbutils.widgets.get("SILVER_SCHEMA").strip()
GOLD_SCHEMA = dbutils.widgets.get("GOLD_SCHEMA").strip()
AUDIT_SCHEMA = dbutils.widgets.get("AUDIT_SCHEMA").strip()

SOURCE_VOLUME = dbutils.widgets.get("SOURCE_VOLUME").rstrip("/")
RUN_MODE = dbutils.widgets.get("RUN_MODE").strip().upper()

# ------------------------------------------------------------
# 3. GENERATE EXECUTION IDENTIFIER
# ------------------------------------------------------------

PIPELINE_RUN_ID = datetime.now(timezone.utc).strftime(
    "LG_%Y%m%d_%H%M%S_%f"
)

CONFIG_LOADED_AT_UTC = datetime.now(timezone.utc).isoformat()

# ------------------------------------------------------------
# 4. CONFIGURATION VALIDATION
# ------------------------------------------------------------

assert BATCH_ID, "BATCH_ID must not be empty."

assert re.fullmatch(r"\d{8}_\d{6}", BATCH_ID), \
    "Invalid BATCH_ID format. Expected YYYYMMDD_HHMMSS."

assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", AS_OF_DATE), \
    "AS_OF_DATE must use the exact YYYY-MM-DD format."

try:
    datetime.strptime(AS_OF_DATE, "%Y-%m-%d")
except ValueError:
    raise ValueError(
        "AS_OF_DATE must be a valid calendar date in YYYY-MM-DD format."
    )

assert RUN_MODE in ALLOWED_RUN_MODES, \
    f"RUN_MODE must be one of {ALLOWED_RUN_MODES}."

assert all([
    CATALOG,
    SOURCE_SCHEMA,
    BRONZE_SCHEMA,
    SILVER_SCHEMA,
    GOLD_SCHEMA,
    AUDIT_SCHEMA,
    SOURCE_VOLUME
]), "Configuration contains an empty required value."

# ------------------------------------------------------------
# 5. CONFIGURATION SUMMARY
# ------------------------------------------------------------

def parameter_source(name):
    """OVERRIDDEN when the widget value differs from the built-in
    default; DEFAULT_OR_UNCHANGED otherwise. Widget state cannot
    distinguish an explicitly supplied parameter that equals the
    default from an untouched default."""
    if (
        name in supplied_parameters
        and supplied_parameters[name] != default_parameters[name]
    ):
        return "OVERRIDDEN"
    return "DEFAULT_OR_UNCHANGED"

print("=" * 65)
print("LOANGUARD | PRODUCTION CONFIGURATION")
print("=" * 65)

print(f"Pipeline Run ID : {PIPELINE_RUN_ID} [GENERATED]")
print(f"Batch ID        : {BATCH_ID} [{parameter_source('BATCH_ID')}]")
print(f"Reporting Date  : {AS_OF_DATE} [{parameter_source('AS_OF_DATE')}]")
print(f"Run Mode        : {RUN_MODE} [{parameter_source('RUN_MODE')}]")
print(f"Catalog         : {CATALOG} [{parameter_source('CATALOG')}]")
print(f"Bronze Schema   : {BRONZE_SCHEMA} [{parameter_source('BRONZE_SCHEMA')}]")
print(f"Silver Schema   : {SILVER_SCHEMA} [{parameter_source('SILVER_SCHEMA')}]")
print(f"Gold Schema     : {GOLD_SCHEMA} [{parameter_source('GOLD_SCHEMA')}]")
print(f"Audit Schema    : {AUDIT_SCHEMA} [{parameter_source('AUDIT_SCHEMA')}]")
print(f"Source Volume   : {SOURCE_VOLUME} [{parameter_source('SOURCE_VOLUME')}]")
print(f"Loaded At UTC   : {CONFIG_LOADED_AT_UTC}")

print("=" * 65)
print("Source: OVERRIDDEN          = widget value differs from built-in default;")
print("        DEFAULT_OR_UNCHANGED = built-in default or unchanged value;")
print("        GENERATED            = created fresh for this execution.")
print("CONFIGURATION VALIDATION PASSED")
print("=" * 65)


# COMMAND ----------


# ============================================================
# LOANGUARD | EXISTING AUDIT FRAMEWORK INSPECTION
# Read-only: no table modifications
# ============================================================

AUDIT_TABLE = f"{CATALOG}.{AUDIT_SCHEMA}.bronze_ingestion_audit"

# 1. Inspect existing schema
print("EXISTING AUDIT TABLE SCHEMA")
import pyspark.sql.functions as F
spark.table(AUDIT_TABLE).printSchema()

# 2. Inspect recorded batches
print("RECORDED BATCH HISTORY")

display(
    spark.table(AUDIT_TABLE)
    .groupBy("batch_id")
    .agg(
        F.count("*").alias("dataset_count"),
        F.sum("row_count").alias("total_rows"),
        F.countDistinct("status").alias("distinct_statuses"),
        F.min("execution_timestamp").alias("first_execution"),
        F.max("execution_timestamp").alias("last_execution")
    )
    .orderBy("batch_id")
)

# 3. Inspect individual audit records
print("LATEST AUDIT RECORDS")

display(
    spark.table(AUDIT_TABLE)
    .orderBy(F.col("execution_timestamp").desc())
    .limit(20)
)

# 4. Check authoritative batch presence
print("AUTHORITATIVE BATCH CHECK")

display(
    spark.table(AUDIT_TABLE)
    .filter(F.col("batch_id") == BATCH_ID)
)

print("AUDIT INSPECTION COMPLETED — NO CHANGES MADE")


# COMMAND ----------


# ============================================================
# LOANGUARD | PRODUCTION AUDIT FRAMEWORK
# Creates two new audit tables.
# Existing Bronze audit history remains untouched.
# ============================================================

from pyspark.sql import functions as F

# ------------------------------------------------------------
# 1. PIPELINE RUN AUDIT
# One record per complete pipeline execution
# ------------------------------------------------------------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{AUDIT_SCHEMA}.pipeline_run_audit (
    pipeline_run_id STRING NOT NULL,
    batch_id STRING,
    as_of_date DATE,
    run_mode STRING,
    pipeline_name STRING,
    overall_status STRING,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    duration_seconds DOUBLE,
    triggered_by STRING,
    error_message STRING,
    created_at TIMESTAMP
)
USING DELTA
""")

# ------------------------------------------------------------
# 2. PIPELINE STEP AUDIT
# One record per pipeline task / dataset
# ------------------------------------------------------------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{AUDIT_SCHEMA}.pipeline_step_audit (
    pipeline_run_id STRING NOT NULL,
    batch_id STRING,
    layer STRING,
    step_name STRING,
    source_table STRING,
    target_table STRING,
    status STRING,
    input_rows BIGINT,
    output_rows BIGINT,
    rejected_rows BIGINT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    duration_seconds DOUBLE,
    error_class STRING,
    error_message STRING,
    created_at TIMESTAMP
)
USING DELTA
""")

print("PRODUCTION AUDIT TABLES CREATED / VERIFIED")
print("=" * 60)

for table_name in [
    "pipeline_run_audit",
    "pipeline_step_audit"
]:
    full_name = f"{CATALOG}.{AUDIT_SCHEMA}.{table_name}"

    print(f"\nTABLE: {full_name}")
    spark.table(full_name).printSchema()

print("\nEXISTING BRONZE AUDIT TABLE WAS NOT MODIFIED.")
print("NO HISTORICAL AUDIT RECORDS WERE INSERTED.")


# COMMAND ----------


# ============================================================
# LOANGUARD | AUDIT WRITER FUNCTIONS
# Controlled TEST ONLY execution
# ============================================================

from datetime import datetime, timezone, date
from pyspark.sql import functions as F

RUN_AUDIT_TABLE = f"{CATALOG}.{AUDIT_SCHEMA}.pipeline_run_audit"
STEP_AUDIT_TABLE = f"{CATALOG}.{AUDIT_SCHEMA}.pipeline_step_audit"

# ------------------------------------------------------------
# 1. REUSABLE AUDIT WRITERS
# ------------------------------------------------------------

def append_run_audit(record):
    schema = spark.table(RUN_AUDIT_TABLE).schema

    spark.createDataFrame(
        [record],
        schema=schema
    ).write.mode("append").saveAsTable(RUN_AUDIT_TABLE)


def append_step_audit(record):
    schema = spark.table(STEP_AUDIT_TABLE).schema

    spark.createDataFrame(
        [record],
        schema=schema
    ).write.mode("append").saveAsTable(STEP_AUDIT_TABLE)


# ------------------------------------------------------------
# 2. CONTROLLED TEST EXECUTION
# ------------------------------------------------------------

test_run_id = datetime.now(timezone.utc).strftime(
    "LG_TEST_%Y%m%d_%H%M%S_%f"
)

test_batch_id = BATCH_ID

started_at = datetime.now(timezone.utc).replace(tzinfo=None)

try:
    # Simulate a pipeline run starting
    run_record = {
        "pipeline_run_id": test_run_id,
        "batch_id": test_batch_id,
        "as_of_date": date.fromisoformat(AS_OF_DATE),
        "run_mode": "TEST",
        "pipeline_name": "LoanGuard",
        "overall_status": "TEST_ONLY",
        "started_at": started_at,
        "completed_at": None,
        "duration_seconds": None,
        "triggered_by": "MANUAL_TEST",
        "error_message": None,
        "created_at": started_at
    }

    append_run_audit(run_record)

    # Simulate one successful pipeline step
    step_started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    step_completed_at = datetime.now(timezone.utc).replace(tzinfo=None)

    step_record = {
        "pipeline_run_id": test_run_id,
        "batch_id": test_batch_id,
        "layer": "TEST",
        "step_name": "AUDIT_WRITER_TEST",
        "source_table": "TEST_SOURCE",
        "target_table": "TEST_TARGET",
        "status": "TEST_ONLY",
        "input_rows": 10,
        "output_rows": 10,
        "rejected_rows": 0,
        "started_at": step_started_at,
        "completed_at": step_completed_at,
        "duration_seconds": (
            step_completed_at - step_started_at
        ).total_seconds(),
        "error_class": None,
        "error_message": None,
        "created_at": step_completed_at
    }

    append_step_audit(step_record)

    # --------------------------------------------------------
    # 3. READ-BACK VERIFICATION
    # --------------------------------------------------------

    run_check = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
    )

    step_check = (
        spark.table(STEP_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
    )

    assert run_check.count() == 1, "Run audit write failed"
    assert step_check.count() == 1, "Step audit write failed"

    assert (
        run_check.first()["overall_status"] == "TEST_ONLY"
    ), "Unexpected run status"

    assert (
        step_check.first()["output_rows"] == 10
    ), "Unexpected step output count"

    print("AUDIT WRITE AND READ-BACK TEST PASSED")
    print(f"Test Run ID: {test_run_id}")

    display(run_check)
    display(step_check)

finally:
    # --------------------------------------------------------
    # 4. CLEAN UP ONLY THIS TEST EXECUTION
    # --------------------------------------------------------

    spark.sql(f"""
        DELETE FROM {STEP_AUDIT_TABLE}
        WHERE pipeline_run_id = '{test_run_id}'
    """)

    spark.sql(f"""
        DELETE FROM {RUN_AUDIT_TABLE}
        WHERE pipeline_run_id = '{test_run_id}'
    """)

    remaining_runs = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .count()
    )

    remaining_steps = (
        spark.table(STEP_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .count()
    )

    assert remaining_runs == 0
    assert remaining_steps == 0

    print("TEST RECORD CLEANUP VERIFIED")
    print("Existing historical audit records preserved.")


# COMMAND ----------

# DBTITLE 1,Cell 5

# ============================================================
# LOANGUARD | PIPELINE EXECUTION LIFECYCLE
# Controlled test: STARTED -> SUCCESS
# ============================================================

from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F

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


# ------------------------------------------------------------
# 3. CONTROLLED SUCCESS TEST
# ------------------------------------------------------------

test_run_id = datetime.now(timezone.utc).strftime(
    "LG_LIFECYCLE_TEST_%Y%m%d_%H%M%S_%f"
)

test_started_at = None

try:
    test_started_at = start_pipeline_run(
        run_id=test_run_id,
        batch_id=BATCH_ID,
        as_of_date=AS_OF_DATE,
        run_mode="TEST"
    )

    # Verify STARTED state
    started_record = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .first()
    )

    assert started_record["overall_status"] == "STARTED"
    assert started_record["completed_at"] is None

    print("STARTED STATE VERIFIED")

    # Simulate successful completion
    duration = finish_pipeline_run(
        run_id=test_run_id,
        started_at=test_started_at,
        status="SUCCESS"
    )

    # Read back final state
    final_record = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .first()
    )

    assert final_record["overall_status"] == "SUCCESS"
    assert final_record["completed_at"] is not None
    assert final_record["duration_seconds"] >= 0
    assert final_record["error_message"] is None

    print("SUCCESS STATE VERIFIED")
    print(f"Duration: {duration:.6f} seconds")

    display(
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
    )

finally:
    # Remove only this controlled test execution.
    spark.sql(f"""
        DELETE FROM {RUN_AUDIT_TABLE}
        WHERE pipeline_run_id = '{test_run_id}'
    """)

    remaining = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .count()
    )

    assert remaining == 0

    print("LIFECYCLE TEST CLEANUP VERIFIED")


# COMMAND ----------


# ============================================================
# LOANGUARD | FAILURE LIFECYCLE TEST
# Controlled exception simulation
# ============================================================

import traceback
from datetime import datetime, timezone
from pyspark.sql import functions as F

test_run_id = datetime.now(timezone.utc).strftime(
    "LG_FAILURE_TEST_%Y%m%d_%H%M%S_%f"
)

test_started_at = None

try:
    # Start execution
    test_started_at = start_pipeline_run(
        run_id=test_run_id,
        batch_id=BATCH_ID,
        as_of_date=AS_OF_DATE,
        run_mode="TEST"
    )

    print("TEST RUN STARTED")

    try:
        # Deliberately simulate a pipeline failure
        raise ValueError(
            "SIMULATED_FAILURE: LoanGuard controlled test exception"
        )

    except Exception as pipeline_error:

        error_details = (
            f"{type(pipeline_error).__name__}: {pipeline_error}"
        )

        # Mark the same execution as FAILED
        finish_pipeline_run(
            run_id=test_run_id,
            started_at=test_started_at,
            status="FAILED",
            error=error_details
        )

        print("SIMULATED FAILURE CAPTURED")

    # --------------------------------------------------------
    # VERIFY FAILURE RECORD
    # --------------------------------------------------------

    failed_record = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .first()
    )

    assert failed_record["overall_status"] == "FAILED"
    assert failed_record["completed_at"] is not None
    assert failed_record["duration_seconds"] >= 0
    assert "SIMULATED_FAILURE" in failed_record["error_message"]

    print("FAILED STATE VERIFIED")

    display(
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
    )

finally:
    # Clean up only this test execution
    spark.sql(f"""
        DELETE FROM {RUN_AUDIT_TABLE}
        WHERE pipeline_run_id = '{test_run_id}'
    """)

    remaining = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .count()
    )

    assert remaining == 0

    print("FAILURE TEST CLEANUP VERIFIED")


# COMMAND ----------

display(
    spark.table(RUN_AUDIT_TABLE)
    .filter(
        F.col("pipeline_run_id").startswith("LG_FAILURE_TEST_")
    )
)

# COMMAND ----------

# DBTITLE 1,Cell 8

# ============================================================
# LOANGUARD | STEP-LEVEL AUDIT LIFECYCLE
# STARTED -> SUCCESS / FAILED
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


print("STEP-LEVEL AUDIT FUNCTIONS DEFINED")


# COMMAND ----------

# DBTITLE 1,Cell 9

# ============================================================
# LOANGUARD | STEP AUDIT INTEGRATION TEST
# ============================================================

test_run_id = datetime.now(timezone.utc).strftime(
    "LG_STEP_TEST_%Y%m%d_%H%M%S_%f"
)

try:
    # Create parent pipeline execution
    test_run_started = start_pipeline_run(
        run_id=test_run_id,
        batch_id=BATCH_ID,
        as_of_date=AS_OF_DATE,
        run_mode="TEST"
    )

    # --------------------------------------------------------
    # STEP 1: BRONZE SUCCESS
    # --------------------------------------------------------

    bronze_started = start_pipeline_step(
        run_id=test_run_id,
        batch_id=BATCH_ID,
        layer="BRONZE",
        step_name="TEST_BRONZE_INGESTION",
        source_table="TEST_SOURCE",
        target_table="TEST_BRONZE_TABLE"
    )

    bronze_duration = finish_pipeline_step(
        run_id=test_run_id,
        step_name="TEST_BRONZE_INGESTION",
        started_at=bronze_started,
        status="SUCCESS",
        input_rows=100,
        output_rows=100,
        rejected_rows=0
    )

    print("BRONZE STEP SUCCESS VERIFIED")

    # --------------------------------------------------------
    # STEP 2: SILVER FAILURE
    # --------------------------------------------------------

    silver_started = start_pipeline_step(
        run_id=test_run_id,
        batch_id=BATCH_ID,
        layer="SILVER",
        step_name="TEST_SILVER_TRANSFORMATION",
        source_table="TEST_BRONZE_TABLE",
        target_table="TEST_SILVER_TABLE"
    )

    try:
        raise ValueError(
            "SIMULATED_FAILURE: Silver transformation test"
        )

    except Exception as step_error:
        silver_duration = finish_pipeline_step(
            run_id=test_run_id,
            step_name="TEST_SILVER_TRANSFORMATION",
            started_at=silver_started,
            status="FAILED",
            input_rows=100,
            output_rows=0,
            rejected_rows=100,
            error=step_error
        )

    print("SILVER STEP FAILURE CAPTURED")

    # --------------------------------------------------------
    # STEP 3: COMPLETE PARENT RUN AS FAILED
    # --------------------------------------------------------

    finish_pipeline_run(
        run_id=test_run_id,
        started_at=test_run_started,
        status="FAILED",
        error="Controlled step-level audit test"
    )

    # --------------------------------------------------------
    # STEP 4: READ-BACK VALIDATION
    # --------------------------------------------------------

    run_result = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
    )

    step_results = (
        spark.table(STEP_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
    )

    assert run_result.count() == 1
    assert step_results.count() == 2

    statuses = {
        row["step_name"]: row["status"]
        for row in step_results.collect()
    }

    assert statuses["TEST_BRONZE_INGESTION"] == "SUCCESS"
    assert statuses["TEST_SILVER_TRANSFORMATION"] == "FAILED"

    failed_step = (
        step_results
        .filter(F.col("step_name") == "TEST_SILVER_TRANSFORMATION")
        .first()
    )

    assert failed_step["error_class"] == "ValueError"
    assert failed_step["input_rows"] == 100
    assert failed_step["output_rows"] == 0

    assert run_result.first()["overall_status"] == "FAILED"

    print("STEP AUDIT READ-BACK VALIDATION PASSED")

    display(
        step_results.orderBy("layer")
    )

    display(run_result)

finally:
    # Remove only this controlled test execution
    spark.sql(f"""
        DELETE FROM {STEP_AUDIT_TABLE}
        WHERE pipeline_run_id = '{test_run_id}'
    """)

    spark.sql(f"""
        DELETE FROM {RUN_AUDIT_TABLE}
        WHERE pipeline_run_id = '{test_run_id}'
    """)

    remaining_steps = (
        spark.table(STEP_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .count()
    )

    remaining_runs = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == test_run_id)
        .count()
    )

    assert remaining_steps == 0
    assert remaining_runs == 0

    print("STEP AUDIT TEST CLEANUP VERIFIED")


# COMMAND ----------


# ============================================================
# LOANGUARD | EXISTING DATA QUALITY FRAMEWORK INSPECTION
# READ ONLY
# ============================================================

print("EXISTING AUDIT TABLES")
display(
    spark.sql(f"SHOW TABLES IN {CATALOG}.{AUDIT_SCHEMA}")
)

print("EXISTING BRONZE TABLES")
display(
    spark.sql(f"SHOW TABLES IN {CATALOG}.{BRONZE_SCHEMA}")
)

print("EXISTING SILVER TABLES")
display(
    spark.sql(f"SHOW TABLES IN {CATALOG}.{SILVER_SCHEMA}")
)

print("EXISTING GOLD TABLES")
display(
    spark.sql(f"SHOW TABLES IN {CATALOG}.{GOLD_SCHEMA}")
)

# Inspect available audit-related tables
print("AUDIT SCHEMA INVENTORY")
for row in spark.sql(
    f"SHOW TABLES IN {CATALOG}.{AUDIT_SCHEMA}"
).collect():

    table_name = row["tableName"]
    full_name = f"{CATALOG}.{AUDIT_SCHEMA}.{table_name}"

    print(f"\n{full_name}")
    spark.table(full_name).printSchema()

print("\nINSPECTION COMPLETE — NO TABLES MODIFIED")


# COMMAND ----------

# DBTITLE 1,Cell 11 — %run shared DQ framework
# MAGIC %run /Users/sinonrodrigues1310@gmail.com/LoanGuard/09_Production_Hardening/02_Shared_DQ_Framework

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     check_category,
# MAGIC     status,
# MAGIC     severity,
# MAGIC     COUNT(*) AS check_count
# MAGIC FROM workspace.audit.pipeline_quality_audit
# MAGIC WHERE pipeline_run_id = 'LG_20261127_141223_899932'
# MAGIC GROUP BY check_category, status, severity
# MAGIC ORDER BY check_category, status;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.audit.pipeline_quality_audit
# MAGIC WHERE pipeline_run_id = 'LG_20261127_141223_899932'
# MAGIC   AND status <> 'PASSED'
# MAGIC ORDER BY executed_at;

# COMMAND ----------

