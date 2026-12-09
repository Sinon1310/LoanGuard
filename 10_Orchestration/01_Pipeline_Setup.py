# Databricks notebook source
# DBTITLE 1,Pipeline setup — overview
# MAGIC %md
# MAGIC # LoanGuard — Pipeline Setup (Job Task: `pipeline_setup`)
# MAGIC
# MAGIC First task of the orchestrated LoanGuard pipeline. Validates the common run parameters using the production configuration rules, generates exactly one fresh `PIPELINE_RUN_ID` per job execution, records the single parent run via `start_pipeline_run()`, and publishes the common parameters as task values for all downstream notebook tasks.
# MAGIC
# MAGIC ## Job wiring (applies when the job is created in a later stage)
# MAGIC
# MAGIC * Task key: `pipeline_setup` — **no retries** (a retry could duplicate parent-run audit writes).
# MAGIC * Parameters: `BATCH_ID`, `AS_OF_DATE`, `RUN_MODE` (job-level), plus `JOB_RUN_ID` = `{{job.run_id}}` (supplied by the job) — all validated below **before any audit write**.
# MAGIC * Downstream tasks consume the published values as notebook parameters using:
# MAGIC   * `{{tasks.pipeline_setup.values.PIPELINE_RUN_ID}}`
# MAGIC   * `{{tasks.pipeline_setup.values.BATCH_ID}}`
# MAGIC   * `{{tasks.pipeline_setup.values.AS_OF_DATE}}`
# MAGIC   * `{{tasks.pipeline_setup.values.RUN_MODE}}`
# MAGIC
# MAGIC ## Failure behavior
# MAGIC
# MAGIC Any invalid parameter, parent-run creation failure, or publish failure fails this task clearly. Downstream tasks then do not run, and `02_Pipeline_Finalize` (All-done) detects the missing parent run **without fabricating an audit record**.
# MAGIC
# MAGIC **Job-only execution**: `dbutils.jobs.taskValues.set()` does nothing outside a Job. To prevent a manual (standalone) run from creating an orphan `STARTED` parent run that is never finalized and never publishes values, setup requires a valid `JOB_RUN_ID` — numeric, supplied by the job as `{{job.run_id}}`. A standalone execution is rejected **before** `start_pipeline_run()` is ever called, so no orphan parent run can be created.

# COMMAND ----------

# DBTITLE 1,%run lifecycle functions
# MAGIC %run /Users/sinonrodrigues1310@gmail.com/LoanGuard/09_Production_Hardening/03_Pipeline_Lifecycle_Functions

# COMMAND ----------

# DBTITLE 1,Run parameters — widgets + production validation rules
# ============================================================
# LOANGUARD PIPELINE SETUP | RUN PARAMETERS
# ============================================================
# Idempotent widget pattern (same as the Production Run
# Configuration): values supplied by the job or a prior
# execution are never overridden; defaults are only materialized
# when the widget does not exist yet.

from datetime import datetime, timezone
import re

# Only FULL_REFRESH is supported: the Bronze, Silver and Gold
# layers have not been converted to incremental processing.
ALLOWED_RUN_MODES = ("FULL_REFRESH",)

supplied_parameters = dbutils.widgets.getAll()

default_parameters = {
    "BATCH_ID": "20261104_055641",
    "AS_OF_DATE": "2026-11-02",
    "RUN_MODE": "FULL_REFRESH",
    "JOB_RUN_ID": ""
}

for parameter, default_value in default_parameters.items():
    if parameter not in supplied_parameters:
        dbutils.widgets.text(
            parameter,
            default_value,
            parameter.replace("_", " ").title()
        )

BATCH_ID = dbutils.widgets.get("BATCH_ID").strip()
AS_OF_DATE = dbutils.widgets.get("AS_OF_DATE").strip()
RUN_MODE = dbutils.widgets.get("RUN_MODE").strip().upper()

JOB_RUN_ID = dbutils.widgets.get("JOB_RUN_ID").strip()

# ------------------------------------------------------------
# VALIDATION — existing production configuration rules
# ------------------------------------------------------------

assert BATCH_ID, "BATCH_ID must not be empty."

assert re.fullmatch(r"\d{8}_\d{6}", BATCH_ID), \
    "Invalid BATCH_ID format. Expected YYYYMMDD_HHMMSS."

assert AS_OF_DATE, "AS_OF_DATE must not be empty."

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

# ------------------------------------------------------------
# JOB-ONLY GUARD
# ------------------------------------------------------------
# dbutils.jobs.taskValues.set() is a no-op outside a Job. A
# standalone (manual) execution must therefore be rejected
# BEFORE any parent run is created — otherwise an orphan
# STARTED record would remain in pipeline_run_audit with no
# finalizer to close it and no published values.
#
# The future job supplies JOB_RUN_ID = {{job.run_id}}, which
# Databricks resolves to the numeric job run id. Reject:
#   - empty/missing JOB_RUN_ID (standalone execution)
#   - unresolved {{...}} dynamic-reference strings
#   - non-numeric values

assert JOB_RUN_ID, (
    "JOB_RUN_ID is required. 01_Pipeline_Setup is job-only: "
    "run it as the pipeline_setup task of the LoanGuard Job. "
    "A standalone execution would create an orphan STARTED "
    "parent run that is never finalized."
)

assert not ("{{" in JOB_RUN_ID or "}}" in JOB_RUN_ID), (
    "JOB_RUN_ID arrived as an unresolved dynamic reference "
    f"('{JOB_RUN_ID}'); the pipeline cannot run outside a Job."
)

assert JOB_RUN_ID.isdigit(), (
    f"JOB_RUN_ID must be numeric (got '{JOB_RUN_ID}')."
)

print("PIPELINE SETUP PARAMETERS VALIDATED")
print("  Batch ID       :", BATCH_ID)
print("  Reporting date :", AS_OF_DATE)
print("  Run mode       :", RUN_MODE)
print("  Job Run ID     :", JOB_RUN_ID)

# COMMAND ----------

# DBTITLE 1,Generate one fresh PIPELINE_RUN_ID
# ============================================================
# PIPELINE RUN ID — EXACTLY ONE FRESH ID PER EXECUTION
# ============================================================
# Same generation format as the Production Run Configuration
# (LG_%Y%m%d_%H%M%S_%f, microsecond precision, UTC): the value
# is created fresh at setup time for every job execution and is
# never reused or persisted between runs.
#
# start_pipeline_run() additionally refuses to start a run ID
# that already exists in the run audit, so a collision cannot
# create a second parent record. The explicit check below fails
# clearly BEFORE any audit write if a collision were ever
# detected — it also guarantees that neither historical run ID
# (LG_20261127_141223_899932, LG_20261130_074947_578133) can
# ever be reused.

PIPELINE_RUN_ID = datetime.now(timezone.utc).strftime(
    "LG_%Y%m%d_%H%M%S_%f"
)

existing_run_ids = set(
    row["pipeline_run_id"]
    for row in (
        spark.table(RUN_AUDIT_TABLE)
        .select("pipeline_run_id")
        .collect()
    )
)

assert PIPELINE_RUN_ID not in existing_run_ids, (
    "Generated PIPELINE_RUN_ID collides with an existing run "
    "audit record. Re-run setup to generate a fresh ID."
)

print("Pipeline Run ID :", PIPELINE_RUN_ID, "[GENERATED]")
print("Existing run IDs :", len(existing_run_ids))

# COMMAND ----------

# DBTITLE 1,Create the parent run exactly once
# ============================================================
# START THE PIPELINE RUN — EXACTLY ONCE
# ============================================================
# start_pipeline_run() appends exactly one STARTED record and
# raises if the run ID already exists (duplicate-start guard).
# Any failure here fails this task clearly; downstream tasks do
# not run, and the finalizer detects the missing parent run
# without fabricating one.

try:
    PIPELINE_RUN_STARTED_AT = start_pipeline_run(
        run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        as_of_date=AS_OF_DATE,
        run_mode=RUN_MODE
    )
except Exception as setup_error:
    raise RuntimeError(
        f"Pipeline setup could not create the parent run "
        f"{PIPELINE_RUN_ID}: {setup_error}"
    ) from setup_error

# Verify the parent run record exists, is in the STARTED state
# and belongs to this batch.
run_record = (
    spark.table(RUN_AUDIT_TABLE)
    .filter(F.col("pipeline_run_id") == PIPELINE_RUN_ID)
    .first()
)

assert run_record is not None, (
    "Parent run record not found after start_pipeline_run()."
)
assert run_record["overall_status"] == "STARTED", (
    f"Unexpected parent run status: "
    f"{run_record['overall_status']}"
)
assert run_record["batch_id"] == BATCH_ID, (
    "Parent run batch_id does not match BATCH_ID."
)

print("Parent run created :", PIPELINE_RUN_ID)
print("Status             : STARTED")
print("Started at (UTC)   :", PIPELINE_RUN_STARTED_AT)

# COMMAND ----------

# DBTITLE 1,Publish task values
# ============================================================
# PUBLISH COMMON RUN PARAMETERS AS TASK VALUES
# ============================================================
# Consumed by the downstream notebook tasks as parameters:
#   {{tasks.pipeline_setup.values.PIPELINE_RUN_ID}}
#   {{tasks.pipeline_setup.values.BATCH_ID}}
#   {{tasks.pipeline_setup.values.AS_OF_DATE}}
#   {{tasks.pipeline_setup.values.RUN_MODE}}
#
# Task values are read-only for consumers; downstream tasks
# cannot overwrite them. Any failure while publishing fails
# this task clearly. Outside a job run, taskValues.set is a
# no-op (see the notebook header).

PUBLISHED_TASK_VALUES = {
    "PIPELINE_RUN_ID": PIPELINE_RUN_ID,
    "BATCH_ID": BATCH_ID,
    "AS_OF_DATE": AS_OF_DATE,
    "RUN_MODE": RUN_MODE
}

try:
    for key, value in PUBLISHED_TASK_VALUES.items():
        dbutils.jobs.taskValues.set(
            key=key,
            value=value
        )
except Exception as publish_error:
    raise RuntimeError(
        f"Pipeline setup could not publish the required task "
        f"values: {publish_error}"
    ) from publish_error

print("TASK VALUES PUBLISHED BY pipeline_setup")
for key, value in PUBLISHED_TASK_VALUES.items():
    print(f"  {key} = {value}")

print("PIPELINE SETUP COMPLETED SUCCESSFULLY")