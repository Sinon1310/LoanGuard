# Databricks notebook source
# DBTITLE 1,Pipeline finalize — overview
# MAGIC %md
# MAGIC # LoanGuard — Pipeline Finalize (Job Task: `pipeline_finalize`)
# MAGIC
# MAGIC Final task of the orchestrated LoanGuard pipeline. Runs with an **All done** run-if dependency (it executes after every other task regardless of outcome) and is the only component allowed to mark the parent run SUCCESS or FAILED.
# MAGIC
# MAGIC ## Job wiring (applies when the job is created in a later stage)
# MAGIC
# MAGIC * Task key: `pipeline_finalize`, run-if: `ALL_DONE` — **no retries** (a retry could record duplicate finalize outcomes).
# MAGIC * Parameters:
# MAGIC   * `PIPELINE_RUN_ID` = `{{tasks.pipeline_setup.values.PIPELINE_RUN_ID}}`
# MAGIC   * `BATCH_ID` = `{{tasks.pipeline_setup.values.BATCH_ID}}`
# MAGIC   * `AS_OF_DATE` = `{{tasks.pipeline_setup.values.AS_OF_DATE}}`
# MAGIC   * `RUN_MODE` = `{{tasks.pipeline_setup.values.RUN_MODE}}`
# MAGIC   * `JOB_RUN_ID` = `{{job.run_id}}`
# MAGIC
# MAGIC ## How outcomes are verified
# MAGIC
# MAGIC 1. **Task states** — each task's `life_cycle_state` **and** `result_state` are read from the Jobs runtime (`WorkspaceClient().jobs.get_run`, verified against the installed SDK 0.122.0). A task is accepted only when `life_cycle_state` is `TERMINATED` **and** `result_state` is `SUCCESS`. `SKIPPED` (a *life-cycle* state, not a result state), `FAILED`, `TIMEDOUT`, `CANCELED`, `UPSTREAM_FAILED`, `UPSTREAM_CANCELED`, `EXCLUDED`, `SUCCESS_WITH_FAILURES`, `DISABLED`, `MAXIMUM_CONCURRENT_RUNS_REACHED`, unknown and missing states are all rejected. Task states that cannot be retrieved or interpreted fail closed. Success is **never** inferred merely from the presence of audit records.
# MAGIC 2. **Parent run gate** — the run record must exist, match the batch and reporting date, and still be `STARTED` (no double finalization).
# MAGIC 3. **Quality gates** — exactly 44 SILVER and 41 GOLD records for this run in `workspace.audit.pipeline_quality_audit`, every one `PASSED`, with none `FAILED` or `ERROR`.
# MAGIC
# MAGIC ## Decision behavior
# MAGIC
# MAGIC * All four pipeline tasks SUCCESS **and** all gates passed → `finish_pipeline_run(SUCCESS)`.
# MAGIC * Any failed or skipped task, missing gate, or incomplete quality audit → `finish_pipeline_run(FAILED)` with a detailed error summary, then this task itself fails so the job run reflects the failure (never a silent SUCCESS).
# MAGIC * Setup failed before creating the parent run (unresolved `{{...}}` parameter references or a missing run record) → **no audit record is fabricated**; the task fails with a clear error.

# COMMAND ----------

# DBTITLE 1,%run lifecycle functions
# MAGIC %run /Users/sinonrodrigues1310@gmail.com/LoanGuard/09_Production_Hardening/03_Pipeline_Lifecycle_Functions

# COMMAND ----------

# DBTITLE 1,Parameters — resolution + setup-failure detection
# ============================================================
# LOANGUARD PIPELINE FINALIZE | RUN PARAMETERS
# ============================================================
# The job passes the setup task's published values and the
# job run id as notebook parameters (see header). When
# pipeline_setup fails before publishing, Databricks does not
# resolve the {{tasks...}} reference and the parameter arrives
# as the literal {{...}} string — that is the setup-failure
# signal detected below. Widget defaults are empty: the
# finalizer is only meaningful inside the orchestrated job.

supplied_parameters = dbutils.widgets.getAll()

default_parameters = {
    "PIPELINE_RUN_ID": "",
    "BATCH_ID": "",
    "AS_OF_DATE": "",
    "RUN_MODE": "",
    "JOB_RUN_ID": ""
}

for parameter, default_value in default_parameters.items():
    if parameter not in supplied_parameters:
        dbutils.widgets.text(
            parameter,
            default_value,
            parameter.replace("_", " ").title()
        )


def resolve_parameter(parameter):
    """Return (value, resolution) where resolution is
    RESOLVED, EMPTY or UNRESOLVED_DYNAMIC_REFERENCE."""

    value = dbutils.widgets.get(parameter).strip()

    if not value:
        return None, "EMPTY"

    if "{{" in value or "}}" in value:
        return value, "UNRESOLVED_DYNAMIC_REFERENCE"

    return value, "RESOLVED"


PARAMETER_RESOLUTION = {
    parameter: resolve_parameter(parameter)
    for parameter in default_parameters
}

unresolved_parameters = sorted(
    parameter
    for parameter, (_, resolution)
    in PARAMETER_RESOLUTION.items()
    if resolution != "RESOLVED"
)


def resolved(parameter):
    value, resolution = PARAMETER_RESOLUTION[parameter]
    return value if resolution == "RESOLVED" else None


PIPELINE_RUN_ID = resolved("PIPELINE_RUN_ID")
BATCH_ID = resolved("BATCH_ID")
AS_OF_DATE = resolved("AS_OF_DATE")
RUN_MODE = resolved("RUN_MODE")
JOB_RUN_ID = resolved("JOB_RUN_ID")

print("PARAMETER RESOLUTION")
for parameter, (value, resolution) in PARAMETER_RESOLUTION.items():
    print(f"  {parameter}: [{resolution}] {value or ''}")

if unresolved_parameters:
    print("  -> setup did not publish these values")

# COMMAND ----------

# DBTITLE 1,Task outcome inspection (Jobs API)
# ============================================================
# INSPECT ACTUAL TASK OUTCOMES FROM THE JOBS RUNTIME
# ============================================================
# Reads the authoritative per-task states for this job run
# ({{job.run_id}}) from the Jobs API and inspects BOTH fields
# of each task's state object:
#
#   RunTask.state.life_cycle_state   (RunLifeCycleState)
#   RunTask.state.result_state       (RunResultState)
#
# Verified against the installed databricks-sdk (0.122.0):
#   life_cycle_state: BLOCKED, INTERNAL_ERROR, PENDING,
#       QUEUED, RUNNING, SKIPPED, TERMINATED, TERMINATING,
#       WAITING_FOR_RETRY
#   result_state: CANCELED, DISABLED, EXCLUDED, FAILED,
#       MAXIMUM_CONCURRENT_RUNS_REACHED, SUCCESS,
#       SUCCESS_WITH_FAILURES, TIMEDOUT, UPSTREAM_CANCELED,
#       UPSTREAM_FAILED
#
# SKIPPED is a LIFE-CYCLE state, not a result state: a task
# skipped by its run-if condition reports
# life_cycle_state=SKIPPED with no result_state.
#
# A task is accepted ONLY when it reached its terminal
# lifecycle state (TERMINATED) AND its result is SUCCESS.
# Everything else — FAILED, TIMEDOUT, CANCELED,
# UPSTREAM_FAILED, UPSTREAM_CANCELED, EXCLUDED,
# SUCCESS_WITH_FAILURES, DISABLED,
# MAXIMUM_CONCURRENT_RUNS_REACHED, SKIPPED, PENDING, RUNNING,
# QUEUED, BLOCKED, WAITING_FOR_RETRY, TERMINATING,
# INTERNAL_ERROR, unknown values, missing fields, missing
# tasks, or an unreachable Jobs API — is rejected. Failure to
# retrieve or interpret states FAILS CLOSED. Audit records
# are never used to infer task success.

from databricks.sdk import WorkspaceClient

# Task keys of the orchestrated pipeline (fixed when the job
# is defined in a later stage; kept in one place here).
PIPELINE_TASK_KEYS = [
    "pipeline_setup",
    "bronze_ingestion",
    "silver_transformation",
    "gold_analytics",
    "gold_validation"
]

# Normalized per-task state: "<life_cycle>/<result>" strings,
# "NO_STATE" when the task returned no state object.
task_states = {}
task_problems = []

if not JOB_RUN_ID:
    # Fail closed: without the job run id, no task outcome can
    # be verified (this also covers a setup that never ran).
    task_problems.append(
        "JOB_RUN_ID is missing or unresolved — task states "
        "cannot be inspected (fail closed)."
    )
else:
    try:
        workspace_client = WorkspaceClient()

        job_run = workspace_client.jobs.get_run(
            int(JOB_RUN_ID)
        )

        for task in job_run.tasks:

            if task.state is None:
                task_states[task.task_key] = "NO_STATE"
                continue

            life_cycle_state = task.state.life_cycle_state
            result_state = task.state.result_state

            life_cycle_value = (
                str(life_cycle_state.value)
                if life_cycle_state is not None
                else None
            )

            result_value = (
                str(result_state.value)
                if result_state is not None
                else None
            )

            task_states[task.task_key] = (
                f"{life_cycle_value or 'MISSING'}"
                f"/{result_value or 'MISSING'}"
            )

    except Exception as state_error:
        # Fail closed: if the Jobs API cannot be queried or the
        # response cannot be interpreted, no task may be
        # assumed successful.
        task_problems.append(
            f"Task states could not be retrieved or "
            f"interpreted: {state_error}"
        )

# ------------------------------------------------------------
# CLASSIFY OUTCOMES (FAIL CLOSED)
# ------------------------------------------------------------

def task_state_reason(task_key):
    """Return None when the task is verifiably SUCCESS;
    otherwise a human-readable rejection reason."""

    if task_key not in task_states:
        return (
            f"task '{task_key}' is missing from the run response "
            "(unknown outcome)"
        )

    raw_state = task_states[task_key]

    if raw_state == "NO_STATE":
        return f"task '{task_key}' returned no state object"

    life_cycle_value, _, result_value = raw_state.partition("/")

    if life_cycle_value == "MISSING":
        return (
            f"task '{task_key}' has no life_cycle_state "
            "(uninterpretable state)"
        )

    if life_cycle_value != "TERMINATED":
        # Covers SKIPPED, PENDING, RUNNING, QUEUED, BLOCKED,
        # WAITING_FOR_RETRY, TERMINATING, INTERNAL_ERROR and
        # any unknown value.
        return (
            f"task '{task_key}' did not reach TERMINATED "
            f"(life_cycle_state={life_cycle_value})"
        )

    if result_value != "SUCCESS":
        # Covers FAILED, TIMEDOUT, CANCELED, UPSTREAM_FAILED,
        # UPSTREAM_CANCELED, EXCLUDED, SUCCESS_WITH_FAILURES,
        # DISABLED, MAXIMUM_CONCURRENT_RUNS_REACHED, MISSING
        # and any unknown value.
        return (
            f"task '{task_key}' result is {result_value}, "
            "not SUCCESS"
        )

    return None


for task_key in PIPELINE_TASK_KEYS:
    reason = task_state_reason(task_key)
    if reason:
        task_problems.append(reason)

print("OBSERVED TASK STATES (life_cycle/result)")
for task_key in PIPELINE_TASK_KEYS:
    print(
        f"  {task_key}:",
        task_states.get(task_key, "MISSING FROM RESPONSE")
    )

if task_problems:
    print("  -> task outcome problems detected:")
    for problem in task_problems:
        print("    -", problem)

# COMMAND ----------

# DBTITLE 1,Verification gates — parent run + quality records
# ============================================================
# VERIFICATION GATES
# ============================================================

QUALITY_AUDIT_TABLE = (
    f"{CATALOG}.{AUDIT_SCHEMA}.pipeline_quality_audit"
)

# Fixed expected volumes for a complete LoanGuard run:
# 44 SILVER checks + 41 GOLD checks = 85 records.
EXPECTED_QUALITY_RECORDS = {"SILVER": 44, "GOLD": 41}

verification_problems = []
PARENT_RUN_EXISTS = False
run_record = None

# ------------------------------------------------------------
# GATE 1 | PARENT RUN RECORD
# ------------------------------------------------------------
# The parent run must exist, belong to this batch, carry the
# same reporting date and still be in the STARTED state (a
# finalized run is never finalized twice). If setup failed
# before creating the parent run, no record exists and this
# gate reports it — no record is fabricated anywhere below.

if PIPELINE_RUN_ID:

    run_record = (
        spark.table(RUN_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == PIPELINE_RUN_ID)
        .first()
    )

    PARENT_RUN_EXISTS = run_record is not None

if PARENT_RUN_EXISTS:

    if run_record["batch_id"] != BATCH_ID:
        verification_problems.append(
            f"Parent run batch_id ({run_record['batch_id']}) "
            f"does not match BATCH_ID ({BATCH_ID})."
        )

    if (
        run_record["as_of_date"] is None
        or run_record["as_of_date"].isoformat() != AS_OF_DATE
    ):
        verification_problems.append(
            "Parent run as_of_date does not match AS_OF_DATE."
        )

    if run_record["overall_status"] != "STARTED":
        verification_problems.append(
            f"Parent run was already finalized with status "
            f"'{run_record['overall_status']}'; refusing to "
            "finalize twice."
        )

    print(
        "GATE 1 | Parent run record:",
        f"found, status {run_record['overall_status']}"
    )

else:
    print("GATE 1 | Parent run record: NOT FOUND")

# ------------------------------------------------------------
# GATE 2 | QUALITY RECORDS (COUNTS + STATUSES)
# ------------------------------------------------------------
# Quality records are a gate, not a substitute for task
# states: a task can fail after writing records. Both gates
# must pass for SUCCESS.

if PARENT_RUN_EXISTS:

    quality_records = (
        spark.table(QUALITY_AUDIT_TABLE)
        .filter(F.col("pipeline_run_id") == PIPELINE_RUN_ID)
    )

    layer_counts = {
        row["layer"]: row["count"]
        for row in quality_records.groupBy("layer").count().collect()
    }

    for layer, expected_count in EXPECTED_QUALITY_RECORDS.items():

        actual_count = layer_counts.get(layer, 0)

        if actual_count != expected_count:
            verification_problems.append(
                f"{layer} quality records: expected "
                f"{expected_count}, found {actual_count}."
            )

    non_passed_records = quality_records.filter(
        F.col("status") != "PASSED"
    ).count()

    if non_passed_records > 0:
        verification_problems.append(
            f"{non_passed_records} quality records are FAILED "
            "or ERROR."
        )

    record_batches = [
        row["batch_id"]
        for row in (
            quality_records
            .select("batch_id")
            .distinct()
            .collect()
        )
    ]

    if record_batches != [BATCH_ID]:
        verification_problems.append(
            f"Quality record batch ids {record_batches} do not "
            f"match BATCH_ID ({BATCH_ID})."
        )

    print("GATE 2 | Quality records by layer:", layer_counts)
    print("        Non-PASSED records:", non_passed_records)

# COMMAND ----------

# DBTITLE 1,Final decision — SUCCESS/FAILED/setup-failure paths
# ============================================================
# FINAL DECISION
# ============================================================

# ------------------------------------------------------------
# CASE 1 | SETUP FAILED BEFORE CREATING THE PARENT RUN
# ------------------------------------------------------------
# No parent run record exists (setup never ran, failed before
# start_pipeline_run, or its values never arrived). There is
# nothing legitimate to finalize: no SUCCESS and no FAILED
# record is written, and none is fabricated. Fail clearly.

if not PARENT_RUN_EXISTS:

    setup_state = task_states.get("pipeline_setup", "UNKNOWN")

    error_summary = (
        "PIPELINE SETUP FAILED: no parent run record exists for "
        f"'{PIPELINE_RUN_ID}'. Setup finished with state "
        f"'{setup_state}' before creating the parent run; no "
        "run outcome is recorded and none is fabricated. "
        f"Unresolved parameters: {unresolved_parameters}. "
        f"Observed task states: {task_states}."
    )

    print(error_summary)
    raise RuntimeError(error_summary)

# ------------------------------------------------------------
# CASE 2 | UPSTREAM FAILURE, SKIPPED TASK OR MISSED GATE
# ------------------------------------------------------------
# The parent run is real, so it is finalized FAILED with a
# useful error summary. The finalizer task then fails as well
# so the job run itself reflects the failure — never a silent
# SUCCESS for a partially executed pipeline.

all_problems = task_problems + verification_problems

if all_problems:

    error_summary = (
        "PIPELINE FINALIZED AS FAILED — "
        + " | ".join(str(problem) for problem in all_problems)
    )

    print(error_summary)

    finish_pipeline_run(
        run_id=PIPELINE_RUN_ID,
        started_at=run_record["started_at"],
        status="FAILED",
        error=error_summary
    )

    raise RuntimeError(error_summary)

# ------------------------------------------------------------
# CASE 3 | FULL SUCCESS — EVERY TASK AND GATE PASSED
# ------------------------------------------------------------

PIPELINE_DURATION_SECONDS = finish_pipeline_run(
    run_id=PIPELINE_RUN_ID,
    started_at=run_record["started_at"],
    status="SUCCESS"
)

print("=" * 65)
print("PIPELINE FINALIZED: SUCCESS")
print("Pipeline Run ID :", PIPELINE_RUN_ID)
print("Batch ID        :", BATCH_ID)
print("Reporting Date  :", AS_OF_DATE)
print("Run Mode        :", RUN_MODE)
print("Duration (sec)  :", PIPELINE_DURATION_SECONDS)
print("Quality records : 44 SILVER + 41 GOLD, all PASSED")
print("=" * 65)