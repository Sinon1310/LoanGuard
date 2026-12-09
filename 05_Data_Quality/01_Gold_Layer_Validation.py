# Databricks notebook source
# DBTITLE 1,Cell 1 — Gold validation configuration

from pyspark.sql import functions as F
from pyspark.sql import Window
from datetime import date

# -----------------------------------------
# LOANGUARD - GOLD DATA QUALITY FRAMEWORK
# -----------------------------------------

CATALOG = "workspace"
GOLD_SCHEMA = "gold"
AUDIT_SCHEMA = "audit"

# -----------------------------------------
# PIPELINE RUN CONTEXT (WIDGETS)
# -----------------------------------------

# PIPELINE_RUN_ID must reference a run already recorded in
# {CATALOG}.{AUDIT_SCHEMA}.pipeline_run_audit whose batch_id
# matches BATCH_ID. record_check_result() enforces both.

# Snapshot of already-supplied values (job/notebook parameters
# or pre-set widgets), captured before defaults are materialized
# — same idempotent pattern as the Production Run Configuration
# notebook (Cell 1). Existing widget values are never overridden.
supplied_parameters = dbutils.widgets.getAll()

default_parameters = {
    "PIPELINE_RUN_ID": "LG_20261127_141223_899932",
    "BATCH_ID": "20261104_055641",
    "AS_OF_DATE": "2026-11-02"
}

for parameter, default_value in default_parameters.items():
    if parameter not in supplied_parameters:
        dbutils.widgets.text(
            parameter,
            default_value,
            parameter.replace("_", " ").title()
        )

PIPELINE_RUN_ID = dbutils.widgets.get("PIPELINE_RUN_ID").strip()
BATCH_ID = dbutils.widgets.get("BATCH_ID").strip()
AS_OF_DATE = dbutils.widgets.get("AS_OF_DATE").strip()

assert PIPELINE_RUN_ID, "PIPELINE_RUN_ID must not be empty."
assert BATCH_ID, "BATCH_ID must not be empty."
assert AS_OF_DATE, "AS_OF_DATE must not be empty."

GOLD_TABLES = [
    "dim_customer",
    "dim_loan",
    "dim_date",
    "fact_repayment",
    "fact_emi_delinquency",
    "fact_collection_activity",
    "fact_loan_performance",
    "gold_portfolio_summary",
    "gold_delinquency_summary",
    "gold_monthly_repayment_summary",
    "gold_collection_activity_summary",
    "gold_collection_risk_summary"
]

print("LoanGuard Gold Validation Framework")
print("------------------------------------")
print("Catalog:", CATALOG)
print("Schema:", GOLD_SCHEMA)
print("Batch ID:", BATCH_ID)
print("Reporting Date:", AS_OF_DATE)
print("Pipeline Run ID:", PIPELINE_RUN_ID)
print("Audit Schema:", AUDIT_SCHEMA)
print("Expected Gold Tables:", len(GOLD_TABLES))


# COMMAND ----------

# DBTITLE 1,Cell 2 — %run shared DQ framework
# MAGIC %run /Users/sinonrodrigues1310@gmail.com/LoanGuard/09_Production_Hardening/02_Shared_DQ_Framework

# COMMAND ----------

# DBTITLE 1,Cell 3 — Duplicate-record guard
# ------------------------------------------------------------
# DUPLICATE-RECORD GUARD
# ------------------------------------------------------------
# record_check_result() appends unconditionally. This guard
# prevents a re-execution from writing a second copy of the 41
# checks against the same parent run. If any quality records
# already exist for PIPELINE_RUN_ID, refuse to proceed; use a
# fresh parent run for a new validation execution.

existing_quality_records = (
    spark.table(QUALITY_AUDIT_TABLE)
    .filter((F.col("pipeline_run_id") == PIPELINE_RUN_ID) & (F.col("layer") == "GOLD"))
    .count()
)

if existing_quality_records > 0:
    raise RuntimeError(
        f"{existing_quality_records} quality records already exist "
        f"for run {PIPELINE_RUN_ID}. Refusing to duplicate them. "
        f"Start a new parent run before re-recording."
    )

print(
    f"Duplicate-record guard passed: no existing quality records "
    f"for run {PIPELINE_RUN_ID}"
)

# COMMAND ----------

# DBTITLE 1,Table inventory validation + audit recording

inventory_results = []

for table_name in GOLD_TABLES:

    full_table_name = f"{CATALOG}.{GOLD_SCHEMA}.{table_name}"

    try:
        table_df = spark.table(full_table_name)

        inventory_results.append({
            "table_name": table_name,
            "table_exists": True,
            "row_count": table_df.count(),
            "status": "AVAILABLE"
        })

    except Exception as e:
        inventory_results.append({
            "table_name": table_name,
            "table_exists": False,
            "row_count": None,
            "status": "MISSING"
        })

inventory_df = spark.createDataFrame(inventory_results)

display(
    inventory_df.orderBy("table_name")
)

# --- CENTRALIZED QUALITY AUDIT: TABLE INVENTORY (12 checks, CRITICAL) ---
for result in inventory_results:
    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="GOLD",
        step_name="GOLD_VALIDATION",
        table_name=result["table_name"],
        check_name="Gold table inventory",
        check_category="Table Inventory",
        expected_value="AVAILABLE",
        actual_value=result["status"],
        failed_records=1 if result["status"] == "MISSING" else 0,
        status="PASSED" if result["status"] == "AVAILABLE" else "FAILED",
        severity="CRITICAL"
    )

available_tables = sum(
    1 for row in inventory_results
    if row["table_exists"]
)

missing_tables = len(GOLD_TABLES) - available_tables

print("------------------------------------")
print("EXPECTED TABLES:", len(GOLD_TABLES))
print("AVAILABLE TABLES:", available_tables)
print("MISSING TABLES:", missing_tables)

assert missing_tables == 0, "Gold table inventory validation failed"

print("\nGOLD TABLE INVENTORY VALIDATION PASSED")


# COMMAND ----------

# MAGIC %md
# MAGIC UNIQUENESS AND GRAIN
# MAGIC

# COMMAND ----------

# DBTITLE 1,Primary key validation + audit recording

# -----------------------------------------
# PRIMARY KEY UNIQUENESS AND NULL VALIDATION
# -----------------------------------------

PRIMARY_KEY_CHECKS = {
    "dim_customer": "customer_id",
    "dim_loan": "loan_id",
    "dim_date": "date_key",
    "fact_repayment": "payment_id",
    "fact_emi_delinquency": "emi_id",
    "fact_collection_activity": "collection_id",
    "fact_loan_performance": "loan_id"
}

key_validation_results = []

for table_name, key_column in PRIMARY_KEY_CHECKS.items():

    full_table_name = f"{CATALOG}.{GOLD_SCHEMA}.{table_name}"
    df = spark.table(full_table_name)

    total_rows = df.count()

    null_keys = df.filter(
        F.col(key_column).isNull()
    ).count()

    distinct_keys = df.select(
        key_column
    ).distinct().count()

    duplicate_keys = total_rows - null_keys - distinct_keys

    status = (
        "PASSED"
        if null_keys == 0 and duplicate_keys == 0
        else "FAILED"
    )

    key_validation_results.append((
        table_name,
        key_column,
        total_rows,
        distinct_keys,
        null_keys,
        duplicate_keys,
        status
    ))

key_validation_df = spark.createDataFrame(
    key_validation_results,
    [
        "table_name",
        "primary_key",
        "total_rows",
        "distinct_keys",
        "null_keys",
        "duplicate_keys",
        "status"
    ]
)

display(key_validation_df)

# --- CENTRALIZED QUALITY AUDIT: PRIMARY KEY (7 checks, CRITICAL) ---
for (
    pk_table,
    primary_key,
    pk_total_rows,
    pk_distinct_keys,
    pk_null_keys,
    pk_duplicate_keys,
    pk_status
) in key_validation_results:
    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="GOLD",
        step_name="GOLD_VALIDATION",
        table_name=pk_table,
        check_name=f"Primary key uniqueness and nulls ({primary_key})",
        check_category="Primary Key Validation",
        expected_value="null_keys=0, duplicate_keys=0",
        actual_value=(
            f"null_keys={pk_null_keys}, "
            f"duplicate_keys={pk_duplicate_keys} "
            f"(total_rows={pk_total_rows}, "
            f"distinct_keys={pk_distinct_keys})"
        ),
        failed_records=pk_null_keys + pk_duplicate_keys,
        status=pk_status,
        severity="CRITICAL"
    )

failed_checks = key_validation_df.filter(
    F.col("status") == "FAILED"
).count()

assert failed_checks == 0, "Primary key validation failed"

print("PRIMARY KEY AND UNIQUENESS VALIDATION PASSED")


# COMMAND ----------

# DBTITLE 1,Foreign key validation + audit recording

# -----------------------------------------
# GOLD FOREIGN KEY INTEGRITY VALIDATION
# -----------------------------------------

dim_customer = spark.table("workspace.gold.dim_customer")
dim_loan = spark.table("workspace.gold.dim_loan")
dim_date = spark.table("workspace.gold.dim_date")

fact_repayment = spark.table("workspace.gold.fact_repayment")
fact_emi = spark.table("workspace.gold.fact_emi_delinquency")
fact_collection = spark.table("workspace.gold.fact_collection_activity")
fact_performance = spark.table("workspace.gold.fact_loan_performance")

fk_checks = [
    (
        "dim_loan -> dim_customer",
        dim_loan,
        dim_customer,
        "customer_id"
    ),
    (
        "fact_repayment -> dim_loan",
        fact_repayment,
        dim_loan,
        "loan_id"
    ),
    (
        "fact_repayment -> dim_customer",
        fact_repayment,
        dim_customer,
        "customer_id"
    ),
    (
        "fact_repayment -> dim_date",
        fact_repayment.filter(F.col("date_key").isNotNull()),
        dim_date,
        "date_key"
    ),
    (
        "fact_emi_delinquency -> dim_loan",
        fact_emi,
        dim_loan,
        "loan_id"
    ),
    (
        "fact_collection_activity -> dim_loan",
        fact_collection,
        dim_loan,
        "loan_id"
    ),
    (
        "fact_collection_activity -> dim_customer",
        fact_collection,
        dim_customer,
        "customer_id"
    ),
    (
        "fact_collection_activity -> dim_date",
        fact_collection,
        dim_date,
        "date_key"
    ),
    (
        "fact_loan_performance -> dim_loan",
        fact_performance,
        dim_loan,
        "loan_id"
    )
]

fk_results = []

for relationship, child_df, parent_df, key in fk_checks:

    parent_keys = parent_df.select(key).distinct()

    orphan_count = (
        child_df
        .filter(F.col(key).isNotNull())
        .join(parent_keys, on=key, how="left_anti")
        .count()
    )

    fk_results.append((
        relationship,
        key,
        orphan_count,
        "PASSED" if orphan_count == 0 else "FAILED"
    ))

fk_validation_df = spark.createDataFrame(
    fk_results,
    [
        "relationship",
        "join_key",
        "orphan_records",
        "status"
    ]
)

display(fk_validation_df)

# --- CENTRALIZED QUALITY AUDIT: FOREIGN KEY (9 checks, CRITICAL) ---
for fk_relationship, fk_join_key, fk_orphan_count, fk_status in fk_results:
    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="GOLD",
        step_name="GOLD_VALIDATION",
        table_name=fk_relationship,
        check_name=f"Foreign key integrity ({fk_join_key})",
        check_category="Foreign Key Validation",
        expected_value="orphan_records=0",
        actual_value=f"orphan_records={fk_orphan_count}",
        failed_records=fk_orphan_count,
        status=fk_status,
        severity="CRITICAL"
    )

failed_fk = fk_validation_df.filter(
    F.col("status") == "FAILED"
).count()

assert failed_fk == 0, "Foreign key integrity validation failed"

print("GOLD FOREIGN KEY VALIDATION PASSED")


# COMMAND ----------

# DBTITLE 1,Financial reconciliation + audit recording

# -----------------------------------------
# GOLD FINANCIAL RECONCILIATION
# -----------------------------------------

fact_repayment = spark.table(
    "workspace.gold.fact_repayment"
)

fact_emi = spark.table(
    "workspace.gold.fact_emi_delinquency"
)

fact_loan_performance = spark.table(
    "workspace.gold.fact_loan_performance"
)

portfolio = spark.table(
    "workspace.gold.gold_portfolio_summary"
).first()

# Source fact aggregations
repayment_cash = fact_repayment.agg(
    F.sum("successful_payment_amount").alias("value")
).first()["value"] or 0

emi_metrics = fact_emi.agg(
    F.count("*").alias("emi_count"),
    F.sum("total_successful_paid").alias("paid"),
    F.sum("outstanding_amount").alias("outstanding")
).first()

loan_metrics = fact_loan_performance.agg(
    F.sum("total_emi_paid").alias("paid"),
    F.sum("total_emi_outstanding").alias("outstanding")
).first()

# Comparisons against portfolio summary
reconciliation_checks = [
    (
        "Successful cash received",
        float(repayment_cash),
        float(portfolio["total_cash_received"])
    ),
    (
        "EMI amount paid",
        float(emi_metrics["paid"]),
        float(portfolio["total_emi_paid"])
    ),
    (
        "EMI outstanding",
        float(emi_metrics["outstanding"]),
        float(portfolio["total_emi_outstanding"])
    ),
    (
        "Loan-level EMI paid",
        float(loan_metrics["paid"]),
        float(portfolio["total_emi_paid"])
    ),
    (
        "Loan-level EMI outstanding",
        float(loan_metrics["outstanding"]),
        float(portfolio["total_emi_outstanding"])
    ),
    (
        "Scheduled EMI count",
        float(emi_metrics["emi_count"]),
        float(portfolio["total_scheduled_emis"])
    )
]

reconciliation_results = []

for metric, source_value, gold_value in reconciliation_checks:

    difference = abs(source_value - gold_value)

    status = (
        "PASSED"
        if difference < 0.01
        else "FAILED"
    )

    reconciliation_results.append((
        metric,
        source_value,
        gold_value,
        difference,
        status
    ))

reconciliation_df = spark.createDataFrame(
    reconciliation_results,
    [
        "metric",
        "source_value",
        "portfolio_value",
        "difference",
        "status"
    ]
)

display(reconciliation_df)

# --- CENTRALIZED QUALITY AUDIT: FINANCIAL RECONCILIATION (6 checks, WARNING) ---
for (
    recon_metric,
    recon_source_value,
    recon_portfolio_value,
    recon_difference,
    recon_status
) in reconciliation_results:
    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="GOLD",
        step_name="GOLD_VALIDATION",
        table_name="gold_portfolio_summary",
        check_name=f"Financial reconciliation: {recon_metric}",
        check_category="Financial Reconciliation",
        expected_value=f"portfolio_value={recon_portfolio_value}",
        actual_value=(
            f"source_value={recon_source_value}, "
            f"difference={recon_difference}"
        ),
        failed_records=None,
        status=recon_status,
        severity="WARNING"
    )

failed_reconciliations = reconciliation_df.filter(
    F.col("status") == "FAILED"
).count()

assert failed_reconciliations == 0, (
    "Gold financial reconciliation failed"
)

print("GOLD FINANCIAL RECONCILIATION PASSED")


# COMMAND ----------

# DBTITLE 1,Reporting date validation + audit recording

# -----------------------------------------
# REPORTING DATE AND BATCH CONSISTENCY
# -----------------------------------------

SNAPSHOT_TABLES = [
    "fact_emi_delinquency",
    "fact_loan_performance",
    "gold_portfolio_summary",
    "gold_delinquency_summary",
    "gold_collection_activity_summary",
    "gold_collection_risk_summary"
]

snapshot_results = []

for table_name in SNAPSHOT_TABLES:

    full_name = f"{CATALOG}.{GOLD_SCHEMA}.{table_name}"
    df = spark.table(full_name)

    dates = [
        row["as_of_date"]
        for row in df.select("as_of_date").distinct().collect()
    ]

    expected_date = AS_OF_DATE
    actual_dates = sorted(str(d) for d in dates if d is not None)

    status = (
        "PASSED"
        if actual_dates == [expected_date]
        else "FAILED"
    )

    snapshot_results.append((
        table_name,
        ", ".join(actual_dates),
        expected_date,
        status
    ))

snapshot_df = spark.createDataFrame(
    snapshot_results,
    ["table_name", "actual_dates", "expected_date", "status"]
)

display(snapshot_df)

# --- CENTRALIZED QUALITY AUDIT: REPORTING DATE (6 checks, WARNING) ---
for (
    snap_table,
    snap_actual_dates,
    snap_expected_date,
    snap_status
) in snapshot_results:
    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="GOLD",
        step_name="GOLD_VALIDATION",
        table_name=snap_table,
        check_name="Reporting date consistency",
        check_category="Reporting Date Validation",
        expected_value=snap_expected_date,
        actual_value=snap_actual_dates,
        failed_records=None,
        status=snap_status,
        severity="WARNING"
    )

failed_snapshots = snapshot_df.filter(
    F.col("status") == "FAILED"
).count()

assert failed_snapshots == 0, (
    "Reporting date consistency validation failed"
)

print("REPORTING DATE CONSISTENCY PASSED")


# COMMAND ----------


# -----------------------------------------
# GOLD TABLE LINEAGE AND METADATA INSPECTION
# -----------------------------------------

LINEAGE_TABLES = [
    "dim_customer",
    "dim_loan",
    "fact_repayment",
    "fact_emi_delinquency",
    "fact_collection_activity",
    "fact_loan_performance",
    "gold_portfolio_summary",
    "gold_delinquency_summary",
    "gold_monthly_repayment_summary",
    "gold_collection_activity_summary",
    "gold_collection_risk_summary"
]

metadata_results = []

for table_name in LINEAGE_TABLES:

    full_name = f"{CATALOG}.{GOLD_SCHEMA}.{table_name}"
    df = spark.table(full_name)

    columns = df.columns

    metadata_results.append((
        table_name,
        "_batch_id" in columns,
        "as_of_date" in columns,
        "gold_created_at" in columns
    ))

metadata_df = spark.createDataFrame(
    metadata_results,
    [
        "table_name",
        "has_batch_id",
        "has_as_of_date",
        "has_gold_created_at"
    ]
)

display(metadata_df.orderBy("table_name"))


# COMMAND ----------

# DBTITLE 1,Available batch lineage validation + audit recording

# -----------------------------------------
# AVAILABLE GOLD BATCH LINEAGE VALIDATION
# -----------------------------------------

lineage_table = spark.table(
    "workspace.gold.fact_emi_delinquency"
)

batch_summary = (
    lineage_table
    .groupBy("_batch_id")
    .agg(
        F.count("*").alias("record_count")
    )
    .orderBy("_batch_id")
)

display(batch_summary)

actual_batches = [
    row["_batch_id"]
    for row in batch_summary.collect()
]

# --- CENTRALIZED QUALITY AUDIT: AVAILABLE BATCH LINEAGE (1 computed check, CRITICAL) ---
lineage_status = "PASSED" if actual_batches == [BATCH_ID] else "FAILED"

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="GOLD",
    step_name="GOLD_VALIDATION",
    table_name="fact_emi_delinquency",
    check_name="Available batch lineage",
    check_category="Available Batch Lineage",
    expected_value=BATCH_ID,
    actual_value=", ".join(actual_batches),
    failed_records=0 if lineage_status == "PASSED" else 1,
    status=lineage_status,
    severity="CRITICAL"
)

print("Expected batch:", BATCH_ID)
print("Actual batches:", actual_batches)

assert actual_batches == [BATCH_ID], (
    "Unexpected or multiple batches found in fact_emi_delinquency"
)

print("\nAVAILABLE GOLD BATCH LINEAGE VALIDATION PASSED")


# COMMAND ----------


# -----------------------------------------
# LOANGUARD - CONSOLIDATED GOLD QUALITY REPORT
# -----------------------------------------

quality_categories = []

def add_quality_category(category, results, status_index):
    total = len(results)
    passed = sum(
        1 for result in results
        if result[status_index] == "PASSED"
    )
    failed = total - passed

    quality_categories.append((
        category,
        total,
        passed,
        failed,
        "PASSED" if failed == 0 else "FAILED"
    ))


# 1. Table inventory
inventory_passed = sum(
    1 for result in inventory_results
    if result["status"] == "AVAILABLE"
)

quality_categories.append((
    "Table Inventory",
    len(inventory_results),
    inventory_passed,
    len(inventory_results) - inventory_passed,
    "PASSED" if inventory_passed == len(inventory_results) else "FAILED"
))


# 2. Primary key validation
add_quality_category(
    "Primary Key Validation",
    key_validation_results,
    6
)


# 3. Foreign key validation
add_quality_category(
    "Foreign Key Validation",
    fk_results,
    3
)


# 4. Financial reconciliation
add_quality_category(
    "Financial Reconciliation",
    reconciliation_results,
    4
)


# 5. Reporting date validation
add_quality_category(
    "Reporting Date Validation",
    snapshot_results,
    3
)


# 6. Available batch lineage
lineage_passed = actual_batches == [BATCH_ID]

quality_categories.append((
    "Available Batch Lineage",
    1,
    1 if lineage_passed else 0,
    0 if lineage_passed else 1,
    "PASSED" if lineage_passed else "FAILED"
))


# Create consolidated report
quality_report = spark.createDataFrame(
    quality_categories,
    [
        "validation_category",
        "total_checks",
        "passed_checks",
        "failed_checks",
        "overall_status"
    ]
)

display(quality_report)


# Overall quality gate
total_checks = sum(row[1] for row in quality_categories)
total_passed = sum(row[2] for row in quality_categories)
total_failed = sum(row[3] for row in quality_categories)

print("\n========================================")
print("LOANGUARD - GOLD QUALITY GATE")
print("========================================")
print("Reporting Date:", AS_OF_DATE)
print("Source Batch:", BATCH_ID)
print("Total Checks:", total_checks)
print("Passed Checks:", total_passed)
print("Failed Checks:", total_failed)
print("========================================")

assert total_failed == 0, "GOLD QUALITY GATE FAILED"

print("GOLD QUALITY GATE: PASSED")


# COMMAND ----------

