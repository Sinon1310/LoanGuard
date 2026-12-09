# Databricks notebook source
# DBTITLE 1,Silver pipeline header (self-contained imports/config)
# ------------------------------------------------------------
# SILVER PIPELINE HEADER (self-contained for the current
# production generation). Defines the imports and constants
# the current generation (parameters cell onward) requires,
# without executing any legacy cell above this point.
# ------------------------------------------------------------

from pyspark.sql import functions as F
from datetime import date, datetime

CATALOG = "workspace"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
AUDIT_SCHEMA = "audit"

# ------------------------------------------------------------
# REPORTING DATE (WIDGET, DATE-TYPED)
# ------------------------------------------------------------
# Idempotent widget pattern (same as the parameters cell): a
# value supplied by a job or a prior execution is never
# overridden; the default is only materialized when the
# widget does not exist yet.

if "AS_OF_DATE" not in dbutils.widgets.getAll():
    dbutils.widgets.text(
        "AS_OF_DATE",
        "2026-11-02",
        "As Of Date"
    )

try:
    AS_OF_DATE = datetime.strptime(
        dbutils.widgets.get("AS_OF_DATE").strip(),
        "%Y-%m-%d"
    ).date()
except ValueError:
    raise ValueError(
        "AS_OF_DATE must be a valid date in YYYY-MM-DD format."
    )

print("LoanGuard Silver Pipeline — header initialized")
print("Catalog:", CATALOG)
print("Reporting date:", AS_OF_DATE)

# COMMAND ----------

# DBTITLE 1,Cell 44 — Silver pipeline parameters (widgets)
# ------------------------------------------------------------
# SILVER PIPELINE PARAMETERS (idempotent widget pattern)
# ------------------------------------------------------------
# Same pattern as the Gold validation notebook and the
# Production Run Configuration: widget values supplied by a
# job or a prior execution are never overridden; defaults are
# only materialized when the widget does not exist yet.
#
# PIPELINE_RUN_ID must reference a run already recorded in
# workspace.audit.pipeline_run_audit whose batch_id matches
# BATCH_ID. record_check_result() enforces both.

supplied_parameters = dbutils.widgets.getAll()

default_parameters = {
    "PIPELINE_RUN_ID": "LG_20261130_074947_578133",
    "BATCH_ID": "20261104_055641"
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

assert PIPELINE_RUN_ID, "PIPELINE_RUN_ID must not be empty."
assert BATCH_ID, "BATCH_ID must not be empty."

print("LoanGuard Silver Pipeline")
print("Pipeline Run ID:", PIPELINE_RUN_ID)
print("Source batch:", BATCH_ID)

# COMMAND ----------

# DBTITLE 1,%run shared DQ framework
# MAGIC %run /Users/sinonrodrigues1310@gmail.com/LoanGuard/09_Production_Hardening/02_Shared_DQ_Framework

# COMMAND ----------

# DBTITLE 1,Duplicate-record guard (SILVER)
# ------------------------------------------------------------
# DUPLICATE-RECORD GUARD
# ------------------------------------------------------------
# record_check_result() appends unconditionally. This guard
# prevents a re-execution from writing a second copy of the 44
# Silver checks against the same parent run. If any quality
# records already exist for PIPELINE_RUN_ID, refuse to proceed;
# use a fresh parent run for a new validation execution.

existing_quality_records = (
    spark.table(QUALITY_AUDIT_TABLE)
    .filter((F.col("pipeline_run_id") == PIPELINE_RUN_ID) & (F.col("layer") == "SILVER"))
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

# MAGIC %md
# MAGIC verify the source

# COMMAND ----------

# DBTITLE 1,Cell 46 — Bronze source batch verification + audit recording
# Expected Bronze source batch for this run — sourced from the
# BATCH_ID widget so a new pipeline batch does not require
# editing this cell (the check semantics are unchanged: every
# Bronze source table must be stamped exclusively with the
# batch this Silver run processes).
expected_batch = BATCH_ID

tables = [
    "bronze_customers",
    "bronze_loan_applications",
    "bronze_loan_accounts",
    "bronze_emi_schedule",
    "bronze_loan_repayments",
    "bronze_collections"
]

for table in tables:
    df = spark.table(f"workspace.bronze.{table}")

    batches = [
        r["_batch_id"]
        for r in df.select("_batch_id").distinct().collect()
    ]

    # --- CENTRALIZED QUALITY AUDIT: SOURCE BATCH (CRITICAL) ---
    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="SILVER",
        step_name="SILVER_VALIDATION",
        table_name=table,
        check_name="Bronze source batch consistency",
        check_category="Batch Consistency",
        expected_value=expected_batch,
        actual_value=", ".join(batches),
        failed_records=0 if batches == [expected_batch] else len(batches),
        status="PASSED" if batches == [expected_batch] else "FAILED",
        severity="CRITICAL"
    )

    assert batches == [expected_batch], (
        f"Batch mismatch in {table}: {batches}"
    )

print("ALL BRONZE SOURCES VERIFIED")

# COMMAND ----------

bronze_customers = spark.table("workspace.bronze.bronze_customers")

silver_customers = (
    bronze_customers
    .filter(F.col("_batch_id") == BATCH_ID)
    .withColumn("customer_id", F.trim(F.col("customer_id")))
    .withColumn("customer_name", F.trim(F.col("customer_name")))
    .withColumn("city", F.upper(F.trim(F.col("city"))))
    .withColumn("employment_type", F.upper(F.trim(F.col("employment_type"))))
    .withColumn("date_of_birth", F.to_date("date_of_birth", "yyyy-MM-dd"))
    .withColumn("customer_since", F.to_date("customer_since", "yyyy-MM-dd"))
    .withColumn("annual_income", F.expr("try_cast(annual_income AS DECIMAL(15,2))"))
    .withColumn("_silver_processed_at", F.current_timestamp())
)

print("Bronze customer rows:", bronze_customers.filter(F.col("_batch_id") == BATCH_ID).count())
print("Transformed customer rows:", silver_customers.count())

# COMMAND ----------

# DBTITLE 1,Cell 48 — Customer validation + audit recording
customer_valid_condition = (
    F.col("customer_id").isNotNull() &
    (F.col("customer_id") != "") &
    F.col("customer_name").isNotNull() &
    (F.col("customer_name") != "") &
    F.col("date_of_birth").isNotNull() &
    (F.col("date_of_birth") <= F.lit(AS_OF_DATE)) &
    F.col("customer_since").isNotNull() &
    (F.col("customer_since") <= F.lit(AS_OF_DATE)) &
    F.col("annual_income").isNotNull() &
    (F.col("annual_income") > 0) &
    F.col("employment_type").isin("SALARIED", "SELF_EMPLOYED", "BUSINESS")
)

valid_customers = silver_customers.filter(customer_valid_condition)
invalid_customers = silver_customers.filter(~customer_valid_condition)

duplicate_customer_ids = (
    valid_customers
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
)

valid_customers_count = valid_customers.count()
invalid_customers_count = invalid_customers.count()
duplicate_customer_ids_count = duplicate_customer_ids.count()

print("Valid customers:", valid_customers_count)
print("Invalid customers:", invalid_customers_count)
print("Duplicate customer IDs:", duplicate_customer_ids_count)

# --- CENTRALIZED QUALITY AUDIT: CUSTOMERS VALIDITY + UNIQUENESS (CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_customers",
    check_name="Customer record validity (composite)",
    check_category="Record Validity",
    expected_value="invalid_records=0",
    actual_value=f"invalid_records={invalid_customers_count}",
    failed_records=invalid_customers_count,
    status="PASSED" if invalid_customers_count == 0 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_customers",
    check_name="Duplicate customer IDs",
    check_category="Uniqueness",
    expected_value="duplicate_keys=0",
    actual_value=f"duplicate_keys={duplicate_customer_ids_count}",
    failed_records=duplicate_customer_ids_count,
    status="PASSED" if duplicate_customer_ids_count == 0 else "FAILED",
    severity="CRITICAL"
)

# COMMAND ----------

# DBTITLE 1,Cell 49 — Customer write-back validation + audit recording
silver_table = "workspace.silver.silver_customers"

(
    valid_customers
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(silver_table)
)

silver_customers_check = spark.table(silver_table)

print("Silver table:", silver_table)
persisted_count = silver_customers_check.count()
persisted_batches = [
    r["_batch_id"]
    for r in silver_customers_check.select("_batch_id").distinct().collect()
]

print("Persisted rows:", persisted_count)
print("Batch IDs:", persisted_batches)

# --- CENTRALIZED QUALITY AUDIT: CUSTOMERS WRITE-BACK (2 checks, CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_customers",
    check_name="Write-back row count",
    check_category="Completeness",
    expected_value="persisted_rows=200",
    actual_value=f"persisted_rows={persisted_count}",
    failed_records=abs(200 - persisted_count),
    status="PASSED" if persisted_count == 200 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_customers",
    check_name="Write-back batch purity",
    check_category="Batch Consistency",
    expected_value=BATCH_ID,
    actual_value=", ".join(persisted_batches),
    failed_records=0 if persisted_batches == [BATCH_ID] else len(persisted_batches),
    status="PASSED" if persisted_batches == [BATCH_ID] else "FAILED",
    severity="CRITICAL"
)

assert silver_customers_check.count() == 200
assert all(
    r["_batch_id"] == BATCH_ID
    for r in silver_customers_check.select("_batch_id").distinct().collect()
)

print("SILVER CUSTOMERS WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC **_loan applications_**

# COMMAND ----------

bronze_applications = spark.table(
    "workspace.bronze.bronze_loan_applications"
)

silver_applications = (
    bronze_applications
    .filter(F.col("_batch_id") == BATCH_ID)
    .withColumn("application_id", F.trim(F.col("application_id")))
    .withColumn("customer_id", F.trim(F.col("customer_id")))
    .withColumn("loan_type", F.upper(F.trim(F.col("loan_type"))))
    .withColumn("approval_status", F.upper(F.trim(F.col("approval_status"))))
    .withColumn(
        "requested_amount",
        F.expr("try_cast(requested_amount AS DECIMAL(15,2))")
    )
    .withColumn(
        "approved_amount",
        F.expr("try_cast(approved_amount AS DECIMAL(15,2))")
    )
    .withColumn(
        "application_date",
        F.to_date("application_date", "yyyy-MM-dd")
    )
    .withColumn("_silver_processed_at", F.current_timestamp())
)

print("Bronze application rows:", bronze_applications.filter(
    F.col("_batch_id") == BATCH_ID
).count())

print("Transformed application rows:", silver_applications.count())

# COMMAND ----------

# DBTITLE 1,Cell 52 — Loan application validation + audit recording
application_valid_condition = (
    F.col("application_id").isNotNull() &
    (F.col("application_id") != "") &
    F.col("customer_id").isNotNull() &
    (F.col("customer_id") != "") &
    F.col("requested_amount").isNotNull() &
    (F.col("requested_amount") > 0) &
    F.col("approved_amount").isNotNull() &
    (F.col("approved_amount") >= 0) &
    (F.col("approved_amount") <= F.col("requested_amount")) &
    F.col("application_date").isNotNull() &
    (F.col("application_date") <= F.lit(AS_OF_DATE)) &
    F.col("approval_status").isin("APPROVED", "REJECTED", "PENDING") &
    F.col("loan_type").isin("PERSONAL", "HOME", "VEHICLE")
)

customer_reference = (
    spark.table("workspace.silver.silver_customers")
    .select("customer_id")
    .distinct()
    .withColumn("_customer_exists", F.lit(True))
)

applications_checked = (
    silver_applications
    .join(customer_reference, on="customer_id", how="left")
)

application_valid_condition = (
    application_valid_condition &
    F.col("_customer_exists").isNotNull()
)

valid_applications = applications_checked.filter(
    application_valid_condition
)

invalid_applications = applications_checked.filter(
    ~application_valid_condition
)

duplicate_application_ids = (
    valid_applications
    .groupBy("application_id")
    .count()
    .filter(F.col("count") > 1)
)

valid_applications_count = valid_applications.count()
invalid_applications_count = invalid_applications.count()
duplicate_application_ids_count = duplicate_application_ids.count()

print("Valid applications:", valid_applications_count)
print("Invalid applications:", invalid_applications_count)
print("Duplicate application IDs:", duplicate_application_ids_count)

# --- CENTRALIZED QUALITY AUDIT: APPLICATIONS VALIDITY + UNIQUENESS (CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_applications",
    check_name="Loan application record validity (composite)",
    check_category="Record Validity",
    expected_value="invalid_records=0",
    actual_value=f"invalid_records={invalid_applications_count}",
    failed_records=invalid_applications_count,
    status="PASSED" if invalid_applications_count == 0 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_applications",
    check_name="Duplicate application IDs",
    check_category="Uniqueness",
    expected_value="duplicate_keys=0",
    actual_value=f"duplicate_keys={duplicate_application_ids_count}",
    failed_records=duplicate_application_ids_count,
    status="PASSED" if duplicate_application_ids_count == 0 else "FAILED",
    severity="CRITICAL"
)

valid_applications.groupBy("approval_status").count().orderBy(
    "approval_status"
).show()

# COMMAND ----------

# DBTITLE 1,Cell 53 — Application write-back validation + audit recording
silver_table = "workspace.silver.silver_loan_applications"

(
    valid_applications
    .drop("_customer_exists")
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(silver_table)
)

silver_applications_check = spark.table(silver_table)

persisted_count = silver_applications_check.count()

print("Silver table:", silver_table)
print("Persisted rows:", persisted_count)

# --- CENTRALIZED QUALITY AUDIT: APPLICATIONS WRITE-BACK (2 checks, CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_applications",
    check_name="Write-back row count",
    check_category="Completeness",
    expected_value="persisted_rows=260",
    actual_value=f"persisted_rows={persisted_count}",
    failed_records=abs(260 - persisted_count),
    status="PASSED" if persisted_count == 260 else "FAILED",
    severity="CRITICAL"
)

wrong_batch_rows = silver_applications_check.filter(
    F.col("_batch_id") != BATCH_ID
).count()

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_applications",
    check_name="Write-back batch purity",
    check_category="Batch Consistency",
    expected_value="wrong_batch_rows=0",
    actual_value=f"wrong_batch_rows={wrong_batch_rows}",
    failed_records=wrong_batch_rows,
    status="PASSED" if wrong_batch_rows == 0 else "FAILED",
    severity="CRITICAL"
)

assert persisted_count == 260

assert silver_applications_check.filter(
    F.col("_batch_id") != BATCH_ID
).count() == 0

print("SILVER APPLICATIONS WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

bronze_loan_accounts = spark.table(
    "workspace.bronze.bronze_loan_accounts"
)

silver_loan_accounts = (
    bronze_loan_accounts
    .filter(F.col("_batch_id") == BATCH_ID)
    .withColumn("loan_id", F.trim(F.col("loan_id")))
    .withColumn("application_id", F.trim(F.col("application_id")))
    .withColumn("customer_id", F.trim(F.col("customer_id")))
    .withColumn("loan_type", F.upper(F.trim(F.col("loan_type"))))
    .withColumn(
        "principal_amount",
        F.expr("try_cast(principal_amount AS DECIMAL(15,2))")
    )
    .withColumn(
        "interest_rate",
        F.expr("try_cast(interest_rate AS DECIMAL(7,4))")
    )
    .withColumn("tenure_months", F.expr("try_cast(tenure_months AS INT)"))
    .withColumn(
        "disbursement_date",
        F.to_date("disbursement_date", "yyyy-MM-dd")
    )
    .withColumn("loan_status", F.upper(F.trim(F.col("loan_status"))))
    .withColumn("_silver_processed_at", F.current_timestamp())
)

print("Bronze loan account rows:", bronze_loan_accounts.filter(
    F.col("_batch_id") == BATCH_ID
).count())

print("Transformed loan account rows:", silver_loan_accounts.count())

# COMMAND ----------

# DBTITLE 1,Cell 55 — Loan account validation + audit recording
application_reference = (
    spark.table("workspace.silver.silver_loan_applications")
    .select(
        "application_id",
        F.col("customer_id").alias("_application_customer_id"),
        F.col("loan_type").alias("_application_loan_type"),
        "approval_status",
        F.col("application_date").alias("_application_date")
    )
)

customer_reference = (
    spark.table("workspace.silver.silver_customers")
    .select(
        F.col("customer_id").alias("_reference_customer_id")
    )
    .distinct()
)

loan_accounts_checked = (
    silver_loan_accounts
    .join(application_reference, on="application_id", how="left")
    .join(
        customer_reference,
        silver_loan_accounts.customer_id == customer_reference._reference_customer_id,
        how="left"
    )
)

loan_account_valid_condition = (
    F.col("loan_id").isNotNull() &
    (F.col("loan_id") != "") &
    F.col("application_id").isNotNull() &
    F.col("_application_customer_id").isNotNull() &
    F.col("_reference_customer_id").isNotNull() &
    (F.col("customer_id") == F.col("_application_customer_id")) &
    (F.col("loan_type") == F.col("_application_loan_type")) &
    (F.col("approval_status") == "APPROVED") &
    F.col("principal_amount").isNotNull() &
    (F.col("principal_amount") > 0) &
    F.col("interest_rate").isNotNull() &
    (F.col("interest_rate") > 0) &
    (F.col("interest_rate") <= 100) &
    F.col("tenure_months").isin(12, 24, 36) &
    F.col("disbursement_date").isNotNull() &
    (F.col("disbursement_date") >= F.col("_application_date")) &
    (F.col("disbursement_date") <= F.lit(AS_OF_DATE)) &
    F.col("loan_status").isin("ACTIVE", "CLOSED", "DEFAULTED")
)

valid_loan_accounts = loan_accounts_checked.filter(
    loan_account_valid_condition
)

invalid_loan_accounts = loan_accounts_checked.filter(
    ~loan_account_valid_condition
)

duplicate_loan_ids = (
    valid_loan_accounts
    .groupBy("loan_id")
    .count()
    .filter(F.col("count") > 1)
)

valid_loan_accounts_count = valid_loan_accounts.count()
invalid_loan_accounts_count = invalid_loan_accounts.count()
duplicate_loan_ids_count = duplicate_loan_ids.count()

print("Valid loan accounts:", valid_loan_accounts_count)
print("Invalid loan accounts:", invalid_loan_accounts_count)
print("Duplicate loan IDs:", duplicate_loan_ids_count)

# --- CENTRALIZED QUALITY AUDIT: LOAN ACCOUNTS VALIDITY + UNIQUENESS (CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_accounts",
    check_name="Loan account record validity (composite)",
    check_category="Record Validity",
    expected_value="invalid_records=0",
    actual_value=f"invalid_records={invalid_loan_accounts_count}",
    failed_records=invalid_loan_accounts_count,
    status="PASSED" if invalid_loan_accounts_count == 0 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_accounts",
    check_name="Duplicate loan IDs",
    check_category="Uniqueness",
    expected_value="duplicate_keys=0",
    actual_value=f"duplicate_keys={duplicate_loan_ids_count}",
    failed_records=duplicate_loan_ids_count,
    status="PASSED" if duplicate_loan_ids_count == 0 else "FAILED",
    severity="CRITICAL"
)

# COMMAND ----------

# DBTITLE 1,Cell 56 — Loan account write-back validation + audit recording
silver_table = "workspace.silver.silver_loan_accounts"

(
    valid_loan_accounts
    .drop(
        "_application_customer_id",
        "_application_loan_type",
        "approval_status",
        "_application_date",
        "_reference_customer_id"
    )
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(silver_table)
)

silver_loan_accounts_check = spark.table(silver_table)

persisted_count = silver_loan_accounts_check.count()

print("Silver table:", silver_table)
print("Persisted rows:", persisted_count)

# --- CENTRALIZED QUALITY AUDIT: LOAN ACCOUNTS WRITE-BACK (2 checks, CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_accounts",
    check_name="Write-back row count",
    check_category="Completeness",
    expected_value="persisted_rows=180",
    actual_value=f"persisted_rows={persisted_count}",
    failed_records=abs(180 - persisted_count),
    status="PASSED" if persisted_count == 180 else "FAILED",
    severity="CRITICAL"
)

wrong_batch_rows = silver_loan_accounts_check.filter(
    F.col("_batch_id") != BATCH_ID
).count()

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_accounts",
    check_name="Write-back batch purity",
    check_category="Batch Consistency",
    expected_value="wrong_batch_rows=0",
    actual_value=f"wrong_batch_rows={wrong_batch_rows}",
    failed_records=wrong_batch_rows,
    status="PASSED" if wrong_batch_rows == 0 else "FAILED",
    severity="CRITICAL"
)

assert persisted_count == 180
assert silver_loan_accounts_check.filter(
    F.col("_batch_id") != BATCH_ID
).count() == 0

print("SILVER LOAN ACCOUNTS WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SILVER EMI

# COMMAND ----------

bronze_emi_schedule = spark.table(
    "workspace.bronze.bronze_emi_schedule"
)

silver_emi_schedule = (
    bronze_emi_schedule
    .filter(F.col("_batch_id") == BATCH_ID)
    .withColumn("emi_id", F.trim(F.col("emi_id")))
    .withColumn("loan_id", F.trim(F.col("loan_id")))
    .withColumn(
        "installment_number",
        F.expr("try_cast(installment_number AS INT)")
    )
    .withColumn(
        "due_date",
        F.to_date("due_date", "yyyy-MM-dd")
    )
    .withColumn(
        "principal_due",
        F.expr("try_cast(principal_due AS DECIMAL(15,2))")
    )
    .withColumn(
        "interest_due",
        F.expr("try_cast(interest_due AS DECIMAL(15,2))")
    )
    .withColumn(
        "emi_amount",
        F.expr("try_cast(emi_amount AS DECIMAL(15,2))")
    )
    .withColumn("_silver_processed_at", F.current_timestamp())
)

print("Bronze EMI rows:", bronze_emi_schedule.filter(
    F.col("_batch_id") == BATCH_ID
).count())

print("Transformed EMI rows:", silver_emi_schedule.count())

# COMMAND ----------

# MAGIC %md
# MAGIC validate emi schedule

# COMMAND ----------

# DBTITLE 1,Cell 60 — EMI schedule validation + audit recording
emi_loan_reference = (
    spark.table("workspace.silver.silver_loan_accounts")
    .select("loan_id")
    .distinct()
    .withColumn("_loan_exists", F.lit(True))
)

emi_checked = silver_emi_schedule.join(
    emi_loan_reference,
    on="loan_id",
    how="left"
)

emi_valid_condition = (
    F.col("emi_id").isNotNull() &
    (F.col("emi_id") != "") &
    F.col("_loan_exists").isNotNull() &
    F.col("installment_number").isNotNull() &
    (F.col("installment_number") > 0) &
    F.col("due_date").isNotNull() &
    F.col("principal_due").isNotNull() &
    (F.col("principal_due") >= 0) &
    F.col("interest_due").isNotNull() &
    (F.col("interest_due") >= 0) &
    F.col("emi_amount").isNotNull() &
    (F.col("emi_amount") > 0) &
    (
        F.abs(
            F.col("emi_amount") -
            (F.col("principal_due") + F.col("interest_due"))
        ) <= F.lit(0.01)
    )
)

valid_emi_schedule = emi_checked.filter(emi_valid_condition)
invalid_emi_schedule = emi_checked.filter(~emi_valid_condition)

duplicate_emi_ids = (
    valid_emi_schedule
    .groupBy("emi_id")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_installments = (
    valid_emi_schedule
    .groupBy("loan_id", "installment_number")
    .count()
    .filter(F.col("count") > 1)
)

valid_emi_count = valid_emi_schedule.count()
invalid_emi_count = invalid_emi_schedule.count()
duplicate_emi_ids_count = duplicate_emi_ids.count()
duplicate_installments_count = duplicate_installments.count()

print("Valid EMI records:", valid_emi_count)
print("Invalid EMI records:", invalid_emi_count)
print("Duplicate EMI IDs:", duplicate_emi_ids_count)
print("Duplicate loan-installment combinations:", duplicate_installments_count)

# --- CENTRALIZED QUALITY AUDIT: EMI VALIDITY + UNIQUENESS (3 checks, CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_emi_schedule",
    check_name="EMI schedule record validity (composite)",
    check_category="Record Validity",
    expected_value="invalid_records=0",
    actual_value=f"invalid_records={invalid_emi_count}",
    failed_records=invalid_emi_count,
    status="PASSED" if invalid_emi_count == 0 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_emi_schedule",
    check_name="Duplicate EMI IDs",
    check_category="Uniqueness",
    expected_value="duplicate_keys=0",
    actual_value=f"duplicate_keys={duplicate_emi_ids_count}",
    failed_records=duplicate_emi_ids_count,
    status="PASSED" if duplicate_emi_ids_count == 0 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_emi_schedule",
    check_name="Duplicate loan-installment combinations",
    check_category="Uniqueness",
    expected_value="duplicate_keys=0",
    actual_value=f"duplicate_keys={duplicate_installments_count}",
    failed_records=duplicate_installments_count,
    status="PASSED" if duplicate_installments_count == 0 else "FAILED",
    severity="CRITICAL"
)

# COMMAND ----------

# DBTITLE 1,Cell 61 — EMI write-back validation + audit recording
silver_table = "workspace.silver.silver_emi_schedule"

(
    valid_emi_schedule
    .drop("_loan_exists")
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(silver_table)
)

silver_emi_check = spark.table(silver_table)

persisted_count = silver_emi_check.count()

print("Silver table:", silver_table)
print("Persisted rows:", persisted_count)

# --- CENTRALIZED QUALITY AUDIT: EMI WRITE-BACK (2 checks, CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_emi_schedule",
    check_name="Write-back row count",
    check_category="Completeness",
    expected_value="persisted_rows=1080",
    actual_value=f"persisted_rows={persisted_count}",
    failed_records=abs(1080 - persisted_count),
    status="PASSED" if persisted_count == 1080 else "FAILED",
    severity="CRITICAL"
)

wrong_batch_rows = silver_emi_check.filter(
    F.col("_batch_id") != BATCH_ID
).count()

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_emi_schedule",
    check_name="Write-back batch purity",
    check_category="Batch Consistency",
    expected_value="wrong_batch_rows=0",
    actual_value=f"wrong_batch_rows={wrong_batch_rows}",
    failed_records=wrong_batch_rows,
    status="PASSED" if wrong_batch_rows == 0 else "FAILED",
    severity="CRITICAL"
)

assert persisted_count == 1080

assert silver_emi_check.filter(
    F.col("_batch_id") != BATCH_ID
).count() == 0

print("SILVER EMI SCHEDULE WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC loan repayments check

# COMMAND ----------

bronze_repayments = spark.table(
    "workspace.bronze.bronze_loan_repayments"
)

bronze_repayments.filter(
    F.col("_batch_id") == BATCH_ID
).groupBy("payment_status").count().orderBy(
    "payment_status"
).show()

bronze_repayments.printSchema()

# COMMAND ----------

bronze_repayments = spark.table(
    "workspace.bronze.bronze_loan_repayments"
)

silver_repayments = (
    bronze_repayments
    .filter(F.col("_batch_id") == BATCH_ID)
    .withColumn("payment_id", F.trim(F.col("payment_id")))
    .withColumn("emi_id", F.trim(F.col("emi_id")))
    .withColumn("loan_id", F.trim(F.col("loan_id")))
    .withColumn(
        "payment_date",
        F.to_date(
            F.when(
                F.trim(F.col("payment_date")) == "",
                None
            ).otherwise(F.col("payment_date")),
            "yyyy-MM-dd"
        )
    )
    .withColumn(
        "amount_paid",
        F.expr("try_cast(amount_paid AS DECIMAL(15,2))")
    )
    .withColumn(
        "payment_status",
        F.upper(F.trim(F.col("payment_status")))
    )
    .withColumn("_silver_processed_at", F.current_timestamp())
)

print("Bronze repayment rows:", bronze_repayments.filter(
    F.col("_batch_id") == BATCH_ID
).count())

print("Transformed repayment rows:", silver_repayments.count())

# COMMAND ----------

# MAGIC %md
# MAGIC repayment validation check

# COMMAND ----------

# DBTITLE 1,Cell 66 — Repayment validation + audit recording
emi_reference = (
    spark.table("workspace.silver.silver_emi_schedule")
    .select(
        "emi_id",
        F.col("loan_id").alias("_emi_loan_id")
    )
    .withColumn("_emi_exists", F.lit(True))
)

loan_reference = (
    spark.table("workspace.silver.silver_loan_accounts")
    .select("loan_id")
    .distinct()
    .withColumn("_loan_exists", F.lit(True))
)

repayments_checked = (
    silver_repayments
    .join(emi_reference, on="emi_id", how="left")
    .join(loan_reference, on="loan_id", how="left")
)

repayment_valid_condition = (
    F.col("payment_id").isNotNull() &
    (F.col("payment_id") != "") &
    F.col("_emi_exists").isNotNull() &
    F.col("_loan_exists").isNotNull() &
    (F.col("loan_id") == F.col("_emi_loan_id")) &
    F.col("amount_paid").isNotNull() &
    (F.col("amount_paid") >= 0) &
    (
        (
            (F.col("payment_status") == "FAILED") &
            F.col("payment_date").isNull() &
            (F.col("amount_paid") == 0)
        ) |
        (
            (F.col("payment_status") == "SUCCESS") &
            F.col("payment_date").isNotNull() &
            (F.col("payment_date") <= F.lit(AS_OF_DATE)) &
            (F.col("amount_paid") > 0)
        )
    )
)

valid_repayments = repayments_checked.filter(
    repayment_valid_condition
)

invalid_repayments = repayments_checked.filter(
    ~repayment_valid_condition
)

duplicate_payment_ids = (
    valid_repayments
    .groupBy("payment_id")
    .count()
    .filter(F.col("count") > 1)
)

valid_repayments_count = valid_repayments.count()
invalid_repayments_count = invalid_repayments.count()
duplicate_payment_ids_count = duplicate_payment_ids.count()

print("Valid repayments:", valid_repayments_count)
print("Invalid repayments:", invalid_repayments_count)
print("Duplicate payment IDs:", duplicate_payment_ids_count)

# --- CENTRALIZED QUALITY AUDIT: REPAYMENTS VALIDITY + UNIQUENESS (CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_repayments",
    check_name="Loan repayment record validity (composite)",
    check_category="Record Validity",
    expected_value="invalid_records=0",
    actual_value=f"invalid_records={invalid_repayments_count}",
    failed_records=invalid_repayments_count,
    status="PASSED" if invalid_repayments_count == 0 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_repayments",
    check_name="Duplicate payment IDs",
    check_category="Uniqueness",
    expected_value="duplicate_keys=0",
    actual_value=f"duplicate_keys={duplicate_payment_ids_count}",
    failed_records=duplicate_payment_ids_count,
    status="PASSED" if duplicate_payment_ids_count == 0 else "FAILED",
    severity="CRITICAL"
)

valid_repayments.groupBy("payment_status").count().orderBy(
    "payment_status"
).show()

# COMMAND ----------

# DBTITLE 1,Cell 67 — Repayment write-back validation + audit recording
silver_table = "workspace.silver.silver_loan_repayments"

(
    valid_repayments
    .drop(
        "_emi_loan_id",
        "_emi_exists",
        "_loan_exists"
    )
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(silver_table)
)

silver_repayments_check = spark.table(silver_table)

persisted_count = silver_repayments_check.count()

print("Silver table:", silver_table)
print("Persisted rows:", persisted_count)

# --- CENTRALIZED QUALITY AUDIT: REPAYMENTS WRITE-BACK (2 checks, CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_repayments",
    check_name="Write-back row count",
    check_category="Completeness",
    expected_value="persisted_rows=1244",
    actual_value=f"persisted_rows={persisted_count}",
    failed_records=abs(1244 - persisted_count),
    status="PASSED" if persisted_count == 1244 else "FAILED",
    severity="CRITICAL"
)

wrong_batch_rows = silver_repayments_check.filter(
    F.col("_batch_id") != BATCH_ID
).count()

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_loan_repayments",
    check_name="Write-back batch purity",
    check_category="Batch Consistency",
    expected_value="wrong_batch_rows=0",
    actual_value=f"wrong_batch_rows={wrong_batch_rows}",
    failed_records=wrong_batch_rows,
    status="PASSED" if wrong_batch_rows == 0 else "FAILED",
    severity="CRITICAL"
)

assert persisted_count == 1244

assert silver_repayments_check.filter(
    F.col("_batch_id") != BATCH_ID
).count() == 0

print("SILVER LOAN REPAYMENTS WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

bronze_collections = spark.table(
    "workspace.bronze.bronze_collections"
)

bronze_collections.filter(
    F.col("_batch_id") == BATCH_ID
).groupBy("collection_mode", "collection_status").count().orderBy(
    "collection_mode", "collection_status"
).show(truncate=False)

bronze_collections.printSchema()

# COMMAND ----------

bronze_collections = spark.table(
    "workspace.bronze.bronze_collections"
)

silver_collections = (
    bronze_collections
    .filter(F.col("_batch_id") == BATCH_ID)
    .withColumn("collection_id", F.trim(F.col("collection_id")))
    .withColumn("loan_id", F.trim(F.col("loan_id")))
    .withColumn(
        "followup_date",
        F.to_date("followup_date", "yyyy-MM-dd")
    )
    .withColumn(
        "collection_mode",
        F.upper(F.trim(F.col("collection_mode")))
    )
    .withColumn(
        "recovery_amount",
        F.expr("try_cast(recovery_amount AS DECIMAL(15,2))")
    )
    .withColumn(
        "collection_status",
        F.upper(F.trim(F.col("collection_status")))
    )
    .withColumn("_silver_processed_at", F.current_timestamp())
)

print("Bronze collection rows:", bronze_collections.filter(
    F.col("_batch_id") == BATCH_ID
).count())

print("Transformed collection rows:", silver_collections.count())

# COMMAND ----------

# DBTITLE 1,Cell 70 — Collection validation + audit recording
collection_loan_reference = (
    spark.table("workspace.silver.silver_loan_accounts")
    .select("loan_id")
    .distinct()
    .withColumn("_loan_exists", F.lit(True))
)

collections_checked = silver_collections.join(
    collection_loan_reference,
    on="loan_id",
    how="left"
)

collection_valid_condition = (
    F.col("collection_id").isNotNull() &
    (F.col("collection_id") != "") &
    F.col("_loan_exists").isNotNull() &
    F.col("followup_date").isNotNull() &
    (F.col("followup_date") <= F.lit(AS_OF_DATE)) &
    F.col("collection_mode").isin("CALL", "EMAIL", "VISIT") &
    F.col("collection_status").isin("PENDING", "ESCALATED") &
    F.col("recovery_amount").isNotNull() &
    (F.col("recovery_amount") == 0)
)

valid_collections = collections_checked.filter(
    collection_valid_condition
)

invalid_collections = collections_checked.filter(
    ~collection_valid_condition
)

duplicate_collection_ids = (
    valid_collections
    .groupBy("collection_id")
    .count()
    .filter(F.col("count") > 1)
)

valid_collections_count = valid_collections.count()
invalid_collections_count = invalid_collections.count()
duplicate_collection_ids_count = duplicate_collection_ids.count()

print("Valid collections:", valid_collections_count)
print("Invalid collections:", invalid_collections_count)
print("Duplicate collection IDs:", duplicate_collection_ids_count)

# --- CENTRALIZED QUALITY AUDIT: COLLECTIONS VALIDITY + UNIQUENESS (CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_collections",
    check_name="Collection record validity (composite)",
    check_category="Record Validity",
    expected_value="invalid_records=0",
    actual_value=f"invalid_records={invalid_collections_count}",
    failed_records=invalid_collections_count,
    status="PASSED" if invalid_collections_count == 0 else "FAILED",
    severity="CRITICAL"
)

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_collections",
    check_name="Duplicate collection IDs",
    check_category="Uniqueness",
    expected_value="duplicate_keys=0",
    actual_value=f"duplicate_keys={duplicate_collection_ids_count}",
    failed_records=duplicate_collection_ids_count,
    status="PASSED" if duplicate_collection_ids_count == 0 else "FAILED",
    severity="CRITICAL"
)

# COMMAND ----------

# MAGIC %md
# MAGIC persist silver collection

# COMMAND ----------

# DBTITLE 1,Cell 72 — Collection write-back validation + audit recording
silver_table = "workspace.silver.silver_collections"

(
    valid_collections
    .drop("_loan_exists")
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(silver_table)
)

silver_collections_check = spark.table(silver_table)

persisted_count = silver_collections_check.count()

print("Silver table:", silver_table)
print("Persisted rows:", persisted_count)

# --- CENTRALIZED QUALITY AUDIT: COLLECTIONS WRITE-BACK (2 checks, CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_collections",
    check_name="Write-back row count",
    check_category="Completeness",
    expected_value="persisted_rows=258",
    actual_value=f"persisted_rows={persisted_count}",
    failed_records=abs(258 - persisted_count),
    status="PASSED" if persisted_count == 258 else "FAILED",
    severity="CRITICAL"
)

wrong_batch_rows = silver_collections_check.filter(
    F.col("_batch_id") != BATCH_ID
).count()

record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_collections",
    check_name="Write-back batch purity",
    check_category="Batch Consistency",
    expected_value="wrong_batch_rows=0",
    actual_value=f"wrong_batch_rows={wrong_batch_rows}",
    failed_records=wrong_batch_rows,
    status="PASSED" if wrong_batch_rows == 0 else "FAILED",
    severity="CRITICAL"
)

assert persisted_count == 258

assert silver_collections_check.filter(
    F.col("_batch_id") != BATCH_ID
).count() == 0

print("SILVER COLLECTIONS WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ## FINAL RECONCILATION

# COMMAND ----------

# DBTITLE 1,Cell 74 — Final Silver layer reconciliation + audit recording
silver_tables = {
    "silver_customers": 200,
    "silver_loan_applications": 260,
    "silver_loan_accounts": 180,
    "silver_emi_schedule": 1080,
    "silver_loan_repayments": 1244,
    "silver_collections": 258
}

total_silver_rows = 0

for table_name, expected_count in silver_tables.items():

    table_path = f"workspace.silver.{table_name}"
    df = spark.table(table_path)

    actual_count = df.count()

    batch_count = (
        df.filter(F.col("_batch_id") != BATCH_ID).count()
    )

    print(
        f"{table_name}: "
        f"expected={expected_count}, "
        f"actual={actual_count}, "
        f"wrong_batch_rows={batch_count}"
    )

    # --- CENTRALIZED QUALITY AUDIT: FINAL RECONCILIATION (2 checks/table, CRITICAL) ---
    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="SILVER",
        step_name="SILVER_VALIDATION",
        table_name=table_name,
        check_name="Final reconciliation row count",
        check_category="Completeness",
        expected_value=f"rows={expected_count}",
        actual_value=f"rows={actual_count}",
        failed_records=abs(expected_count - actual_count),
        status="PASSED" if actual_count == expected_count else "FAILED",
        severity="CRITICAL"
    )

    record_check_result(
        pipeline_run_id=PIPELINE_RUN_ID,
        batch_id=BATCH_ID,
        layer="SILVER",
        step_name="SILVER_VALIDATION",
        table_name=table_name,
        check_name="Final reconciliation batch purity",
        check_category="Batch Consistency",
        expected_value="wrong_batch_rows=0",
        actual_value=f"wrong_batch_rows={batch_count}",
        failed_records=batch_count,
        status="PASSED" if batch_count == 0 else "FAILED",
        severity="CRITICAL"
    )

    assert actual_count == expected_count, (
        f"Row count mismatch: {table_name}"
    )

    assert batch_count == 0, (
        f"Unexpected batch found: {table_name}"
    )

    total_silver_rows += actual_count

print("-" * 60)
print("TOTAL SILVER RECORDS:", total_silver_rows)

# --- CENTRALIZED QUALITY AUDIT: TOTAL SILVER RECORDS (CRITICAL) ---
record_check_result(
    pipeline_run_id=PIPELINE_RUN_ID,
    batch_id=BATCH_ID,
    layer="SILVER",
    step_name="SILVER_VALIDATION",
    table_name="silver_layer",
    check_name="Final reconciliation total records",
    check_category="Completeness",
    expected_value="total_rows=3222",
    actual_value=f"total_rows={total_silver_rows}",
    failed_records=abs(3222 - total_silver_rows),
    status="PASSED" if total_silver_rows == 3222 else "FAILED",
    severity="CRITICAL"
)

assert total_silver_rows == 3222

print("FULL SILVER LAYER RECONCILIATION PASSED")

# COMMAND ----------

