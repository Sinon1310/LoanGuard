# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *

CATALOG = "workspace"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

# ------------------------------------------------------------
# PIPELINE RUN PARAMETERS (IDEMPOTENT WIDGET PATTERN)
# ------------------------------------------------------------
# Values supplied by a job or a prior execution (pre-set
# widgets) are never overridden; defaults are only materialized
# when the widget does not exist yet. Same pattern as the
# Silver/Gold validation notebooks and the Production Run
# Configuration.

supplied_parameters = dbutils.widgets.getAll()

default_parameters = {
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

BATCH_ID = dbutils.widgets.get("BATCH_ID").strip()
AS_OF_DATE = dbutils.widgets.get("AS_OF_DATE").strip()

assert BATCH_ID, "BATCH_ID must not be empty."
assert AS_OF_DATE, "AS_OF_DATE must not be empty."

print("LoanGuard Gold Analytics")
print("Source batch:", BATCH_ID)
print("Reporting date:", AS_OF_DATE)

# COMMAND ----------

silver_entities = [
    "silver_customers",
    "silver_loan_applications",
    "silver_loan_accounts",
    "silver_emi_schedule",
    "silver_loan_repayments",
    "silver_collections"
]

for entity in silver_entities:
    print(f"\n{'=' * 65}")
    print(f"TABLE: {entity}")
    spark.table(f"workspace.silver.{entity}").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC load

# COMMAND ----------

silver_customers_src = (
    spark.table("workspace.silver.silver_customers")
    .filter(F.col("_batch_id") == BATCH_ID)
)

assert silver_customers_src.count() == 200

print("Customer source rows:", silver_customers_src.count())
print("Distinct customer IDs:", silver_customers_src.select(
    "customer_id"
).distinct().count())

print("CUSTOMER SOURCE CHECK PASSED")

# COMMAND ----------

dim_customer = (
    silver_customers_src
    .select(
        "customer_id",
        "customer_name",
        "date_of_birth",
        "city",
        "employment_type",
        "annual_income",
        "customer_since"
    )
    .withColumn(
        "customer_age",
        F.floor(
            F.months_between(
                F.to_date(F.lit(AS_OF_DATE)),
                F.col("date_of_birth")
            ) / 12
        ).cast("INT")
    )
    .withColumn(
        "income_band",
        F.when(F.col("annual_income") < 300000, "LOW")
         .when(F.col("annual_income") < 1000000, "MEDIUM")
         .otherwise("HIGH")
    )
    .withColumn(
        "customer_tenure_years",
        F.floor(
            F.months_between(
                F.to_date(F.lit(AS_OF_DATE)),
                F.col("customer_since")
            ) / 12
        ).cast("INT")
    )
    .withColumn(
        "gold_created_at",
        F.current_timestamp()
    )
)

dim_customer.printSchema()
dim_customer.show(5, truncate=False)

# COMMAND ----------

print("Total records:", dim_customer.count())

print(
    "Distinct customer IDs:",
    dim_customer.select("customer_id").distinct().count()
)

print(
    "Null customer IDs:",
    dim_customer.filter(
        F.col("customer_id").isNull()
    ).count()
)

print(
    "Invalid income bands:",
    dim_customer.filter(
        ~F.col("income_band").isin("LOW", "MEDIUM", "HIGH")
    ).count()
)

print(
    "Invalid customer ages:",
    dim_customer.filter(
        (F.col("customer_age") < 0) |
        (F.col("customer_age") > 120)
    ).count()
)

assert dim_customer.count() == 200
assert dim_customer.select("customer_id").distinct().count() == 200

print("DIM CUSTOMER VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC persist the gold

# COMMAND ----------

gold_table = "workspace.gold.dim_customer"

(
    dim_customer
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_table)
)

dim_customer_check = spark.table(gold_table)

print("Gold table:", gold_table)
print("Persisted records:", dim_customer_check.count())
print(
    "Distinct customers:",
    dim_customer_check.select("customer_id").distinct().count()
)

assert dim_customer_check.count() == 200
assert dim_customer_check.select("customer_id").distinct().count() == 200

print("DIM CUSTOMER WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC # dim loan

# COMMAND ----------

loan_accounts_src = (
    spark.table("workspace.silver.silver_loan_accounts")
    .filter(F.col("_batch_id") == BATCH_ID)
)

applications_src = (
    spark.table("workspace.silver.silver_loan_applications")
    .filter(F.col("_batch_id") == BATCH_ID)
    .select(
        "application_id",
        "approval_status",
        "application_date",
        "requested_amount",
        "approved_amount"
    )
)

customers_src = spark.table("workspace.gold.dim_customer").select(
    "customer_id",
    "customer_name",
    "city",
    "employment_type",
    "annual_income",
    "income_band"
)

print("Loan accounts:", loan_accounts_src.count())
print("Applications:", applications_src.count())
print("Customers:", customers_src.count())

# COMMAND ----------

dim_loan = (
    loan_accounts_src.alias("l")
    .join(
        applications_src.alias("a"),
        on="application_id",
        how="inner"
    )
    .join(
        customers_src.alias("c"),
        F.col("l.customer_id") == F.col("c.customer_id"),
        how="inner"
    )
    .select(
        F.col("l.loan_id"),
        F.col("l.application_id"),
        F.col("l.customer_id"),
        F.col("c.customer_name"),
        F.col("c.city"),
        F.col("c.employment_type"),
        F.col("c.annual_income"),
        F.col("c.income_band"),
        F.col("l.loan_type"),
        F.col("l.principal_amount"),
        F.col("a.requested_amount"),
        F.col("a.approved_amount"),
        F.col("l.interest_rate"),
        F.col("l.tenure_months"),
        F.col("a.application_date"),
        F.col("l.disbursement_date"),
        F.col("l.loan_status")
    )
    .withColumn(
        "maturity_date",
        F.add_months(
            F.col("disbursement_date"),
            F.col("tenure_months")
        )
    )
    .withColumn(
        "loan_age_months",
        F.floor(
            F.months_between(
                F.to_date(F.lit(AS_OF_DATE)),
                F.col("disbursement_date")
            )
        ).cast("INT")
    )
    .withColumn(
        "gold_created_at",
        F.current_timestamp()
    )
)

print("DIM LOAN records:", dim_loan.count())
dim_loan.show(5, truncate=False)

# COMMAND ----------

print("Total loan records:", dim_loan.count())

print(
    "Distinct loan IDs:",
    dim_loan.select("loan_id").distinct().count()
)

print(
    "Null loan IDs:",
    dim_loan.filter(F.col("loan_id").isNull()).count()
)

print(
    "Null customer references:",
    dim_loan.filter(F.col("customer_id").isNull()).count()
)

print(
    "Invalid maturity dates:",
    dim_loan.filter(
        F.col("maturity_date") < F.col("disbursement_date")
    ).count()
)

print(
    "Invalid loan ages:",
    dim_loan.filter(F.col("loan_age_months") < 0).count()
)

print(
    "Invalid approval statuses:",
    dim_loan.filter(
        F.col("approved_amount").isNull() |
        (F.col("approved_amount") <= 0)
    ).count()
)

assert dim_loan.count() == 180
assert dim_loan.select("loan_id").distinct().count() == 180

print("DIM LOAN VALIDATION PASSED")

# COMMAND ----------

gold_table = "workspace.gold.dim_loan"

(
    dim_loan
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_table)
)

dim_loan_check = spark.table(gold_table)

print("Gold table:", gold_table)
print("Persisted records:", dim_loan_check.count())
print(
    "Distinct loan IDs:",
    dim_loan_check.select("loan_id").distinct().count()
)

assert dim_loan_check.count() == 180
assert dim_loan_check.select("loan_id").distinct().count() == 180

print("DIM LOAN WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim date

# COMMAND ----------

date_df = spark.sql("""
    SELECT explode(
        sequence(
            DATE '2025-01-01',
            DATE '2029-12-31',
            INTERVAL 1 DAY
        )
    ) AS calendar_date
""")

dim_date = (
    date_df
    .withColumn("date_key", F.date_format("calendar_date", "yyyyMMdd").cast("INT"))
    .withColumn("year", F.year("calendar_date"))
    .withColumn("quarter", F.quarter("calendar_date"))
    .withColumn("month", F.month("calendar_date"))
    .withColumn("month_name", F.date_format("calendar_date", "MMMM"))
    .withColumn("month_year", F.date_format("calendar_date", "yyyy-MM"))
    .withColumn("day", F.dayofmonth("calendar_date"))
    .withColumn("day_of_week", F.date_format("calendar_date", "EEEE"))
    .withColumn("day_of_week_number", F.dayofweek("calendar_date"))
    .withColumn("week_of_year", F.weekofyear("calendar_date"))
    .withColumn(
        "is_weekend",
        F.dayofweek("calendar_date").isin(1, 7)
    )
    .withColumn(
        "is_month_start",
        F.col("calendar_date") == F.trunc("calendar_date", "month")
    )
    .withColumn(
        "is_month_end",
        F.col("calendar_date") == F.last_day("calendar_date")
    )
    .withColumn("gold_created_at", F.current_timestamp())
)

print("Date dimension records:", dim_date.count())
dim_date.orderBy("calendar_date").show(5, truncate=False)

# COMMAND ----------

print("Total dates:", dim_date.count())
print("Distinct dates:", dim_date.select("calendar_date").distinct().count())
print("Null date keys:", dim_date.filter(F.col("date_key").isNull()).count())
print("Duplicate date keys:", (
    dim_date.groupBy("date_key")
    .count()
    .filter(F.col("count") > 1)
    .count()
))

assert dim_date.count() == 1826
assert dim_date.select("date_key").distinct().count() == 1826

print("DIM DATE VALIDATION PASSED")

# COMMAND ----------

gold_table = "workspace.gold.dim_date"

(
    dim_date
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_table)
)

dim_date_check = spark.table(gold_table)

print("Gold table:", gold_table)
print("Persisted records:", dim_date_check.count())

assert dim_date_check.count() == 1826
assert dim_date_check.select("date_key").distinct().count() == 1826

print("DIM DATE WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC **fact repayment**
# MAGIC

# COMMAND ----------

repayments_src = (
    spark.table("workspace.silver.silver_loan_repayments")
    .filter(F.col("_batch_id") == BATCH_ID)
)

print("Repayment source records:", repayments_src.count())

repayments_src.groupBy("payment_status").count().show()

# COMMAND ----------

dim_loan_ref = (
    spark.table("workspace.gold.dim_loan")
    .select("loan_id", "customer_id")
)

dim_date_ref = (
    spark.table("workspace.gold.dim_date")
    .select(
        F.col("calendar_date").alias("_calendar_date"),
        "date_key"
    )
)

fact_repayment = (
    repayments_src
    .join(dim_loan_ref, on="loan_id", how="inner")
    .join(
        dim_date_ref,
        F.col("payment_date") == F.col("_calendar_date"),
        how="left"
    )
    .select(
        "payment_id",
        "emi_id",
        "loan_id",
        "customer_id",
        "date_key",
        "payment_date",
        "amount_paid",
        "payment_status"
    )
    .withColumn(
        "successful_payment_amount",
        F.when(
            F.col("payment_status") == "SUCCESS",
            F.col("amount_paid")
        ).otherwise(F.lit(0).cast("DECIMAL(15,2)"))
    )
    .withColumn(
        "failed_attempt_flag",
        (F.col("payment_status") == "FAILED").cast("INT")
    )
    .withColumn("gold_created_at", F.current_timestamp())
)

print("FACT Repayment records:", fact_repayment.count())
fact_repayment.show(10, truncate=False)

# COMMAND ----------

print("Total records:", fact_repayment.count())

print(
    "Distinct payment IDs:",
    fact_repayment.select("payment_id").distinct().count()
)

print(
    "Null payment IDs:",
    fact_repayment.filter(F.col("payment_id").isNull()).count()
)

print(
    "Null loan/customer references:",
    fact_repayment.filter(
        F.col("loan_id").isNull() |
        F.col("customer_id").isNull()
    ).count()
)

print(
    "Failed payment date violations:",
    fact_repayment.filter(
        (F.col("payment_status") == "FAILED") &
        (
            F.col("payment_date").isNotNull() |
            F.col("date_key").isNotNull()
        )
    ).count()
)

print(
    "Successful payment date violations:",
    fact_repayment.filter(
        (F.col("payment_status") == "SUCCESS") &
        (
            F.col("payment_date").isNull() |
            F.col("date_key").isNull()
        )
    ).count()
)

print(
    "Successful payment amount:",
    fact_repayment.agg(
        F.sum("successful_payment_amount")
    ).first()[0]
)

fact_repayment.groupBy("payment_status").agg(
    F.count("*").alias("attempts"),
    F.sum("successful_payment_amount").alias("cash_received"),
    F.sum("failed_attempt_flag").alias("failed_attempts")
).show()

# COMMAND ----------

gold_table = "workspace.gold.fact_repayment"

(
    fact_repayment
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_table)
)

fact_repayment_check = spark.table(gold_table)

persisted_count = fact_repayment_check.count()

print("Gold table:", gold_table)
print("Persisted records:", persisted_count)

assert persisted_count == 1244
assert fact_repayment_check.select("payment_id").distinct().count() == 1244

print("FACT REPAYMENT WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact emi deliquency
# MAGIC

# COMMAND ----------

emi_src = (
    spark.table("workspace.silver.silver_emi_schedule")
    .filter(F.col("_batch_id") == BATCH_ID)
)

repayment_aggregates = (
    spark.table("workspace.gold.fact_repayment")
    .groupBy("emi_id")
    .agg(
        F.sum("successful_payment_amount").alias("total_successful_paid"),
        F.count("*").alias("total_payment_attempts"),
        F.sum("failed_attempt_flag").alias("failed_attempts")
    )
)

print("Scheduled EMI records:", emi_src.count())
print("Distinct EMI repayment groups:", repayment_aggregates.count())

# COMMAND ----------

fact_emi_delinquency = (
    emi_src
    .join(repayment_aggregates, on="emi_id", how="left")
    .fillna({
        "total_successful_paid": 0,
        "total_payment_attempts": 0,
        "failed_attempts": 0
    })
    .withColumn(
        "outstanding_amount",
        F.greatest(
            F.lit(0).cast("DECIMAL(15,2)"),
            F.col("emi_amount") - F.col("total_successful_paid")
        )
    )
    .withColumn(
        "settlement_status",
        F.when(F.col("outstanding_amount") == 0, "SETTLED")
         .when(F.col("due_date") > F.lit(AS_OF_DATE).cast("date"), "NOT_DUE")
         .when(F.col("total_successful_paid") > 0, "PARTIALLY_PAID")
         .otherwise("UNPAID")
    )
    .withColumn(
        "dpd",
        F.when(
            F.col("outstanding_amount") > 0,
            F.greatest(
                F.datediff(
                    F.lit(AS_OF_DATE).cast("date"),
                    F.col("due_date")
                ),
                F.lit(0)
            )
        ).otherwise(0)
    )
    .withColumn(
        "delinquency_bucket",
        F.when(F.col("dpd") == 0, "CURRENT")
         .when(F.col("dpd") <= 30, "DPD_1_30")
         .when(F.col("dpd") <= 60, "DPD_31_60")
         .when(F.col("dpd") <= 90, "DPD_61_90")
         .otherwise("DPD_90_PLUS")
    )
    .withColumn("as_of_date", F.lit(AS_OF_DATE).cast("date"))
    .withColumn("gold_created_at", F.current_timestamp())
)

print("FACT EMI Delinquency records:", fact_emi_delinquency.count())
fact_emi_delinquency.show(10, truncate=False)


# COMMAND ----------

fact_emi_delinquency.groupBy(
    "settlement_status",
    "delinquency_bucket"
).agg(
    F.count("*").alias("emi_count"),
    F.sum("emi_amount").alias("scheduled_amount"),
    F.sum("total_successful_paid").alias("amount_paid"),
    F.sum("outstanding_amount").alias("outstanding_amount")
).orderBy(
    "settlement_status",
    "delinquency_bucket"
).show(truncate=False)

# COMMAND ----------

print("Total EMI records:", fact_emi_delinquency.count())

print(
    "Duplicate EMI IDs:",
    fact_emi_delinquency
    .groupBy("emi_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print(
    "Overpaid EMIs:",
    fact_emi_delinquency.filter(
        F.col("total_successful_paid") > F.col("emi_amount")
    ).count()
)

print(
    "Negative outstanding:",
    fact_emi_delinquency.filter(
        F.col("outstanding_amount") < 0
    ).count()
)

print(
    "Invalid DPD:",
    fact_emi_delinquency.filter(
        F.col("dpd") < 0
    ).count()
)

print(
    "Null loan IDs:",
    fact_emi_delinquency.filter(
        F.col("loan_id").isNull()
    ).count()
)

print(
    "EMIs with no repayment attempts:",
    fact_emi_delinquency.filter(
        F.col("total_payment_attempts").isNull()
    ).count()
)

print("Delinquency validation checks completed.")

# COMMAND ----------

gold_table = "workspace.gold.fact_emi_delinquency"

(
    fact_emi_delinquency
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_table)
)

fact_emi_check = spark.table(gold_table)

persisted_count = fact_emi_check.count()

print("Gold table:", gold_table)
print("Persisted records:", persisted_count)

assert persisted_count == 1080

assert fact_emi_check.select("emi_id").distinct().count() == 1080

print("FACT EMI DELINQUENCY WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ### FACT COLLECTION DATA

# COMMAND ----------

# MAGIC %md
# MAGIC overdue

# COMMAND ----------

collections_src = (
    spark.table("workspace.silver.silver_collections")
    .filter(F.col("_batch_id") == BATCH_ID)
)

print("Collection source records:", collections_src.count())

collections_src.groupBy(
    "collection_mode",
    "collection_status"
).count().orderBy(
    "collection_mode",
    "collection_status"
).show()

# COMMAND ----------

dim_loan_ref = (
    spark.table("workspace.gold.dim_loan")
    .select("loan_id", "customer_id")
)

dim_date_ref = (
    spark.table("workspace.gold.dim_date")
    .select(
        F.col("calendar_date").alias("_calendar_date"),
        "date_key"
    )
)

fact_collection_activity = (
    collections_src
    .join(dim_loan_ref, on="loan_id", how="inner")
    .join(
        dim_date_ref,
        F.col("followup_date") == F.col("_calendar_date"),
        how="left"
    )
    .select(
        "collection_id",
        "loan_id",
        "customer_id",
        "date_key",
        "followup_date",
        "collection_mode",
        "collection_status",
        "recovery_amount"
    )
    .withColumn(
        "pending_flag",
        (F.col("collection_status") == "PENDING").cast("INT")
    )
    .withColumn(
        "escalated_flag",
        (F.col("collection_status") == "ESCALATED").cast("INT")
    )
    .withColumn("gold_created_at", F.current_timestamp())
)

print("FACT Collection Activity records:", fact_collection_activity.count())

fact_collection_activity.show(10, truncate=False)

# COMMAND ----------

print("Total records:", fact_collection_activity.count())

print(
    "Distinct collection IDs:",
    fact_collection_activity.select("collection_id").distinct().count()
)

print(
    "Null collection IDs:",
    fact_collection_activity.filter(
        F.col("collection_id").isNull()
    ).count()
)

print(
    "Missing loan/customer references:",
    fact_collection_activity.filter(
        F.col("loan_id").isNull() |
        F.col("customer_id").isNull()
    ).count()
)

print(
    "Invalid date keys:",
    fact_collection_activity.filter(
        F.col("date_key").isNull()
    ).count()
)

print(
    "Non-zero recovery amounts:",
    fact_collection_activity.filter(
        F.col("recovery_amount") != 0
    ).count()
)

fact_collection_activity.groupBy(
    "collection_mode",
    "collection_status"
).agg(
    F.count("*").alias("activity_count"),
    F.sum("pending_flag").alias("pending_count"),
    F.sum("escalated_flag").alias("escalated_count"),
    F.sum("recovery_amount").alias("recovery_amount")
).show(truncate=False)

# COMMAND ----------

gold_table = "workspace.gold.fact_collection_activity"

(
    fact_collection_activity
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_table)
)

fact_collection_check = spark.table(gold_table)

persisted_count = fact_collection_check.count()

print("Gold table:", gold_table)
print("Persisted records:", persisted_count)

assert persisted_count == 258

assert (
    fact_collection_check
    .select("collection_id")
    .distinct()
    .count() == 258
)

print("FACT COLLECTION ACTIVITY WRITE-BACK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact loan perf

# COMMAND ----------

emi_loan_agg = (
    spark.table("workspace.gold.fact_emi_delinquency")
    .groupBy("loan_id")
    .agg(
        F.count("*").alias("total_scheduled_emis"),
        F.sum("emi_amount").alias("total_scheduled_amount"),
        F.sum("total_successful_paid").alias("total_emi_paid"),
        F.sum("outstanding_amount").alias("total_emi_outstanding"),

        F.sum(
            F.when(F.col("outstanding_amount") > 0, 1).otherwise(0)
        ).alias("outstanding_emi_count"),

        F.sum(
            F.when(F.col("dpd") > 0, 1).otherwise(0)
        ).alias("overdue_emi_count"),

        F.max("dpd").alias("max_dpd")
    )
)

print("Loans with EMI data:", emi_loan_agg.count())
emi_loan_agg.show(5, truncate=False)


# COMMAND ----------

repayment_loan_agg = (
    spark.table("workspace.gold.fact_repayment")
    .groupBy("loan_id")
    .agg(
        F.count("*").alias("total_payment_attempts"),

        F.sum(
            F.when(F.col("payment_status") == "SUCCESS", 1).otherwise(0)
        ).alias("successful_payment_attempts"),

        F.sum("failed_attempt_flag").alias("failed_payment_attempts"),

        F.sum("successful_payment_amount").alias("total_successful_cash_received")
    )
)

print("Loans with repayment data:", repayment_loan_agg.count())
repayment_loan_agg.show(5, truncate=False)

# COMMAND ----------

collection_loan_agg = (
    spark.table("workspace.gold.fact_collection_activity")
    .groupBy("loan_id")
    .agg(
        F.count("*").alias("total_collection_activities"),
        F.sum("pending_flag").alias("pending_collection_activities"),
        F.sum("escalated_flag").alias("escalated_collection_activities"),
        F.sum("recovery_amount").alias("total_collection_recovery")
    )
)

print("Loans with collection data:", collection_loan_agg.count())
collection_loan_agg.show(5, truncate=False)

# COMMAND ----------

loan_performance = (
    spark.table("workspace.gold.dim_loan").alias("l")

    .join(
        emi_loan_agg.alias("e"),
        on="loan_id",
        how="left"
    )

    .join(
        repayment_loan_agg.alias("r"),
        on="loan_id",
        how="left"
    )

    .join(
        collection_loan_agg.alias("c"),
        on="loan_id",
        how="left"
    )

    .select(
        F.col("loan_id"),
        F.col("l.application_id"),
        F.col("l.customer_id"),
        F.col("l.loan_type"),
        F.col("l.principal_amount"),
        F.col("l.loan_status"),

        # EMI performance
        F.coalesce(F.col("e.total_scheduled_emis"), F.lit(0)).alias("total_scheduled_emis"),
        F.coalesce(F.col("e.total_scheduled_amount"), F.lit(0.0)).alias("total_scheduled_amount"),
        F.coalesce(F.col("e.total_emi_paid"), F.lit(0.0)).alias("total_emi_paid"),
        F.coalesce(F.col("e.total_emi_outstanding"), F.lit(0.0)).alias("total_emi_outstanding"),
        F.coalesce(F.col("e.outstanding_emi_count"), F.lit(0)).alias("outstanding_emi_count"),
        F.coalesce(F.col("e.overdue_emi_count"), F.lit(0)).alias("overdue_emi_count"),
        F.coalesce(F.col("e.max_dpd"), F.lit(0)).alias("max_dpd"),

        # Repayment performance
        F.coalesce(F.col("r.total_payment_attempts"), F.lit(0)).alias("total_payment_attempts"),
        F.coalesce(F.col("r.successful_payment_attempts"), F.lit(0)).alias("successful_payment_attempts"),
        F.coalesce(F.col("r.failed_payment_attempts"), F.lit(0)).alias("failed_payment_attempts"),
        F.coalesce(F.col("r.total_successful_cash_received"), F.lit(0.0)).alias("total_successful_cash_received"),

        # Collection performance
        F.coalesce(F.col("c.total_collection_activities"), F.lit(0)).alias("total_collection_activities"),
        F.coalesce(F.col("c.pending_collection_activities"), F.lit(0)).alias("pending_collection_activities"),
        F.coalesce(F.col("c.escalated_collection_activities"), F.lit(0)).alias("escalated_collection_activities"),
        F.coalesce(F.col("c.total_collection_recovery"), F.lit(0.0)).alias("total_collection_recovery"),

        F.lit(AS_OF_DATE).cast("date").alias("as_of_date"),
        F.current_timestamp().alias("gold_created_at")
    )
    .withColumn(
        "loan_delinquency_status",
        F.when(F.col("overdue_emi_count") > 0, "DELINQUENT")
         .otherwise("NOT_DELINQUENT")
    )
    .withColumn(
        "loan_delinquency_bucket",
        F.when(F.col("max_dpd") == 0, "CURRENT")
         .when(F.col("max_dpd") <= 30, "DPD_1_30")
         .when(F.col("max_dpd") <= 60, "DPD_31_60")
         .when(F.col("max_dpd") <= 90, "DPD_61_90")
         .otherwise("DPD_90_PLUS")
    )
)

print("Loan performance rows:", loan_performance.count())
loan_performance.show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC LOAN VALIDATION

# COMMAND ----------

# DBTITLE 1,Cell 41
# 1. Grain and completeness
total_loans = loan_performance.count()
distinct_loans = loan_performance.select("loan_id").distinct().count()
null_loan_ids = loan_performance.filter(F.col("loan_id").isNull()).count()

# 2. Financial and operational reconciliation
metrics = loan_performance.agg(
    F.sum("total_scheduled_emis").alias("scheduled_emi_count"),
    F.sum("total_scheduled_amount").alias("scheduled_amount"),
    F.sum("total_emi_paid").alias("emi_paid"),
    F.sum("total_emi_outstanding").alias("emi_outstanding"),
    F.sum("total_payment_attempts").alias("payment_attempts"),
    F.sum("successful_payment_attempts").alias("successful_attempts"),
    F.sum("failed_payment_attempts").alias("failed_attempts"),
    F.sum("total_successful_cash_received").alias("cash_received"),
    F.sum("total_collection_activities").alias("collection_activities")
).first()

# 3. Business-rule validation
invalid_dpd = loan_performance.filter(F.col("max_dpd") < 0).count()

invalid_delinquency_status = loan_performance.filter(
    (F.col("overdue_emi_count") > 0) !=
    (F.col("loan_delinquency_status") == "DELINQUENT")
).count()

invalid_delinquency_bucket = loan_performance.filter(
    ~(
        ((F.col("max_dpd") == 0) & (F.col("loan_delinquency_bucket") == "CURRENT")) |
        ((F.col("max_dpd") > 0) & (F.col("max_dpd") <= 30) & (F.col("loan_delinquency_bucket") == "DPD_1_30")) |
        ((F.col("max_dpd") > 30) & (F.col("max_dpd") <= 60) & (F.col("loan_delinquency_bucket") == "DPD_31_60")) |
        ((F.col("max_dpd") > 60) & (F.col("max_dpd") <= 90) & (F.col("loan_delinquency_bucket") == "DPD_61_90")) |
        ((F.col("max_dpd") > 90) & (F.col("loan_delinquency_bucket") == "DPD_90_PLUS"))
    )
).count()

negative_financial_values = loan_performance.filter(
    (F.col("total_scheduled_amount") < 0) |
    (F.col("total_emi_paid") < 0) |
    (F.col("total_emi_outstanding") < 0) |
    (F.col("total_successful_cash_received") < 0)
).count()

# 4. Reconciliation against the source Gold facts
emi_source = spark.table("workspace.gold.fact_emi_delinquency").agg(
    F.sum("emi_amount").alias("scheduled_amount"),
    F.sum("total_successful_paid").alias("emi_paid"),
    F.sum("outstanding_amount").alias("emi_outstanding"),
    F.count("*").alias("emi_count")
).first()

repayment_source = spark.table("workspace.gold.fact_repayment").agg(
    F.sum("successful_payment_amount").alias("cash_received"),
    F.count("*").alias("payment_count")
).first()

collection_source_count = spark.table(
    "workspace.gold.fact_collection_activity"
).count()

print("LOAN PERFORMANCE VALIDATION")
print("----------------------------")
print("Total loans:", total_loans)
print("Distinct loan IDs:", distinct_loans)
print("Null loan IDs:", null_loan_ids)
print("Scheduled EMIs:", metrics["scheduled_emi_count"])
print("Payment attempts:", metrics["payment_attempts"])
print("Successful attempts:", metrics["successful_attempts"])
print("Failed attempts:", metrics["failed_attempts"])
print("Collection activities:", metrics["collection_activities"])
print("Invalid DPD:", invalid_dpd)
print("Invalid delinquency status:", invalid_delinquency_status)
print("Invalid delinquency bucket:", invalid_delinquency_bucket)
print("Negative financial values:", negative_financial_values)

print("\nFINANCIAL RECONCILIATION")
print("-----------------------")
print("Scheduled amount matches:", round(float(metrics["scheduled_amount"]), 2) == round(float(emi_source["scheduled_amount"]), 2))
print("EMI paid matches:", round(float(metrics["emi_paid"]), 2) == round(float(emi_source["emi_paid"]), 2))
print("EMI outstanding matches:", round(float(metrics["emi_outstanding"]), 2) == round(float(emi_source["emi_outstanding"]), 2))
print("Cash received matches:", round(float(metrics["cash_received"]), 2) == round(float(repayment_source["cash_received"]), 2))
print("EMI count matches:", metrics["scheduled_emi_count"] == emi_source["emi_count"])
print("Payment count matches:", metrics["payment_attempts"] == repayment_source["payment_count"])
print("Collection count matches:", metrics["collection_activities"] == collection_source_count)

assert total_loans == 180
assert distinct_loans == 180
assert null_loan_ids == 0
assert invalid_dpd == 0
assert invalid_delinquency_status == 0
assert invalid_delinquency_bucket == 0
assert negative_financial_values == 0

assert round(float(metrics["scheduled_amount"]), 2) == round(float(emi_source["scheduled_amount"]), 2)
assert round(float(metrics["emi_paid"]), 2) == round(float(emi_source["emi_paid"]), 2)
assert round(float(metrics["emi_outstanding"]), 2) == round(float(emi_source["emi_outstanding"]), 2)
assert round(float(metrics["cash_received"]), 2) == round(float(repayment_source["cash_received"]), 2)
assert metrics["scheduled_emi_count"] == emi_source["emi_count"]
assert metrics["payment_attempts"] == repayment_source["payment_count"]
assert metrics["collection_activities"] == collection_source_count

print("\nLOAN PERFORMANCE VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ## _fact loan performance_

# COMMAND ----------

# Persist the consolidated loan-level performance fact

(
    loan_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.fact_loan_performance")
)

print("Successfully persisted: workspace.gold.fact_loan_performance")

# COMMAND ----------

saved_loan_performance = spark.table(
    "workspace.gold.fact_loan_performance"
)

saved_count = saved_loan_performance.count()

duplicate_loans = (
    saved_loan_performance
    .groupBy("loan_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

null_loans = saved_loan_performance.filter(
    F.col("loan_id").isNull()
).count()

print("GOLD TABLE READ-BACK VALIDATION")
print("--------------------------------")
print("Table: workspace.gold.fact_loan_performance")
print("Expected rows: 180")
print("Persisted rows:", saved_count)
print("Duplicate loan IDs:", duplicate_loans)
print("Null loan IDs:", null_loans)

assert saved_count == 180
assert duplicate_loans == 0
assert null_loans == 0

print("\nFACT_LOAN_PERFORMANCE PERSISTENCE PASSED")

saved_loan_performance.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # **Aggregate customer and loan portfolio metrics**

# COMMAND ----------

# Customer portfolio metrics
customer_metrics = (
    spark.table("workspace.gold.dim_customer")
    .agg(
        F.countDistinct("customer_id").alias("total_customers")
    )
)

# Loan portfolio metrics
loan_metrics = (
    spark.table("workspace.gold.dim_loan")
    .agg(
        F.countDistinct("loan_id").alias("total_loans"),
        F.sum("principal_amount").alias("total_principal_disbursed"),
        F.sum(
            F.when(F.col("loan_status") == "ACTIVE", 1).otherwise(0)
        ).alias("active_loans")
    )
)

print("CUSTOMER METRICS")
customer_metrics.show(truncate=False)

print("LOAN METRICS")
loan_metrics.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC **EMI portfolio metrics**

# COMMAND ----------

emi_metrics = (
    spark.table("workspace.gold.fact_emi_delinquency")
    .agg(
        F.count("*").alias("total_scheduled_emis"),

        F.sum("emi_amount").alias("total_scheduled_amount"),

        F.sum("total_successful_paid").alias("total_emi_paid"),

        F.sum("outstanding_amount").alias("total_emi_outstanding"),

        F.sum(
            F.when(F.col("outstanding_amount") > 0, 1).otherwise(0)
        ).alias("outstanding_emi_count"),

        F.sum(
            F.when(F.col("dpd") > 0, 1).otherwise(0)
        ).alias("overdue_emi_count")
    )
)

print("EMI PORTFOLIO METRICS")
emi_metrics.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # **Repayment portfolio metrics**

# COMMAND ----------

repayment_metrics = (
    spark.table("workspace.gold.fact_repayment")
    .agg(
        F.count("*").alias("total_payment_attempts"),

        F.sum(
            F.when(F.col("payment_status") == "SUCCESS", 1).otherwise(0)
        ).alias("successful_payment_attempts"),

        F.sum("failed_attempt_flag").alias("failed_payment_attempts"),

        F.sum("successful_payment_amount").alias("total_cash_received"),

        F.avg(
            F.when(F.col("payment_status") == "SUCCESS", 1.0)
             .otherwise(0.0)
        ).alias("payment_attempt_success_rate")
    )
)

print("REPAYMENT PORTFOLIO METRICS")
repayment_metrics.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # **Loan delinquency metrics**

# COMMAND ----------

delinquency_metrics = (
    spark.table("workspace.gold.fact_loan_performance")
    .agg(
        F.countDistinct("loan_id").alias("total_loans"),

        F.sum(
            F.when(
                F.col("loan_delinquency_status") == "DELINQUENT", 1
            ).otherwise(0)
        ).alias("delinquent_loans"),

        F.sum(
            F.when(
                F.col("loan_delinquency_status") == "NOT_DELINQUENT", 1
            ).otherwise(0)
        ).alias("non_delinquent_loans"),

        F.avg(
            F.when(
                F.col("loan_delinquency_status") == "DELINQUENT", 1.0
            ).otherwise(0.0)
        ).alias("loan_delinquency_rate"),

        F.sum("total_emi_outstanding").alias("total_emi_outstanding"),

        F.sum("overdue_emi_count").alias("total_overdue_emis")
    )
)

print("LOAN DELINQUENCY METRICS")
delinquency_metrics.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Collection portfolio metrics

# COMMAND ----------

collection_metrics = (
    spark.table("workspace.gold.fact_collection_activity")
    .agg(
        F.count("*").alias("total_collection_activities"),

        F.sum("pending_flag").alias("pending_activities"),

        F.sum("escalated_flag").alias("escalated_activities"),

        F.sum(
            F.when(F.col("collection_mode") == "CALL", 1).otherwise(0)
        ).alias("call_activities"),

        F.sum(
            F.when(F.col("collection_mode") == "EMAIL", 1).otherwise(0)
        ).alias("email_activities"),

        F.sum(
            F.when(F.col("collection_mode") == "VISIT", 1).otherwise(0)
        ).alias("visit_activities"),

        F.sum("recovery_amount").alias("total_collection_recovery")
    )
)

print("COLLECTION PORTFOLIO METRICS")
collection_metrics.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### **AGGREGATRE**

# COMMAND ----------

portfolio_summary = (
    customer_metrics
    .crossJoin(loan_metrics)
    .crossJoin(emi_metrics)
    .crossJoin(repayment_metrics)
    .crossJoin(delinquency_metrics)
    .crossJoin(collection_metrics)
)

# Add reporting metadata
portfolio_summary = (
    portfolio_summary
    .withColumn(
        "as_of_date",
        F.lit(AS_OF_DATE).cast("date")
    )
    .withColumn(
        "portfolio_delinquency_rate_pct",
        F.round(F.col("loan_delinquency_rate") * 100, 2)
    )
    .withColumn(
        "payment_attempt_success_rate_pct",
        F.round(F.col("payment_attempt_success_rate") * 100, 2)
    )
    .withColumn(
        "gold_created_at",
        F.current_timestamp()
    )
)

print("Portfolio summary rows:", portfolio_summary.count())
portfolio_summary.show(truncate=False, vertical=True)

# COMMAND ----------

# Remove duplicate metrics already represented by the original aggregates

portfolio_summary_final = portfolio_summary.drop(
    delinquency_metrics["total_loans"],
    delinquency_metrics["total_emi_outstanding"]
)

# Verify column names are unique
column_names = portfolio_summary_final.columns

duplicate_columns = [
    col_name for col_name in set(column_names)
    if column_names.count(col_name) > 1
]

print("Total columns:", len(column_names))
print("Duplicate columns:", duplicate_columns)

assert len(duplicate_columns) == 0
assert portfolio_summary_final.count() == 1

print("\nFINAL PORTFOLIO SUMMARY")
portfolio_summary_final.show(truncate=False, vertical=True)

print("\nPORTFOLIO SUMMARY SCHEMA")
portfolio_summary_final.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC **PORTFOLIO SUMMARY**

# COMMAND ----------

(
    portfolio_summary_final.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.gold_portfolio_summary")
)

print("Successfully persisted: workspace.gold.gold_portfolio_summary")

# COMMAND ----------

saved_portfolio = spark.table(
    "workspace.gold.gold_portfolio_summary"
)

saved_count = saved_portfolio.count()

saved_duplicates = [
    c for c in set(saved_portfolio.columns)
    if saved_portfolio.columns.count(c) > 1
]

print("PORTFOLIO SUMMARY READ-BACK VALIDATION")
print("--------------------------------------")
print("Expected rows: 1")
print("Persisted rows:", saved_count)
print("Total columns:", len(saved_portfolio.columns))
print("Duplicate columns:", saved_duplicates)

assert saved_count == 1
assert len(saved_duplicates) == 0
assert saved_portfolio.first()["total_loans"] == 180

print("\nGOLD PORTFOLIO SUMMARY PERSISTENCE PASSED")
saved_portfolio.show(truncate=False, vertical=True)

# COMMAND ----------

# MAGIC %md
# MAGIC # **DPD bucket aggregation**

# COMMAND ----------

delinquency_bucket_summary = (
    spark.table("workspace.gold.fact_emi_delinquency")

    # Only overdue EMIs
    .filter(F.col("dpd") > 0)

    .groupBy("delinquency_bucket")

    .agg(
        F.countDistinct("loan_id").alias("distinct_delinquent_loans"),

        F.count("*").alias("overdue_emi_count"),

        F.sum("emi_amount").alias("scheduled_emi_amount"),

        F.sum("total_successful_paid").alias("amount_paid"),

        F.sum("outstanding_amount").alias("outstanding_emi_amount"),

        F.max("dpd").alias("maximum_dpd"),

        F.avg("dpd").alias("average_dpd")
    )

    .withColumn(
        "as_of_date",
        F.lit(AS_OF_DATE).cast("date")
    )

    .withColumn(
        "gold_created_at",
        F.current_timestamp()
    )

    .orderBy("maximum_dpd")
)

print("DELINQUENCY BUCKET SUMMARY")
delinquency_bucket_summary.show(truncate=False)

# COMMAND ----------

from pyspark.sql.window import Window

delinquency_totals = (
    delinquency_bucket_summary
    .agg(
        F.sum("outstanding_emi_amount").alias("portfolio_outstanding"),
        F.sum("overdue_emi_count").alias("portfolio_overdue_emis")
    )
)

delinquency_bucket_summary_final = (
    delinquency_bucket_summary
    .crossJoin(delinquency_totals)
    .withColumn(
        "outstanding_exposure_pct",
        F.round(
            F.col("outstanding_emi_amount") /
            F.col("portfolio_outstanding") * 100,
            2
        )
    )
    .withColumn(
        "overdue_emi_share_pct",
        F.round(
            F.col("overdue_emi_count") /
            F.col("portfolio_overdue_emis") * 100,
            2
        )
    )
    .drop("portfolio_outstanding", "portfolio_overdue_emis")
)

print("FINAL DELINQUENCY SUMMARY")
delinquency_bucket_summary_final.orderBy("maximum_dpd").show(truncate=False)

# COMMAND ----------

# Validate the delinquency bucket summary

summary = delinquency_bucket_summary_final.agg(
    F.sum("overdue_emi_count").alias("total_overdue_emis"),
    F.sum("outstanding_emi_amount").alias("total_outstanding"),
    F.sum("outstanding_exposure_pct").alias("exposure_pct_total"),
    F.sum("overdue_emi_share_pct").alias("emi_share_pct_total")
).first()

portfolio = spark.table(
    "workspace.gold.gold_portfolio_summary"
).first()

bucket_count = delinquency_bucket_summary_final.count()

print("DELINQUENCY SUMMARY VALIDATION")
print("------------------------------")
print("DPD buckets:", bucket_count)
print("Overdue EMIs:", summary["total_overdue_emis"])
print("Outstanding exposure:", summary["total_outstanding"])
print("Exposure percentage total:", summary["exposure_pct_total"])
print("EMI percentage total:", summary["emi_share_pct_total"])

assert bucket_count == 4

assert (
    summary["total_overdue_emis"]
    == portfolio["overdue_emi_count"]
)

assert round(float(summary["total_outstanding"]), 2) == round(
    float(portfolio["total_emi_outstanding"]), 2
)

assert abs(float(summary["exposure_pct_total"]) - 100) <= 0.02
assert abs(float(summary["emi_share_pct_total"]) - 100) <= 0.02

# Validate each bucket's DPD boundaries
bucket_rules = {
    "DPD_1_30": (1, 30),
    "DPD_31_60": (31, 60),
    "DPD_61_90": (61, 90),
    "DPD_90_PLUS": (91, None)
}

emi_fact = spark.table("workspace.gold.fact_emi_delinquency")

for bucket, (lower, upper) in bucket_rules.items():
    rows = emi_fact.filter(
        (F.col("delinquency_bucket") == bucket) &
        (F.col("dpd") > 0)
    )

    invalid = rows.filter(
        (F.col("dpd") < lower) |
        (
            (F.col("dpd") > upper)
            if upper is not None
            else F.lit(False)
        )
    ).count()

    assert invalid == 0, f"Invalid DPD values in {bucket}"

print("\nDELINQUENCY SUMMARY VALIDATION PASSED")

# COMMAND ----------

(
    delinquency_bucket_summary_final.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.gold_delinquency_summary")
)

print("Successfully persisted: workspace.gold.gold_delinquency_summary")

# COMMAND ----------

saved_delinquency = spark.table(
    "workspace.gold.gold_delinquency_summary"
)

saved_count = saved_delinquency.count()

duplicate_columns = [
    c for c in set(saved_delinquency.columns)
    if saved_delinquency.columns.count(c) > 1
]

print("DELINQUENCY SUMMARY READ-BACK VALIDATION")
print("----------------------------------------")
print("Expected rows:", 4)
print("Persisted rows:", saved_count)
print("Duplicate columns:", duplicate_columns)

assert saved_count == 4
assert len(duplicate_columns) == 0

print("\nGOLD DELINQUENCY SUMMARY PERSISTENCE PASSED")

saved_delinquency.orderBy("maximum_dpd").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## monthly agg

# COMMAND ----------

monthly_repayment_summary = (
    spark.table("workspace.gold.fact_repayment")

    # Failed attempts have NULL payment dates, so they cannot
    # be assigned to a transaction month.
    .filter(F.col("payment_date").isNotNull())

    .withColumn(
        "payment_year",
        F.year("payment_date")
    )
    .withColumn(
        "payment_month",
        F.month("payment_date")
    )
    .withColumn(
        "month_year",
        F.date_format("payment_date", "yyyy-MM")
    )

    .groupBy(
        "payment_year",
        "payment_month",
        "month_year"
    )

    .agg(
        F.count("*").alias("total_payment_attempts"),

        F.sum(
            F.when(F.col("payment_status") == "SUCCESS", 1)
             .otherwise(0)
        ).alias("successful_payment_attempts"),

        F.sum("failed_attempt_flag").alias("failed_payment_attempts"),

        F.sum("successful_payment_amount").alias("total_cash_received")
    )

    .withColumn(
        "payment_success_rate_pct",
        F.round(
            F.col("successful_payment_attempts") /
            F.col("total_payment_attempts") * 100,
            2
        )
    )

    .withColumn(
        "gold_created_at",
        F.current_timestamp()
    )

    .orderBy("payment_year", "payment_month")
)

print("MONTHLY REPAYMENT SUMMARY")
monthly_repayment_summary.show(100, truncate=False)

# COMMAND ----------

# Reconcile monthly aggregation with the full repayment fact

monthly_totals = monthly_repayment_summary.agg(
    F.sum("total_payment_attempts").alias("dated_attempts"),
    F.sum("successful_payment_attempts").alias("dated_successful_attempts"),
    F.sum("failed_payment_attempts").alias("dated_failed_attempts"),
    F.sum("total_cash_received").alias("monthly_cash_received")
).first()

full_repayment = spark.table(
    "workspace.gold.fact_repayment"
).agg(
    F.count("*").alias("all_attempts"),
    F.sum("successful_payment_amount").alias("all_cash_received"),
    F.sum(
        F.when(F.col("payment_date").isNull(), 1).otherwise(0)
    ).alias("undated_attempts")
).first()

print("MONTHLY RECONCILIATION")
print("----------------------")
print("Dated attempts:", monthly_totals["dated_attempts"])
print("Successful attempts:", monthly_totals["dated_successful_attempts"])
print("Failed attempts:", monthly_totals["dated_failed_attempts"])
print("Undated attempts:", full_repayment["undated_attempts"])
print("All attempts:", full_repayment["all_attempts"])
print("Monthly cash:", monthly_totals["monthly_cash_received"])
print("Full fact cash:", full_repayment["all_cash_received"])

assert monthly_totals["dated_attempts"] == 1150
assert monthly_totals["dated_successful_attempts"] == 1150
assert monthly_totals["dated_failed_attempts"] == 0
assert full_repayment["undated_attempts"] == 94
assert full_repayment["all_attempts"] == 1244

assert round(float(monthly_totals["monthly_cash_received"]), 2) == round(
    float(full_repayment["all_cash_received"]), 2
)

print("\nMONTHLY REPAYMENT RECONCILIATION PASSED")

# COMMAND ----------

from pyspark.sql.window import Window

monthly_window = Window.orderBy("payment_year", "payment_month")

monthly_repayment_summary_final = (
    monthly_repayment_summary

    .withColumn(
        "previous_month_cash",
        F.lag("total_cash_received").over(monthly_window)
    )

    .withColumn(
        "cash_change_amount",
        F.round(
            F.col("total_cash_received") -
            F.col("previous_month_cash"),
            2
        )
    )

    .withColumn(
        "cash_change_pct",
        F.when(
            F.col("previous_month_cash") > 0,
            F.round(
                (
                    F.col("total_cash_received") -
                    F.col("previous_month_cash")
                ) / F.col("previous_month_cash") * 100,
                2
            )
        )
    )

    .orderBy("payment_year", "payment_month")
)

print("MONTHLY REPAYMENT TREND")
monthly_repayment_summary_final.show(100, truncate=False)

# COMMAND ----------

# Monthly repayment trend validation

monthly_validation = monthly_repayment_summary_final.agg(
    F.count("*").alias("month_count"),
    F.sum("total_payment_attempts").alias("total_attempts"),
    F.sum("successful_payment_attempts").alias("successful_attempts"),
    F.sum("failed_payment_attempts").alias("failed_attempts"),
    F.sum("total_cash_received").alias("total_cash_received")
).first()

print("MONTHLY TREND VALIDATION")
print("------------------------")
print("Months:", monthly_validation["month_count"])
print("Dated attempts:", monthly_validation["total_attempts"])
print("Successful attempts:", monthly_validation["successful_attempts"])
print("Failed attempts:", monthly_validation["failed_attempts"])
print("Cash received:", monthly_validation["total_cash_received"])

assert monthly_validation["month_count"] == 13
assert monthly_validation["total_attempts"] == 1150
assert monthly_validation["successful_attempts"] == 1150
assert monthly_validation["failed_attempts"] == 0

assert round(float(monthly_validation["total_cash_received"]), 2) == 45889347.72

assert (
    monthly_repayment_summary_final
    .filter(
        (F.col("payment_year") == 2025) &
        (F.col("payment_month") == 11)
    )
    .select("previous_month_cash")
    .first()[0] is None
)

print("\nMONTHLY TREND VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold repayment summary

# COMMAND ----------

(
    monthly_repayment_summary_final.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.gold_monthly_repayment_summary")
)

print("Successfully persisted: workspace.gold.gold_monthly_repayment_summary")

# COMMAND ----------

saved_monthly_repayment = spark.table(
    "workspace.gold.gold_monthly_repayment_summary"
)

saved_count = saved_monthly_repayment.count()

duplicate_columns = [
    c for c in set(saved_monthly_repayment.columns)
    if saved_monthly_repayment.columns.count(c) > 1
]

print("MONTHLY REPAYMENT READ-BACK VALIDATION")
print("--------------------------------------")
print("Expected months:", 13)
print("Persisted months:", saved_count)
print("Duplicate columns:", duplicate_columns)

assert saved_count == 13
assert len(duplicate_columns) == 0

print("\nGOLD MONTHLY REPAYMENT PERSISTENCE PASSED")

saved_monthly_repayment.orderBy(
    "payment_year", "payment_month"
).show(100, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # collection activity summ

# COMMAND ----------

collection_activity_summary = (
    spark.table("workspace.gold.fact_collection_activity")
    .groupBy(
        "collection_mode",
        "collection_status"
    )
    .agg(
        F.countDistinct("collection_id").alias("total_activities"),

        F.countDistinct("loan_id").alias("distinct_loans"),

        F.sum("pending_flag").alias("pending_activities"),

        F.sum("escalated_flag").alias("escalated_activities"),

        F.sum("recovery_amount").alias("total_recovery_amount")
    )
    .withColumn(
        "as_of_date",
        F.lit(AS_OF_DATE).cast("date")
    )
    .withColumn(
        "gold_created_at",
        F.current_timestamp()
    )
    .orderBy("collection_mode", "collection_status")
)

print("COLLECTION ACTIVITY BY CHANNEL AND STATUS")
collection_activity_summary.show(truncate=False)

# COMMAND ----------

collection_risk_summary = (
    spark.table("workspace.gold.fact_collection_activity")
    .alias("c")

    .join(
        spark.table("workspace.gold.fact_loan_performance")
        .select(
            "loan_id",
            "loan_delinquency_status",
            "loan_delinquency_bucket",
            "max_dpd",
            "total_emi_outstanding"
        ).alias("l"),
        on="loan_id",
        how="left"
    )

    .groupBy(
        "loan_delinquency_status",
        "loan_delinquency_bucket"
    )

    .agg(
        F.countDistinct("collection_id").alias("total_activities"),

        F.countDistinct("loan_id").alias("distinct_loans"),

        F.sum("pending_flag").alias("pending_activities"),

        F.sum("escalated_flag").alias("escalated_activities"),

        F.sum("recovery_amount").alias("total_recovery_amount"),

        F.max("max_dpd").alias("maximum_loan_dpd")
    )

    .withColumn(
        "as_of_date",
        F.lit(AS_OF_DATE).cast("date")
    )

    .withColumn(
        "gold_created_at",
        F.current_timestamp()
    )

    .orderBy("loan_delinquency_bucket")
)

print("COLLECTION ACTIVITY BY DELINQUENCY SEVERITY")
collection_risk_summary.show(truncate=False)

# COMMAND ----------

# Collection risk aggregation validation

risk_metrics = collection_risk_summary.agg(
    F.sum("total_activities").alias("total_activities"),
    F.sum("pending_activities").alias("pending_activities"),
    F.sum("escalated_activities").alias("escalated_activities"),
    F.sum("total_recovery_amount").alias("total_recovery")
).first()

source_count = spark.table(
    "workspace.gold.fact_collection_activity"
).count()

duplicate_groups = (
    collection_risk_summary
    .groupBy(
        "loan_delinquency_status",
        "loan_delinquency_bucket"
    )
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("COLLECTION RISK VALIDATION")
print("--------------------------")
print("Source activities:", source_count)
print("Aggregated activities:", risk_metrics["total_activities"])
print("Pending activities:", risk_metrics["pending_activities"])
print("Escalated activities:", risk_metrics["escalated_activities"])
print("Duplicate groups:", duplicate_groups)
print("Recovery amount:", risk_metrics["total_recovery"])

assert risk_metrics["total_activities"] == source_count == 258
assert risk_metrics["pending_activities"] == 129
assert risk_metrics["escalated_activities"] == 129
assert duplicate_groups == 0

assert round(float(risk_metrics["total_recovery"]), 2) == 0.00

print("\nCOLLECTION RISK VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC persist

# COMMAND ----------

(
    collection_risk_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.gold_collection_risk_summary")
)

print("Persisted: workspace.gold.gold_collection_risk_summary")

# COMMAND ----------

# DBTITLE 1,Persist gold_collection_activity_summary
# ------------------------------------------------------------
# PERSIST COLLECTION ACTIVITY SUMMARY
# ------------------------------------------------------------
# Persists the collection_activity_summary aggregation built
# in the "collection activity summ" section above, using the
# same write pattern as the other Gold summary tables. This
# cell makes the notebook fully self-contained: previously the
# workspace.gold.gold_collection_activity_summary table was
# only persisted from an ad-hoc session execution.

(
    collection_activity_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "workspace.gold.gold_collection_activity_summary"
    )
)

print("Persisted: workspace.gold.gold_collection_activity_summary")

# COMMAND ----------

saved_collection_activity = spark.table(
    "workspace.gold.gold_collection_activity_summary"
)

saved_collection_risk = spark.table(
    "workspace.gold.gold_collection_risk_summary"
)

activity_count = saved_collection_activity.count()
risk_count = saved_collection_risk.count()

print("COLLECTION GOLD TABLE VALIDATION")
print("--------------------------------")
print("Activity summary rows:", activity_count)
print("Expected activity summary rows:", 6)
print("Risk summary rows:", risk_count)
print("Expected risk summary rows:", 4)

assert activity_count == 6
assert risk_count == 4

assert saved_collection_activity.agg(
    F.sum("total_activities")
).first()[0] == 258

assert saved_collection_risk.agg(
    F.sum("total_activities")
).first()[0] == 258

print("\nBOTH COLLECTION GOLD TABLES PERSISTED SUCCESSFULLY")

print("\nCHANNEL AND STATUS SUMMARY")
saved_collection_activity.show(truncate=False)

print("\nDELINQUENCY RISK SUMMARY")
saved_collection_risk.show(truncate=False)

# COMMAND ----------

