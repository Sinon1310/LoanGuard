# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from datetime import datetime, timezone

# Project configuration
CATALOG = "workspace"

BRONZE_SCHEMA = "bronze"

SOURCE_PATH = (
    "/Volumes/workspace/default/"
    "loanguard_source/landing/"
)

# Initial ingestion strategy
WRITE_MODE = "overwrite"

# ------------------------------------------------------------
# INGESTION BATCH ID (WIDGET WITH GENERATED FALLBACK)
# ------------------------------------------------------------
# Idempotent widget pattern (same as the Silver and Gold
# notebooks and the Production Run Configuration): a BATCH_ID
# supplied by a job or a prior execution (pre-set widget) is
# never overridden. When no value is supplied, a fresh
# identifier is generated so standalone notebook runs keep
# working.

if "BATCH_ID" not in dbutils.widgets.getAll():
    dbutils.widgets.text(
        "BATCH_ID",
        datetime.now(
            timezone.utc
        ).strftime("%Y%m%d_%H%M%S"),
        "Batch Id"
    )

BATCH_ID = dbutils.widgets.get("BATCH_ID").strip()

assert BATCH_ID, "BATCH_ID must not be empty."

print("LoanGuard Bronze Ingestion")
print("-" * 40)
print("Catalog:", CATALOG)
print("Schema:", BRONZE_SCHEMA)
print("Source:", SOURCE_PATH)
print("Batch ID:", BATCH_ID)

# COMMAND ----------

# Cell 2 – Define source schemas

def create_raw_schema(columns):

    return StructType([
        StructField(column, StringType(), True)
        for column in columns
    ])


SOURCE_SCHEMAS = {

    "customers": create_raw_schema([
        "customer_id",
        "customer_name",
        "date_of_birth",
        "city",
        "employment_type",
        "annual_income",
        "customer_since"
    ]),

    "loan_applications": create_raw_schema([
        "application_id",
        "customer_id",
        "loan_type",
        "requested_amount",
        "application_date",
        "approval_status",
        "approved_amount"
    ]),

    "loan_accounts": create_raw_schema([
        "loan_id",
        "application_id",
        "customer_id",
        "loan_type",
        "principal_amount",
        "interest_rate",
        "tenure_months",
        "disbursement_date",
        "loan_status"
    ]),

    "emi_schedule": create_raw_schema([
        "emi_id",
        "loan_id",
        "installment_number",
        "due_date",
        "principal_due",
        "interest_due",
        "emi_amount"
    ]),

    "loan_repayments": create_raw_schema([
        "payment_id",
        "emi_id",
        "loan_id",
        "payment_date",
        "amount_paid",
        "payment_status"
    ]),

    "collections": create_raw_schema([
        "collection_id",
        "loan_id",
        "followup_date",
        "collection_mode",
        "recovery_amount",
        "collection_status"
    ])
}

print("Source schemas defined successfully.")
print("-" * 45)

for dataset, schema in SOURCE_SCHEMAS.items():

    print(f"\n{dataset.upper()}")

    for field in schema.fields:
        print(f"  {field.name}: {field.dataType}")

# COMMAND ----------

INGESTION_CONFIG = {

    "customers": {
        "file": "customers.csv",
        "table": "bronze_customers"
    },

    "loan_applications": {
        "file": "loan_applications.csv",
        "table": "bronze_loan_applications"
    },

    "loan_accounts": {
        "file": "loan_accounts.csv",
        "table": "bronze_loan_accounts"
    },

    "emi_schedule": {
        "file": "emi_schedule.csv",
        "table": "bronze_emi_schedule"
    },

    "loan_repayments": {
        "file": "loan_repayments.csv",
        "table": "bronze_loan_repayments"
    },

    "collections": {
        "file": "collections.csv",
        "table": "bronze_collections"
    }
}

print("Ingestion configuration created.")

for dataset, config in INGESTION_CONFIG.items():

    print(
        dataset,
        "->",
        config["file"],
        "->",
        config["table"]
    )

# COMMAND ----------


# Cell 4 – Unity Catalog compatible ingestion function

def ingest_to_bronze(
    dataset_name,
    file_name,
    target_table,
    source_schema,
    batch_id
):

    print(f"\nStarting ingestion: {dataset_name}")

    source_file = SOURCE_PATH + file_name

    # Read source CSV
    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(source_schema)
        .load(source_file)
    )

    # Capture source metadata before writing
    df = (
        df
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )

    # Calculate row count
    row_count = df.count()

    full_table_name = (
        f"{CATALOG}.{BRONZE_SCHEMA}.{target_table}"
    )

    # Write as Delta
    (
        df.write
        .format("delta")
        .mode(WRITE_MODE)
        .option("overwriteSchema", "true")
        .saveAsTable(full_table_name)
    )

    result = {
        "dataset": dataset_name,
        "target_table": full_table_name,
        "row_count": row_count,
        "batch_id": batch_id,
        "status": "SUCCESS"
    }

    print(f"Successfully ingested: {dataset_name}")
    print(f"Target table: {full_table_name}")
    print(f"Rows ingested: {row_count}")

    return result


# COMMAND ----------

# MAGIC %md
# MAGIC ## **final ingestion**

# COMMAND ----------

ingestion_results = []

for dataset_name, config in INGESTION_CONFIG.items():

    result = ingest_to_bronze(
        dataset_name=dataset_name,
        file_name=config["file"],
        target_table=config["table"],
        source_schema=SOURCE_SCHEMAS[dataset_name],
        batch_id=BATCH_ID
    )

    ingestion_results.append(result)

display(spark.createDataFrame(ingestion_results))

# COMMAND ----------

# Cell 8 – Prepare audit records from persisted Bronze tables

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

audit_schema = StructType([
    StructField("batch_id", StringType(), False),
    StructField("dataset_name", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("row_count", LongType(), False),
    StructField("status", StringType(), False),
    StructField("execution_timestamp", TimestampType(), False)
])

audit_records = []

for dataset_name, config in INGESTION_CONFIG.items():

    table_name = (
        f"{CATALOG}.{BRONZE_SCHEMA}."
        f"{config['table']}"
    )

    bronze_df = spark.table(table_name)

    metrics = bronze_df.agg(
        F.count("*").alias("row_count"),
        F.max("_batch_id").alias("batch_id"),
        F.max("_ingested_at").alias("execution_timestamp")
    ).first()

    audit_records.append((
        metrics["batch_id"],
        dataset_name,
        table_name,
        int(metrics["row_count"]),
        "SUCCESS",
        metrics["execution_timestamp"]
    ))

audit_df = spark.createDataFrame(
    audit_records,
    schema=audit_schema
)

display(audit_df)

# COMMAND ----------

# DBTITLE 1,Cell 9 – Persist audit records
# Cell 9 – Persist audit records

AUDIT_TABLE = "workspace.audit.bronze_ingestion_audit"

# Remove existing records for this batch before retrying
if spark.catalog.tableExists(AUDIT_TABLE):

    spark.sql(f"""
        DELETE FROM {AUDIT_TABLE}
        WHERE batch_id = '{BATCH_ID}'
    """)

# Append current execution records
(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(AUDIT_TABLE)
)

print("Audit records persisted successfully.")
print("Audit table:", AUDIT_TABLE)
print("Records written:", audit_df.count())

# COMMAND ----------

# DBTITLE 1,Cell 10
# Cell 10 – Verify audit records

audit_history = spark.table(
    "workspace.audit.bronze_ingestion_audit"
)

# The persisted records carry the batch id stamped in the Bronze
# tables, which can differ from the session BATCH_ID when only
# part of the notebook is re-run after a kernel restart.
persisted_batch_id = audit_df.select("batch_id").first()["batch_id"]

current_batch = (
    audit_history
    .filter(F.col("batch_id") == persisted_batch_id)
    .orderBy("dataset_name")
)

display(current_batch)

assert current_batch.count() == 6

print("AUDIT VALIDATION PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC # validation of the bronzee

# COMMAND ----------

from pyspark.sql import functions as F

expected_counts = {
    "bronze_customers": 200,
    "bronze_loan_applications": 260,
    "bronze_loan_accounts": 180,
    "bronze_emi_schedule": 1080,
    "bronze_loan_repayments": 1244,
    "bronze_collections": 258
}

for table, expected in expected_counts.items():
    df = spark.table(f"workspace.bronze.{table}")

    actual = df.count()
    batches = [
        r["_batch_id"]
        for r in df.select("_batch_id").distinct().collect()
    ]

    print(
        f"{table}: rows={actual}, batches={batches}"
    )

    assert actual == expected
    assert batches == [BATCH_ID]

print("FINAL BRONZE RECONCILIATION PASSED")

# COMMAND ----------

