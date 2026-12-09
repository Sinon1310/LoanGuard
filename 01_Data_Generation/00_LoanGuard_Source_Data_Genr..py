# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC workspace.default.loanguard_source;

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.default;

# COMMAND ----------

import csv
import os
import random
import calendar

from datetime import date, datetime, timedelta

random.seed(42)

BASE_PATH = "/Volumes/workspace/default/loanguard_source"

AS_OF_DATE = date(2026, 11, 2)

os.makedirs(BASE_PATH, exist_ok=True)

print("LoanGuard data generation initialized.")
print("Output location:", BASE_PATH)
print("Reporting date:", AS_OF_DATE)

# COMMAND ----------

def random_date(start_date, end_date):
    days = (end_date - start_date).days
    return start_date + timedelta(
        days=random.randint(0, days)
    )


def write_csv(filename, records):

    if not records:
        raise ValueError(f"No records to write: {filename}")

    filepath = os.path.join(BASE_PATH, filename)

    with open(filepath, "w", newline="") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=records[0].keys()
        )

        writer.writeheader()
        writer.writerows(records)

    print(f"Created {filename}: {len(records)} records")

# COMMAND ----------

first_names = [
    "Rahul", "Priya", "Amit", "Neha", "Rohan",
    "Sneha", "Arjun", "Kavya", "Vikram", "Ananya"
]

last_names = [
    "Sharma", "Patel", "Khan", "Joshi", "Mehta",
    "Desai", "Nair", "Reddy", "Gupta", "Pillai"
]

cities = [
    "Mumbai", "Pune", "Delhi", "Bengaluru",
    "Hyderabad", "Chennai", "Ahmedabad", "Kolkata"
]

employment_types = [
    "SALARIED", "SELF_EMPLOYED", "BUSINESS"
]

customers = []

for i in range(1, 201):

    dob = random_date(
        date(1970, 1, 1),
        date(2002, 12, 31)
    )

    customers.append({
        "customer_id": f"C{i:04d}",
        "customer_name": (
            random.choice(first_names) + " " +
            random.choice(last_names)
        ),
        "date_of_birth": dob.isoformat(),
        "city": random.choice(cities),
        "employment_type": random.choice(employment_types),
        "annual_income": round(
            random.uniform(300000, 2500000), 2
        ),
        "customer_since": random_date(
            date(2018, 1, 1),
            date(2025, 12, 31)
        ).isoformat()
    })

write_csv("customers.csv", customers)

# COMMAND ----------

loan_types = [
    "PERSONAL", "HOME", "VEHICLE"
]

applications = []

for i in range(1, 261):

    requested_amount = random.randint(
        100000, 2000000
    )

    if i <= 180:
        status = "APPROVED"
        approved_amount = round(
            requested_amount * random.uniform(0.7, 1.0), 2
        )

    elif i <= 230:
        status = "REJECTED"
        approved_amount = 0

    else:
        status = "PENDING"
        approved_amount = 0

    applications.append({
        "application_id": f"APP{i:04d}",
        "customer_id": random.choice(customers)["customer_id"],
        "loan_type": random.choice(loan_types),
        "requested_amount": requested_amount,
        "application_date": random_date(
            date(2025, 10, 1),
            date(2026, 3, 31)
        ).isoformat(),
        "approval_status": status,
        "approved_amount": approved_amount
    })

write_csv("loan_applications.csv", applications)

# COMMAND ----------

approved_applications = [
    app for app in applications
    if app["approval_status"] == "APPROVED"
]

print("Approved applications:", len(approved_applications))

# COMMAND ----------


loan_accounts = []

for i, app in enumerate(approved_applications, start=1):

    application_date = date.fromisoformat(
        app["application_date"]
    )

    # Disbursement must happen on or after application date
    earliest_disbursement = application_date
    latest_disbursement = date(2026, 4, 30)

    disbursement_date = random_date(
        earliest_disbursement,
        latest_disbursement
    )

    loan_accounts.append({
        "loan_id": f"LN{i:04d}",
        "application_id": app["application_id"],
        "customer_id": app["customer_id"],
        "loan_type": app["loan_type"],
        "principal_amount": app["approved_amount"],
        "interest_rate": round(
            random.uniform(8.0, 16.0), 2
        ),
        "tenure_months": random.choice([12, 24, 36]),
        "disbursement_date": disbursement_date.isoformat(),
        "loan_status": "ACTIVE"
    })

write_csv("loan_accounts.csv", loan_accounts)


# COMMAND ----------

# MAGIC %md
# MAGIC ## validation

# COMMAND ----------

application_dates = {
    app["application_id"]: date.fromisoformat(app["application_date"])
    for app in applications
}

invalid_disbursements = [
    loan for loan in loan_accounts
    if date.fromisoformat(loan["disbursement_date"])
    < application_dates[loan["application_id"]]
]

print("Total loan accounts:", len(loan_accounts))
print("Invalid disbursement dates:", len(invalid_disbursements))

assert len(invalid_disbursements) == 0

print("SOURCE DATE VALIDATION PASSED")

# COMMAND ----------

def add_months(d, months):

    month_index = d.month - 1 + months

    year = d.year + month_index // 12
    month = month_index % 12 + 1

    day = min(
        d.day,
        calendar.monthrange(year, month)[1]
    )

    return date(year, month, day)


emi_schedules = []

for loan in loan_accounts:

    principal = float(loan["principal_amount"])
    annual_rate = float(loan["interest_rate"])
    tenure = int(loan["tenure_months"])

    monthly_rate = annual_rate / 1200

    if monthly_rate == 0:
        monthly_emi = principal / tenure
    else:
        monthly_emi = (
            principal * monthly_rate *
            (1 + monthly_rate) ** tenure
        ) / (
            (1 + monthly_rate) ** tenure - 1
        )

    outstanding = principal

    disbursement_date = date.fromisoformat(
        loan["disbursement_date"]
    )

    for installment in range(1, 7):

        due_date = add_months(
            disbursement_date, installment
        )

        interest_due = round(
            outstanding * monthly_rate, 2
        )

        emi_amount = round(monthly_emi, 2)

        principal_due = round(
            emi_amount - interest_due, 2
        )

        if installment == tenure:
            principal_due = outstanding
            emi_amount = round(
                principal_due + interest_due, 2
            )

        outstanding = round(
            outstanding - principal_due, 2
        )

        emi_schedules.append({
            "emi_id": (
                f"{loan['loan_id']}_EMI{installment:02d}"
            ),
            "loan_id": loan["loan_id"],
            "installment_number": installment,
            "due_date": due_date.isoformat(),
            "principal_due": principal_due,
            "interest_due": interest_due,
            "emi_amount": emi_amount
        })

write_csv("emi_schedule.csv", emi_schedules)

# COMMAND ----------

repayments = []

for emi in emi_schedules:

    due_date = date.fromisoformat(emi["due_date"])

    available_days = max(
        0, (AS_OF_DATE - due_date).days
    )

    emi_amount = float(emi["emi_amount"])

    scenario = random.choices(
        ["ON_TIME", "LATE", "PARTIAL", "UNPAID"],
        weights=[55, 20, 15, 10],
        k=1
    )[0]

    loan_id = emi["loan_id"]
    emi_id = emi["emi_id"]

    if scenario == "ON_TIME":

        payment_date = due_date + timedelta(
            days=random.randint(0, min(2, available_days))
        )

        amount = emi_amount

        repayments.append({
            "payment_id": f"PAY{len(repayments)+1:06d}",
            "emi_id": emi_id,
            "loan_id": loan_id,
            "payment_date": payment_date.isoformat(),
            "amount_paid": amount,
            "payment_status": "SUCCESS"
        })

    elif scenario == "LATE" and available_days >= 1:

        payment_date = due_date + timedelta(
            days=random.randint(1, min(30, available_days))
        )

        repayments.append({
            "payment_id": f"PAY{len(repayments)+1:06d}",
            "emi_id": emi_id,
            "loan_id": loan_id,
            "payment_date": payment_date.isoformat(),
            "amount_paid": emi_amount,
            "payment_status": "SUCCESS"
        })

    elif scenario == "PARTIAL":

        total_paid = round(
            emi_amount * random.uniform(0.5, 0.9), 2
        )

        first_payment = round(total_paid * 0.6, 2)
        second_payment = round(total_paid - first_payment, 2)

        payment_date_1 = due_date + timedelta(
            days=random.randint(0, min(5, available_days))
        )

        payment_date_2 = due_date + timedelta(
            days=random.randint(0, available_days)
        )

        for payment_date, amount in [
            (payment_date_1, first_payment),
            (payment_date_2, second_payment)
        ]:

            repayments.append({
                "payment_id": f"PAY{len(repayments)+1:06d}",
                "emi_id": emi_id,
                "loan_id": loan_id,
                "payment_date": payment_date.isoformat(),
                "amount_paid": amount,
                "payment_status": "SUCCESS"
            })

    else:

        repayments.append({
            "payment_id": f"PAY{len(repayments)+1:06d}",
            "emi_id": emi_id,
            "loan_id": loan_id,
            "payment_date": "",
            "amount_paid": 0.00,
            "payment_status": "FAILED"
        })


write_csv("loan_repayments.csv", repayments)

# COMMAND ----------

collections = []

for emi in emi_schedules:

    due_date = date.fromisoformat(emi["due_date"])

    if due_date > AS_OF_DATE:
        continue

    successful_payments = [
        p for p in repayments
        if (
            p["emi_id"] == emi["emi_id"]
            and p["payment_status"] == "SUCCESS"
        )
    ]

    total_paid = sum(
        float(p["amount_paid"])
        for p in successful_payments
    )

    outstanding_emi = round(
        float(emi["emi_amount"]) - total_paid, 2
    )

    if outstanding_emi > 0:

        followup_date = due_date + timedelta(
            days=random.randint(
                1,
                max(1, (AS_OF_DATE - due_date).days)
            )
        )

        collections.append({
            "collection_id": f"COL{len(collections)+1:05d}",
            "loan_id": emi["loan_id"],
            "followup_date": followup_date.isoformat(),
            "collection_mode": random.choice(
                ["CALL", "EMAIL", "VISIT"]
            ),
            "recovery_amount": 0.00,
            "collection_status": random.choice(
                ["PENDING", "ESCALATED"]
            )
        })


write_csv("collections.csv", collections)

# COMMAND ----------

LANDING_PATH = "/Volumes/workspace/default/loanguard_source/landing/"

for file in dbutils.fs.ls(LANDING_PATH):
    print(file.name, file.size)

# COMMAND ----------

# MAGIC %md
# MAGIC ## **TESTING**

# COMMAND ----------

print("LOANGUARD SOURCE DATA VALIDATION")
print("-" * 45)

expected_files = [
    "customers.csv",
    "loan_applications.csv",
    "loan_accounts.csv",
    "emi_schedule.csv",
    "loan_repayments.csv",
    "collections.csv"
]

for filename in expected_files:

    filepath = os.path.join(BASE_PATH, filename)

    if os.path.exists(filepath):
        print(f"SUCCESS: {filename}")
    else:
        print(f"MISSING: {filename}")

print("-" * 45)
print("Total source files:", len(os.listdir(BASE_PATH)))

# COMMAND ----------

from pathlib import Path

BASE_PATH = "/Volumes/workspace/default/loanguard_source"

folders = [
    "landing",
    "archive",
    "quarantine",
    "reference"
]

for folder in folders:
    dbutils.fs.mkdirs(f"{BASE_PATH}/{folder}")

print("LoanGuard storage directories created.")

# COMMAND ----------

source_files = [
    "customers.csv",
    "loan_applications.csv",
    "loan_accounts.csv",
    "emi_schedule.csv",
    "loan_repayments.csv",
    "collections.csv"
]

for filename in source_files:

    source = f"{BASE_PATH}/{filename}"
    destination = f"{BASE_PATH}/landing/{filename}"

    dbutils.fs.mv(source, destination)

    print(f"Moved: {filename}")

print("All source files organized.")

# COMMAND ----------

for folder in folders:

    print(f"\n{folder.upper()}")

    files = dbutils.fs.ls(f"{BASE_PATH}/{folder}")

    for file in files:
        print("   ", file.name)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.bronze;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.silver;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.gold;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.audit;

# COMMAND ----------

BASE_PATH = "/Volumes/workspace/default/loanguard_source"

folders = [
    "landing",
    "archive",
    "quarantine",
    "reference"
]

for folder in folders:
    dbutils.fs.mkdirs(f"{BASE_PATH}/{folder}")

print("Storage directories created successfully.")

# COMMAND ----------

source_files = [
    "customers.csv",
    "loan_applications.csv",
    "loan_accounts.csv",
    "emi_schedule.csv",
    "loan_repayments.csv",
    "collections.csv"
]

for filename in source_files:

    source = f"{BASE_PATH}/{filename}"
    destination = f"{BASE_PATH}/landing/{filename}"

    dbutils.fs.mv(source, destination)

    print(f"Moved: {filename}")

print("All source files organized.")

# COMMAND ----------

BASE_PATH = "/Volumes/workspace/default/loanguard_source"

print("ROOT DIRECTORY")
for f in dbutils.fs.ls(BASE_PATH):
    print(f.path)

print("\nLANDING DIRECTORY")
for f in dbutils.fs.ls(f"{BASE_PATH}/landing"):
    print(f.path)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.bronze;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.silver;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.gold;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.audit;

# COMMAND ----------

landing_path = "/Volumes/workspace/default/loanguard_source/landing"

files = dbutils.fs.ls(landing_path)

for file in files:
    print(file.name, file.size, "bytes")

assert len(files) == 6

print("Total files:", len(files))
print("SOURCE VALIDATION PASSED")

# COMMAND ----------

import csv
import os

LANDING_PATH = "/Volumes/workspace/default/loanguard_source/landing/"

expected_counts = {
    "customers.csv": 200,
    "loan_applications.csv": 260,
    "loan_accounts.csv": 180,
    "emi_schedule.csv": 1080,
    "loan_repayments.csv": 1240,
    "collections.csv": 251
}

for filename, expected in expected_counts.items():
    file_path = LANDING_PATH + filename

    with open(file_path, "r", newline="") as f:
        actual = sum(1 for _ in csv.DictReader(f))

    status = "PASS" if actual == expected else "CHECK"

    print(
        f"{filename}: Expected={expected}, "
        f"Actual={actual}, Status={status}"
    )

# COMMAND ----------

LANDING_PATH = "/Volumes/workspace/default/loanguard_source/landing/"

def write_csv(filename, rows):
    file_path = LANDING_PATH + filename

    if not rows:
        raise ValueError(f"No records generated for {filename}")

    with open(file_path, "w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=rows[0].keys()
        )
        writer.writeheader()
        writer.writerows(rows)

    print(f"Created {filename}: {len(rows)} records")

# COMMAND ----------

application_lookup = {
    app["application_id"]: app
    for app in applications
}

invalid_accounts = []

for loan in loan_accounts:
    app = application_lookup.get(loan["application_id"])

    if app is None:
        invalid_accounts.append(loan["loan_id"])
        continue

    if loan["customer_id"] != app["customer_id"]:
        invalid_accounts.append(loan["loan_id"])
        continue

    if date.fromisoformat(loan["disbursement_date"]) < \
       date.fromisoformat(app["application_date"]):
        invalid_accounts.append(loan["loan_id"])

print("Loan accounts:", len(loan_accounts))
print("Invalid loan accounts:", len(invalid_accounts))

assert len(invalid_accounts) == 0
print("CROSS-ENTITY VALIDATION PASSED")

# COMMAND ----------

# DBTITLE 1,Cell 32
print("Customers:", len(customers))
print("Applications:", len(applications))
print("Loan accounts:", len(loan_accounts))
print("EMI schedules:", len(emi_schedules))
print("Repayments:", len(repayments))
print("Collections:", len(collections))

# COMMAND ----------

# DBTITLE 1,Cell 33
print("Repayment records:", len(repayments))
print(
    "Unique payment IDs:",
    len({r["payment_id"] for r in repayments})
)

print("Collection records:", len(collections))
print(
    "Unique collection IDs:",
    len({r["collection_id"] for r in collections})
)

# COMMAND ----------

# Build reference sets
customer_ids = {r["customer_id"] for r in customers}
application_ids = {r["application_id"] for r in applications}
loan_ids = {r["loan_id"] for r in loan_accounts}
emi_ids = {r["emi_id"] for r in emi_schedules}

# Validate relationships
invalid_applications = [
    r for r in applications
    if r["customer_id"] not in customer_ids
]

invalid_accounts = [
    r for r in loan_accounts
    if r["application_id"] not in application_ids
    or r["customer_id"] not in customer_ids
]

invalid_emi = [
    r for r in emi_schedules
    if r["loan_id"] not in loan_ids
]

invalid_repayments = [
    r for r in repayments
    if r["emi_id"] not in emi_ids
    or r["loan_id"] not in loan_ids
]

invalid_collections = [
    r for r in collections
    if r["loan_id"] not in loan_ids
]

print("Invalid applications:", len(invalid_applications))
print("Invalid loan accounts:", len(invalid_accounts))
print("Invalid EMI schedules:", len(invalid_emi))
print("Invalid repayments:", len(invalid_repayments))
print("Invalid collections:", len(invalid_collections))

assert all(len(x) == 0 for x in [
    invalid_applications,
    invalid_accounts,
    invalid_emi,
    invalid_repayments,
    invalid_collections
])

print("ALL SOURCE RELATIONSHIPS PASSED")

# COMMAND ----------

from pathlib import Path
import csv

LANDING_PATH = "/Volumes/workspace/default/loanguard_source/landing/"

datasets = {
    "customers.csv": customers,
    "loan_applications.csv": applications,
    "loan_accounts.csv": loan_accounts,
    "emi_schedule.csv": emi_schedules,
    "loan_repayments.csv": repayments,
    "collections.csv": collections
}

for filename, records in datasets.items():

    file_path = LANDING_PATH + filename

    with open(file_path, "w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=records[0].keys()
        )
        writer.writeheader()
        writer.writerows(records)

    print(f"Written {filename}: {len(records)} records")

print("ALL SIX SOURCE FILES WRITTEN")

# COMMAND ----------

