# Databricks notebook source
# MAGIC %md
# MAGIC # LoanGuard — Curated Analytics Validation
# MAGIC
# MAGIC ## Objective
# MAGIC Validate the correctness, uniqueness, consistency and financial
# MAGIC reconciliation of all curated analytics views.
# MAGIC
# MAGIC ## Validation Scope
# MAGIC 1. Customer 360
# MAGIC 2. Portfolio KPIs
# MAGIC 3. Collection Priority
# MAGIC 4. Loan Risk Profile
# MAGIC 5. Repayment Performance
# MAGIC
# MAGIC ## Source of Truth
# MAGIC Validated Gold tables in workspace.gold.
# MAGIC
# MAGIC ## Reporting Date
# MAGIC 2026-11-02
# MAGIC
# MAGIC ## Validation Principles
# MAGIC - Validate expected grain and uniqueness.
# MAGIC - Reconcile financial metrics against Gold.
# MAGIC - Detect missing or invalid records.
# MAGIC - Preserve repayment and delinquency definitions.
# MAGIC - Record failures rather than silently correcting them.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Module 01 — Curated View Inventory
# MAGIC
# MAGIC Objective:
# MAGIC Verify that all expected curated analytics views exist
# MAGIC and are accessible in the Gold schema.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VIEWS IN workspace.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'vw_customer_360' AS view_name,
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT customer_id) AS distinct_keys,
# MAGIC     SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_keys
# MAGIC FROM workspace.gold.vw_customer_360
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'vw_portfolio_kpis',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT as_of_date),
# MAGIC     SUM(CASE WHEN as_of_date IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM workspace.gold.vw_portfolio_kpis
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'vw_collection_priority',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT customer_id),
# MAGIC     SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM workspace.gold.vw_collection_priority
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'vw_loan_risk_profile',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT loan_id),
# MAGIC     SUM(CASE WHEN loan_id IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM workspace.gold.vw_loan_risk_profile
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'vw_repayment_performance',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT loan_type),
# MAGIC     SUM(CASE WHEN loan_type IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM workspace.gold.vw_repayment_performance;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Customer 360 vs Gold Portfolio' AS reconciliation,
# MAGIC     ROUND(
# MAGIC         (SELECT SUM(total_emi_outstanding)
# MAGIC          FROM workspace.gold.vw_customer_360), 2
# MAGIC     ) AS curated_amount,
# MAGIC     ROUND(
# MAGIC         (SELECT total_emi_outstanding
# MAGIC          FROM workspace.gold.gold_portfolio_summary), 2
# MAGIC     ) AS gold_amount
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Loan Risk Profile vs Gold Portfolio',
# MAGIC     ROUND(
# MAGIC         (SELECT SUM(total_emi_outstanding)
# MAGIC          FROM workspace.gold.vw_loan_risk_profile), 2
# MAGIC     ),
# MAGIC     ROUND(
# MAGIC         (SELECT total_emi_outstanding
# MAGIC          FROM workspace.gold.gold_portfolio_summary), 2
# MAGIC     )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Repayment Performance vs Gold Portfolio',
# MAGIC     ROUND(
# MAGIC         (SELECT SUM(total_cash_received)
# MAGIC          FROM workspace.gold.vw_repayment_performance), 2
# MAGIC     ),
# MAGIC     ROUND(
# MAGIC         (SELECT total_cash_received
# MAGIC          FROM workspace.gold.gold_portfolio_summary), 2
# MAGIC     )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Collection Priority vs Gold Portfolio',
# MAGIC     ROUND(
# MAGIC         (SELECT SUM(total_emi_outstanding)
# MAGIC          FROM workspace.gold.vw_collection_priority), 2
# MAGIC     ),
# MAGIC     ROUND(
# MAGIC         (SELECT total_emi_outstanding
# MAGIC          FROM workspace.gold.gold_portfolio_summary), 2
# MAGIC     );

# COMMAND ----------

# DBTITLE 1,Metric reconciliation curated vs gold
# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Customer Count' AS metric,
# MAGIC     (SELECT COUNT(*) FROM workspace.gold.vw_customer_360) AS curated_value,
# MAGIC     (SELECT total_customers FROM workspace.gold.gold_portfolio_summary) AS gold_value
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Loan Count',
# MAGIC     (SELECT COUNT(*) FROM workspace.gold.vw_loan_risk_profile),
# MAGIC     (SELECT total_loans FROM workspace.gold.gold_portfolio_summary)
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Overdue EMI Count',
# MAGIC     (SELECT SUM(total_overdue_emis) FROM workspace.gold.vw_customer_360),
# MAGIC     (SELECT total_overdue_emis FROM workspace.gold.gold_portfolio_summary)
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Payment Attempts',
# MAGIC     (SELECT SUM(total_payment_attempts) FROM workspace.gold.vw_repayment_performance),
# MAGIC     (SELECT total_payment_attempts FROM workspace.gold.gold_portfolio_summary)
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Successful Attempts',
# MAGIC     (SELECT SUM(successful_payment_attempts) FROM workspace.gold.vw_repayment_performance),
# MAGIC     (SELECT successful_payment_attempts FROM workspace.gold.gold_portfolio_summary)
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Failed Attempts',
# MAGIC     (SELECT SUM(failed_payment_attempts) FROM workspace.gold.vw_repayment_performance),
# MAGIC     (SELECT failed_payment_attempts FROM workspace.gold.gold_portfolio_summary)
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Collection Activities',
# MAGIC     (SELECT SUM(total_collection_activities) FROM workspace.gold.vw_customer_360),
# MAGIC     (SELECT total_collection_activities FROM workspace.gold.gold_portfolio_summary);

# COMMAND ----------

# DBTITLE 1,Business rule validation checks
# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Loan Risk Severity Mapping' AS validation,
# MAGIC     COUNT(*) AS total_records,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN (max_dpd > 90 AND risk_severity = 'CRITICAL')
# MAGIC               OR (max_dpd BETWEEN 61 AND 90 AND risk_severity = 'HIGH')
# MAGIC               OR (max_dpd BETWEEN 31 AND 60 AND risk_severity = 'MEDIUM')
# MAGIC               OR (max_dpd BETWEEN 1 AND 30 AND risk_severity = 'LOW')
# MAGIC               OR (max_dpd = 0 AND risk_severity = 'CURRENT')
# MAGIC             THEN 0
# MAGIC             ELSE 1
# MAGIC         END
# MAGIC     ) AS failed_records
# MAGIC FROM workspace.gold.vw_loan_risk_profile
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Collection Priority Eligibility',
# MAGIC     COUNT(*),
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN total_emi_outstanding > 0
# MAGIC              AND total_overdue_emis > 0
# MAGIC             THEN 0
# MAGIC             ELSE 1
# MAGIC         END
# MAGIC     )
# MAGIC FROM workspace.gold.vw_collection_priority
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Repayment Attempt Reconciliation',
# MAGIC     COUNT(*),
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN total_payment_attempts =
# MAGIC                  successful_payment_attempts + failed_payment_attempts
# MAGIC             THEN 0
# MAGIC             ELSE 1
# MAGIC         END
# MAGIC     )
# MAGIC FROM workspace.gold.vw_repayment_performance;

# COMMAND ----------

# DBTITLE 1,Reporting date consistency
# MAGIC %sql
# MAGIC SELECT
# MAGIC     'vw_portfolio_kpis' AS view_name,
# MAGIC     CAST(as_of_date AS STRING) AS reporting_date
# MAGIC FROM workspace.gold.vw_portfolio_kpis
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'vw_loan_risk_profile',
# MAGIC     CAST(as_of_date AS STRING)
# MAGIC FROM workspace.gold.vw_loan_risk_profile
# MAGIC GROUP BY as_of_date;

# COMMAND ----------

# MAGIC %md
# MAGIC # Curated Analytics — Validation Sign-off
# MAGIC
# MAGIC ## Overall Result
# MAGIC 26 validation checks passed.
# MAGIC Zero failures across the executed validation suite.
# MAGIC
# MAGIC ## Validated Areas
# MAGIC - All five curated views exist and are accessible.
# MAGIC - Expected grain and unique business keys verified.
# MAGIC - Financial metrics reconcile with Gold.
# MAGIC - Operational counts reconcile with Gold.
# MAGIC - Loan risk severity rules validated.
# MAGIC - Collection priority eligibility validated.
# MAGIC - Repayment attempt counts reconciled.
# MAGIC - Reporting dates verified where exposed.
# MAGIC
# MAGIC ## Reporting Date Limitation
# MAGIC The reporting-date check covered:
# MAGIC - vw_portfolio_kpis
# MAGIC - vw_loan_risk_profile
# MAGIC
# MAGIC vw_collection_priority does not expose as_of_date.
# MAGIC Reporting-date consistency was therefore not independently
# MAGIC verified for this view.
# MAGIC
# MAGIC ## Important Business Caveats
# MAGIC - Source data is synthetic.
# MAGIC - EMI analytics cover a six-installment sample horizon,
# MAGIC   not the complete contractual loan tenure.
# MAGIC - All 94 failed repayment attempts have NULL payment dates.
# MAGIC - Monthly repayment success rates exclude undated attempts.
# MAGIC - November 2026 is a partial reporting month.
# MAGIC - Collection recovery amounts are zero in the sample dataset.
# MAGIC - Collection prioritisation rules are project-defined,
# MAGIC   not actual bank-approved SLAs.
# MAGIC - Gold batch lineage metadata is not available uniformly
# MAGIC   across every Gold table.
# MAGIC
# MAGIC ## Sign-off
# MAGIC Curated analytics validation completed.
# MAGIC All executed checks passed.

# COMMAND ----------

