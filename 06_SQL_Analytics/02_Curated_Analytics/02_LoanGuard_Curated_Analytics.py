# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # LoanGuard — Curated Analytics Engineering
# MAGIC
# MAGIC ## Objective
# MAGIC Build a reusable analytical layer on top of the validated Gold data model.
# MAGIC
# MAGIC ## Architecture
# MAGIC Source: workspace.gold
# MAGIC
# MAGIC Consumer: Business analytics, risk monitoring, collections analysis and dashboard reporting.
# MAGIC
# MAGIC ## Engineering Principles
# MAGIC - One clearly defined grain per analytical object.
# MAGIC - Aggregate fact tables independently before joining.
# MAGIC - Preserve complete customer and loan populations where required.
# MAGIC - Use explicit business rules for risk classification.
# MAGIC - Validate every analytical view against its source Gold tables.
# MAGIC - Avoid duplication of financial measures and join fanout.
# MAGIC
# MAGIC ## Reporting Context
# MAGIC Reporting date: 2026-11-02
# MAGIC
# MAGIC Source dataset: Synthetic retail lending dataset.
# MAGIC
# MAGIC ## Deliverables
# MAGIC 1. Customer 360
# MAGIC 2. Portfolio KPI view
# MAGIC 3. Collection prioritisation view
# MAGIC 4. Loan risk profile
# MAGIC 5. Repayment performance view
# MAGIC 6. Analytical validation and reconciliation
# MAGIC

# COMMAND ----------

# DBTITLE 1,Customer 360 view
# MAGIC
# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- PROJECT   : LoanGuard
# MAGIC -- DELIVERABLE: Customer 360
# MAGIC -- OBJECT    : workspace.gold.vw_customer_360
# MAGIC -- GRAIN     : One row per customer_id
# MAGIC -- SOURCE    : Validated Gold dimensions and fact tables
# MAGIC -- PURPOSE   : Consolidated customer risk and repayment profile
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW workspace.gold.vw_customer_360 AS
# MAGIC
# MAGIC -- 1. Aggregate loan performance independently
# MAGIC WITH loan_metrics AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC
# MAGIC         COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC
# MAGIC         SUM(total_emi_outstanding) AS total_emi_outstanding,
# MAGIC
# MAGIC         SUM(overdue_emi_count) AS total_overdue_emis,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE
# MAGIC                 WHEN loan_delinquency_status = 'DELINQUENT'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS delinquent_loans,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE
# MAGIC                 WHEN loan_delinquency_status = 'NOT_DELINQUENT'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS non_delinquent_loans,
# MAGIC
# MAGIC         MAX(max_dpd) AS customer_max_dpd
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC -- 2. Aggregate repayment behaviour independently
# MAGIC repayment_metrics AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         l.customer_id,
# MAGIC
# MAGIC         COUNT(r.payment_id) AS total_payment_attempts,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE
# MAGIC                 WHEN r.payment_status = 'SUCCESS'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS successful_attempts,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE
# MAGIC                 WHEN r.payment_status = 'FAILED'
# MAGIC                 THEN 1 ELSE 0
# MAGIC             END
# MAGIC         ) AS failed_attempts
# MAGIC
# MAGIC     FROM workspace.gold.fact_repayment r
# MAGIC
# MAGIC     INNER JOIN workspace.gold.dim_loan l
# MAGIC         ON r.loan_id = l.loan_id
# MAGIC
# MAGIC     GROUP BY l.customer_id
# MAGIC ),
# MAGIC
# MAGIC -- 3. Aggregate collection activity independently
# MAGIC collection_metrics AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC
# MAGIC         COUNT(collection_id) AS total_collection_activities,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN pending_flag = 1
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) AS pending_collection_activities,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN escalated_flag = 1
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) AS escalated_collection_activities,
# MAGIC
# MAGIC         SUM(recovery_amount) AS total_collection_recovery
# MAGIC
# MAGIC     FROM workspace.gold.fact_collection_activity
# MAGIC
# MAGIC     GROUP BY customer_id
# MAGIC )
# MAGIC
# MAGIC -- 4. Combine the independent aggregates
# MAGIC SELECT
# MAGIC
# MAGIC     -- Customer identity
# MAGIC     c.customer_id,
# MAGIC     c.customer_name,
# MAGIC     c.employment_type,
# MAGIC     c.income_band,
# MAGIC
# MAGIC     -- Loan portfolio
# MAGIC     COALESCE(l.total_loans, 0) AS total_loans,
# MAGIC
# MAGIC     COALESCE(l.delinquent_loans, 0) AS delinquent_loans,
# MAGIC
# MAGIC     COALESCE(l.non_delinquent_loans, 0)
# MAGIC         AS non_delinquent_loans,
# MAGIC
# MAGIC     ROUND(COALESCE(l.total_emi_outstanding, 0), 2)
# MAGIC         AS total_emi_outstanding,
# MAGIC
# MAGIC     COALESCE(l.total_overdue_emis, 0)
# MAGIC         AS total_overdue_emis,
# MAGIC
# MAGIC     COALESCE(l.customer_max_dpd, 0)
# MAGIC         AS customer_max_dpd,
# MAGIC
# MAGIC     -- Repayment behaviour
# MAGIC     COALESCE(r.total_payment_attempts, 0)
# MAGIC         AS total_payment_attempts,
# MAGIC
# MAGIC     COALESCE(r.successful_attempts, 0)
# MAGIC         AS successful_attempts,
# MAGIC
# MAGIC     COALESCE(r.failed_attempts, 0)
# MAGIC         AS failed_attempts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         COALESCE(r.failed_attempts, 0) * 100.0 /
# MAGIC         NULLIF(r.total_payment_attempts, 0),
# MAGIC         2
# MAGIC     ) AS repayment_failure_rate_pct,
# MAGIC
# MAGIC     -- Collection activity
# MAGIC     COALESCE(col.total_collection_activities, 0)
# MAGIC         AS total_collection_activities,
# MAGIC
# MAGIC     COALESCE(col.pending_collection_activities, 0)
# MAGIC         AS pending_collection_activities,
# MAGIC
# MAGIC     COALESCE(col.escalated_collection_activities, 0)
# MAGIC         AS escalated_collection_activities,
# MAGIC
# MAGIC     ROUND(COALESCE(col.total_collection_recovery, 0), 2)
# MAGIC         AS total_collection_recovery,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN COALESCE(col.total_collection_activities, 0) > 0
# MAGIC         THEN 'ACTIVITY_RECORDED'
# MAGIC         ELSE 'NO_ACTIVITY_RECORDED'
# MAGIC     END AS collection_coverage_status,
# MAGIC
# MAGIC     -- Customer-level risk classification
# MAGIC     CASE
# MAGIC         WHEN COALESCE(l.total_loans, 0) = 0
# MAGIC             THEN 'NO_LOAN'
# MAGIC
# MAGIC         WHEN COALESCE(l.customer_max_dpd, 0) > 90
# MAGIC             THEN 'CRITICAL'
# MAGIC
# MAGIC         WHEN COALESCE(l.customer_max_dpd, 0) > 60
# MAGIC             THEN 'HIGH'
# MAGIC
# MAGIC         WHEN COALESCE(l.customer_max_dpd, 0) > 30
# MAGIC             THEN 'MEDIUM'
# MAGIC
# MAGIC         WHEN COALESCE(l.customer_max_dpd, 0) > 0
# MAGIC             THEN 'LOW'
# MAGIC
# MAGIC         ELSE 'NO_DELINQUENCY'
# MAGIC     END AS customer_risk_category,
# MAGIC
# MAGIC     -- Operational collection priority
# MAGIC     CASE
# MAGIC         WHEN COALESCE(l.total_loans, 0) = 0
# MAGIC             THEN 'NO_LOAN'
# MAGIC
# MAGIC         WHEN COALESCE(l.total_emi_outstanding, 0) <= 0
# MAGIC             THEN 'NO_OUTSTANDING_EXPOSURE'
# MAGIC
# MAGIC         WHEN l.customer_max_dpd > 90
# MAGIC              AND COALESCE(col.pending_collection_activities, 0) > 0
# MAGIC             THEN 'P1_URGENT_REVIEW'
# MAGIC
# MAGIC         WHEN l.customer_max_dpd > 90
# MAGIC             THEN 'P1_CRITICAL_REVIEW'
# MAGIC
# MAGIC         WHEN l.customer_max_dpd > 60
# MAGIC             THEN 'P2_HIGH_REVIEW'
# MAGIC
# MAGIC         WHEN l.customer_max_dpd > 0
# MAGIC             THEN 'P3_MONITOR'
# MAGIC
# MAGIC         ELSE 'CURRENT_MONITORING'
# MAGIC     END AS collection_priority,
# MAGIC
# MAGIC     CURRENT_TIMESTAMP() AS view_refreshed_at
# MAGIC
# MAGIC FROM workspace.gold.dim_customer c
# MAGIC
# MAGIC LEFT JOIN loan_metrics l
# MAGIC     ON c.customer_id = l.customer_id
# MAGIC
# MAGIC LEFT JOIN repayment_metrics r
# MAGIC     ON c.customer_id = r.customer_id
# MAGIC
# MAGIC LEFT JOIN collection_metrics col
# MAGIC     ON c.customer_id = col.customer_id;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.gold.vw_customer_360;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.vw_customer_360
# MAGIC ORDER BY customer_max_dpd DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- LOANGUARD: CUSTOMER 360 QUALITY VALIDATION
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_customer_records,
# MAGIC
# MAGIC     COUNT(DISTINCT customer_id) AS distinct_customers,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT customer_id)
# MAGIC         AS duplicate_customer_records,
# MAGIC
# MAGIC     SUM(total_loans) AS total_loans,
# MAGIC
# MAGIC     SUM(total_payment_attempts) AS total_payment_attempts,
# MAGIC
# MAGIC     SUM(total_collection_activities) AS total_collection_activities,
# MAGIC
# MAGIC     ROUND(SUM(total_emi_outstanding), 2)
# MAGIC         AS total_emi_outstanding,
# MAGIC
# MAGIC     SUM(delinquent_loans) AS delinquent_loans,
# MAGIC
# MAGIC     SUM(failed_attempts) AS failed_payment_attempts,
# MAGIC
# MAGIC     SUM(pending_collection_activities)
# MAGIC         AS pending_collection_activities,
# MAGIC
# MAGIC     SUM(escalated_collection_activities)
# MAGIC         AS escalated_collection_activities
# MAGIC
# MAGIC FROM workspace.gold.vw_customer_360;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.gold.gold_portfolio_summary;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- PROJECT     : LoanGuard
# MAGIC -- DELIVERABLE : Portfolio KPI View
# MAGIC -- OBJECT      : workspace.gold.vw_portfolio_kpis
# MAGIC -- GRAIN       : One row per reporting snapshot
# MAGIC -- SOURCE      : workspace.gold.gold_portfolio_summary
# MAGIC -- PURPOSE     : Management-level portfolio monitoring
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW workspace.gold.vw_portfolio_kpis AS
# MAGIC
# MAGIC SELECT
# MAGIC     -- Reporting context
# MAGIC     as_of_date,
# MAGIC
# MAGIC     -- Portfolio size
# MAGIC     total_customers,
# MAGIC     total_loans,
# MAGIC     active_loans,
# MAGIC
# MAGIC     -- Lending exposure
# MAGIC     total_principal_disbursed,
# MAGIC
# MAGIC     -- EMI position
# MAGIC     total_scheduled_emis,
# MAGIC     total_scheduled_amount,
# MAGIC     total_emi_paid,
# MAGIC     total_emi_outstanding,
# MAGIC     outstanding_emi_count,
# MAGIC     overdue_emi_count,
# MAGIC     total_overdue_emis,
# MAGIC
# MAGIC     -- Repayment performance
# MAGIC     total_payment_attempts,
# MAGIC     successful_payment_attempts,
# MAGIC     failed_payment_attempts,
# MAGIC     total_cash_received,
# MAGIC     payment_attempt_success_rate_pct,
# MAGIC
# MAGIC     -- Credit risk
# MAGIC     delinquent_loans,
# MAGIC     non_delinquent_loans,
# MAGIC     portfolio_delinquency_rate_pct,
# MAGIC
# MAGIC     -- Collections
# MAGIC     total_collection_activities,
# MAGIC     pending_activities,
# MAGIC     escalated_activities,
# MAGIC     call_activities,
# MAGIC     email_activities,
# MAGIC     visit_activities,
# MAGIC     total_collection_recovery,
# MAGIC
# MAGIC     -- Technical metadata
# MAGIC     gold_created_at,
# MAGIC     CURRENT_TIMESTAMP() AS view_refreshed_at
# MAGIC
# MAGIC FROM workspace.gold.gold_portfolio_summary;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.vw_portfolio_kpis;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS snapshot_records,
# MAGIC     COUNT(DISTINCT as_of_date) AS distinct_reporting_dates,
# MAGIC     MIN(as_of_date) AS reporting_date,
# MAGIC     SUM(total_loans) AS total_loans,
# MAGIC     SUM(total_customers) AS total_customers,
# MAGIC     ROUND(SUM(total_emi_outstanding), 2) AS total_outstanding,
# MAGIC     SUM(total_payment_attempts) AS total_attempts,
# MAGIC     SUM(total_collection_activities) AS total_collection_activities
# MAGIC FROM workspace.gold.vw_portfolio_kpis;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.gold.vw_customer_360;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- PROJECT     : LoanGuard
# MAGIC -- DELIVERABLE : Collection Priority Queue
# MAGIC -- OBJECT      : workspace.gold.vw_collection_priority
# MAGIC -- GRAIN       : One row per customer requiring overdue review
# MAGIC -- SOURCE      : workspace.gold.vw_customer_360
# MAGIC -- PURPOSE     : Operational collections prioritisation
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW workspace.gold.vw_collection_priority AS
# MAGIC
# MAGIC WITH priority_queue AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         customer_name,
# MAGIC         employment_type,
# MAGIC         income_band,
# MAGIC
# MAGIC         total_loans,
# MAGIC         delinquent_loans,
# MAGIC         total_emi_outstanding,
# MAGIC         total_overdue_emis,
# MAGIC         customer_max_dpd,
# MAGIC
# MAGIC         total_payment_attempts,
# MAGIC         successful_attempts,
# MAGIC         failed_attempts,
# MAGIC         repayment_failure_rate_pct,
# MAGIC
# MAGIC         total_collection_activities,
# MAGIC         pending_collection_activities,
# MAGIC         escalated_collection_activities,
# MAGIC         total_collection_recovery,
# MAGIC         collection_coverage_status,
# MAGIC
# MAGIC         customer_risk_category,
# MAGIC         collection_priority,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN collection_priority = 'P1_URGENT_REVIEW' THEN 1
# MAGIC             WHEN collection_priority = 'P1_CRITICAL_REVIEW' THEN 2
# MAGIC             WHEN collection_priority = 'P2_HIGH_REVIEW' THEN 3
# MAGIC             WHEN collection_priority = 'P3_MONITOR' THEN 4
# MAGIC             ELSE 5
# MAGIC         END AS priority_rank,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN total_collection_activities = 0
# MAGIC                 THEN 'NO_COLLECTION_ACTIVITY'
# MAGIC             WHEN pending_collection_activities > 0
# MAGIC                 THEN 'PENDING_FOLLOW_UP'
# MAGIC             WHEN escalated_collection_activities > 0
# MAGIC                 THEN 'ESCALATED_FOLLOW_UP'
# MAGIC             ELSE 'ACTIVITY_RECORDED'
# MAGIC         END AS collection_action_status,
# MAGIC
# MAGIC         view_refreshed_at
# MAGIC
# MAGIC     FROM workspace.gold.vw_customer_360
# MAGIC
# MAGIC     WHERE total_emi_outstanding > 0
# MAGIC       AND total_overdue_emis > 0
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     *,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC         ORDER BY
# MAGIC             priority_rank ASC,
# MAGIC             customer_max_dpd DESC,
# MAGIC             total_emi_outstanding DESC,
# MAGIC             customer_id ASC
# MAGIC     ) AS queue_position
# MAGIC
# MAGIC FROM priority_queue;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.vw_collection_priority
# MAGIC ORDER BY queue_position
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     collection_priority,
# MAGIC     priority_rank,
# MAGIC     COUNT(*) AS customer_count,
# MAGIC     SUM(total_overdue_emis) AS overdue_emi_count,
# MAGIC     ROUND(SUM(total_emi_outstanding), 2) AS outstanding_exposure,
# MAGIC     SUM(pending_collection_activities) AS pending_activities,
# MAGIC     SUM(escalated_collection_activities) AS escalated_activities
# MAGIC FROM workspace.gold.vw_collection_priority
# MAGIC GROUP BY collection_priority, priority_rank
# MAGIC ORDER BY priority_rank;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS queue_records,
# MAGIC     COUNT(DISTINCT customer_id) AS unique_customers,
# MAGIC     COUNT(DISTINCT queue_position) AS unique_queue_positions,
# MAGIC     MIN(queue_position) AS first_position,
# MAGIC     MAX(queue_position) AS last_position,
# MAGIC     ROUND(SUM(total_emi_outstanding), 2) AS queue_outstanding,
# MAGIC     SUM(total_overdue_emis) AS queue_overdue_emis,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN total_emi_outstanding <= 0
# MAGIC               OR total_overdue_emis <= 0
# MAGIC             THEN 1 ELSE 0
# MAGIC         END
# MAGIC     ) AS invalid_queue_records
# MAGIC FROM workspace.gold.vw_collection_priority;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.gold.fact_loan_performance;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.gold.dim_loan;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- PROJECT     : LoanGuard
# MAGIC -- DELIVERABLE : Loan Risk Profile
# MAGIC -- OBJECT      : workspace.gold.vw_loan_risk_profile
# MAGIC -- GRAIN       : One row per loan account
# MAGIC -- SOURCES     : fact_loan_performance + dim_loan
# MAGIC -- PURPOSE     : Loan-level credit risk and exposure analysis
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW workspace.gold.vw_loan_risk_profile AS
# MAGIC
# MAGIC SELECT
# MAGIC     -- Loan identifiers
# MAGIC     f.loan_id,
# MAGIC     f.application_id,
# MAGIC     f.customer_id,
# MAGIC
# MAGIC     -- Customer profile
# MAGIC     d.customer_name,
# MAGIC     d.city,
# MAGIC     d.employment_type,
# MAGIC     d.annual_income,
# MAGIC     d.income_band,
# MAGIC
# MAGIC     -- Loan characteristics
# MAGIC     f.loan_type,
# MAGIC     f.loan_status,
# MAGIC     f.principal_amount,
# MAGIC     d.requested_amount,
# MAGIC     d.approved_amount,
# MAGIC     d.interest_rate,
# MAGIC     d.tenure_months,
# MAGIC     d.application_date,
# MAGIC     d.disbursement_date,
# MAGIC     d.maturity_date,
# MAGIC     d.loan_age_months,
# MAGIC
# MAGIC     -- EMI performance
# MAGIC     f.total_scheduled_emis,
# MAGIC     f.total_scheduled_amount,
# MAGIC     f.total_emi_paid,
# MAGIC     f.total_emi_outstanding,
# MAGIC     f.outstanding_emi_count,
# MAGIC     f.overdue_emi_count,
# MAGIC
# MAGIC     -- Delinquency and credit risk
# MAGIC     f.max_dpd,
# MAGIC     f.loan_delinquency_status,
# MAGIC     f.loan_delinquency_bucket,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN f.max_dpd > 90 THEN 'CRITICAL'
# MAGIC         WHEN f.max_dpd > 60 THEN 'HIGH'
# MAGIC         WHEN f.max_dpd > 30 THEN 'MEDIUM'
# MAGIC         WHEN f.max_dpd > 0 THEN 'LOW'
# MAGIC         ELSE 'CURRENT'
# MAGIC     END AS risk_severity,
# MAGIC
# MAGIC     -- Repayment behaviour
# MAGIC     f.total_payment_attempts,
# MAGIC     f.successful_payment_attempts,
# MAGIC     f.failed_payment_attempts,
# MAGIC     f.total_successful_cash_received,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN f.total_payment_attempts > 0
# MAGIC         THEN ROUND(
# MAGIC             100.0 * f.failed_payment_attempts
# MAGIC             / f.total_payment_attempts,
# MAGIC             2
# MAGIC         )
# MAGIC         ELSE 0
# MAGIC     END AS repayment_failure_rate_pct,
# MAGIC
# MAGIC     -- Collections
# MAGIC     f.total_collection_activities,
# MAGIC     f.pending_collection_activities,
# MAGIC     f.escalated_collection_activities,
# MAGIC     f.total_collection_recovery,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN f.total_collection_activities = 0
# MAGIC             THEN 'NO_COLLECTION_ACTIVITY'
# MAGIC         WHEN f.pending_collection_activities > 0
# MAGIC             THEN 'PENDING_FOLLOW_UP'
# MAGIC         WHEN f.escalated_collection_activities > 0
# MAGIC             THEN 'ESCALATED_FOLLOW_UP'
# MAGIC         ELSE 'ACTIVITY_RECORDED'
# MAGIC     END AS collection_action_status,
# MAGIC
# MAGIC     -- Reporting and lineage
# MAGIC     f.as_of_date,
# MAGIC     f.gold_created_at
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance f
# MAGIC
# MAGIC INNER JOIN workspace.gold.dim_loan d
# MAGIC     ON f.loan_id = d.loan_id;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.vw_loan_risk_profile
# MAGIC ORDER BY max_dpd DESC, total_emi_outstanding DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS loan_records,
# MAGIC     COUNT(DISTINCT loan_id) AS unique_loans,
# MAGIC     COUNT(*) - COUNT(DISTINCT loan_id) AS duplicate_records,
# MAGIC     SUM(total_scheduled_emis) AS scheduled_emis,
# MAGIC     SUM(overdue_emi_count) AS overdue_emis,
# MAGIC     ROUND(SUM(total_emi_outstanding), 2) AS total_outstanding,
# MAGIC     SUM(total_payment_attempts) AS payment_attempts,
# MAGIC     SUM(failed_payment_attempts) AS failed_attempts,
# MAGIC     SUM(total_collection_activities) AS collection_activities,
# MAGIC     SUM(
# MAGIC         CASE WHEN customer_id IS NULL
# MAGIC                OR loan_id IS NULL
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS invalid_records
# MAGIC FROM workspace.gold.vw_loan_risk_profile;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.gold.gold_monthly_repayment_summary;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE workspace.gold.fact_repayment;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- PROJECT     : LoanGuard
# MAGIC -- DELIVERABLE : Repayment Performance Analytics
# MAGIC -- OBJECT      : workspace.gold.vw_repayment_performance
# MAGIC -- GRAIN       : One row per loan type
# MAGIC -- SOURCES     : fact_repayment + dim_loan
# MAGIC -- PURPOSE     : Repayment behaviour and cash performance
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW workspace.gold.vw_repayment_performance AS
# MAGIC
# MAGIC WITH repayment_metrics AS (
# MAGIC     SELECT
# MAGIC         d.loan_type,
# MAGIC
# MAGIC         COUNT(*) AS total_payment_attempts,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN f.payment_status = 'SUCCESS'
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) AS successful_payment_attempts,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN f.payment_status = 'FAILED'
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) AS failed_payment_attempts,
# MAGIC
# MAGIC         SUM(f.successful_payment_amount) AS total_cash_received,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN f.payment_date IS NULL
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) AS undated_payment_attempts,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN f.payment_date IS NOT NULL
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) AS dated_payment_attempts
# MAGIC
# MAGIC     FROM workspace.gold.fact_repayment f
# MAGIC
# MAGIC     INNER JOIN workspace.gold.dim_loan d
# MAGIC         ON f.loan_id = d.loan_id
# MAGIC
# MAGIC     GROUP BY d.loan_type
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     loan_type,
# MAGIC
# MAGIC     total_payment_attempts,
# MAGIC     successful_payment_attempts,
# MAGIC     failed_payment_attempts,
# MAGIC
# MAGIC     total_cash_received,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * successful_payment_attempts
# MAGIC         / NULLIF(total_payment_attempts, 0),
# MAGIC         2
# MAGIC     ) AS payment_attempt_success_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * failed_payment_attempts
# MAGIC         / NULLIF(total_payment_attempts, 0),
# MAGIC         2
# MAGIC     ) AS payment_failure_rate_pct,
# MAGIC
# MAGIC     dated_payment_attempts,
# MAGIC     undated_payment_attempts,
# MAGIC
# MAGIC     CURRENT_TIMESTAMP() AS view_refreshed_at
# MAGIC
# MAGIC FROM repayment_metrics;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.vw_repayment_performance
# MAGIC ORDER BY total_payment_attempts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     month_year,
# MAGIC     total_payment_attempts,
# MAGIC     successful_payment_attempts,
# MAGIC     failed_payment_attempts,
# MAGIC     total_cash_received,
# MAGIC     payment_success_rate_pct,
# MAGIC     previous_month_cash,
# MAGIC     cash_change_amount,
# MAGIC     cash_change_pct
# MAGIC FROM workspace.gold.gold_monthly_repayment_summary
# MAGIC ORDER BY payment_year, payment_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(total_payment_attempts) AS total_attempts,
# MAGIC     SUM(successful_payment_attempts) AS successful_attempts,
# MAGIC     SUM(failed_payment_attempts) AS failed_attempts,
# MAGIC     SUM(dated_payment_attempts) AS dated_attempts,
# MAGIC     SUM(undated_payment_attempts) AS undated_attempts,
# MAGIC     ROUND(SUM(total_cash_received), 2) AS total_cash_received
# MAGIC FROM workspace.gold.vw_repayment_performance;

# COMMAND ----------

