# Databricks notebook source
# DBTITLE 1,LoanGuard Dashboard — Module 1: Portfolio Overview KPI Cards
# MAGIC %sql
# MAGIC
# MAGIC -- LoanGuard Dashboard
# MAGIC -- Module 1: Portfolio Overview KPI Cards
# MAGIC
# MAGIC SELECT
# MAGIC     as_of_date,
# MAGIC     total_customers,
# MAGIC     total_loans,
# MAGIC     active_loans,
# MAGIC     total_principal_disbursed,
# MAGIC     total_emi_outstanding,
# MAGIC     overdue_emi_count,
# MAGIC     portfolio_delinquency_rate_pct,
# MAGIC     payment_attempt_success_rate_pct,
# MAGIC     total_collection_activities,
# MAGIC     pending_activities,
# MAGIC     escalated_activities
# MAGIC FROM workspace.gold.vw_portfolio_kpis;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Module 2: Delinquency Distribution
# MAGIC
# MAGIC SELECT
# MAGIC     delinquency_bucket,
# MAGIC     distinct_delinquent_loans,
# MAGIC     overdue_emi_count,
# MAGIC     scheduled_emi_amount,
# MAGIC     amount_paid,
# MAGIC     outstanding_emi_amount,
# MAGIC     maximum_dpd,
# MAGIC     average_dpd,
# MAGIC     outstanding_exposure_pct,
# MAGIC     overdue_emi_share_pct
# MAGIC FROM workspace.gold.gold_delinquency_summary
# MAGIC ORDER BY
# MAGIC     CASE delinquency_bucket
# MAGIC         WHEN 'DPD_1_30' THEN 1
# MAGIC         WHEN 'DPD_31_60' THEN 2
# MAGIC         WHEN 'DPD_61_90' THEN 3
# MAGIC         WHEN 'DPD_90_PLUS' THEN 4
# MAGIC     END;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Module 3: Repayment Performance by Loan Type
# MAGIC %sql
# MAGIC
# MAGIC -- Module 3: Repayment Performance by Loan Type
# MAGIC
# MAGIC SELECT
# MAGIC     loan_type,
# MAGIC     total_payment_attempts,
# MAGIC     successful_payment_attempts,
# MAGIC     failed_payment_attempts,
# MAGIC     ROUND(payment_attempt_success_rate_pct, 2) AS payment_success_rate_pct,
# MAGIC     ROUND(payment_failure_rate_pct, 2) AS payment_failure_rate_pct,
# MAGIC     ROUND(total_cash_received, 2) AS total_cash_received,
# MAGIC     dated_payment_attempts,
# MAGIC     undated_payment_attempts
# MAGIC FROM workspace.gold.vw_repayment_performance
# MAGIC ORDER BY total_cash_received DESC;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Module 4: Monthly Repayment Trend
# MAGIC %sql
# MAGIC
# MAGIC -- Module 4: Monthly Repayment Trend
# MAGIC
# MAGIC SELECT
# MAGIC     payment_year,
# MAGIC     payment_month,
# MAGIC     month_year,
# MAGIC     total_payment_attempts,
# MAGIC     successful_payment_attempts,
# MAGIC     failed_payment_attempts,
# MAGIC     ROUND(total_cash_received, 2) AS total_cash_received,
# MAGIC     ROUND(payment_success_rate_pct, 2) AS payment_success_rate_pct,
# MAGIC     ROUND(cash_change_pct, 2) AS mom_cash_change_pct
# MAGIC FROM workspace.gold.gold_monthly_repayment_summary
# MAGIC ORDER BY payment_year, payment_month;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Module 5: Collection Activity Analysis
# MAGIC
# MAGIC SELECT
# MAGIC     collection_mode,
# MAGIC     collection_status,
# MAGIC     total_activities,
# MAGIC     distinct_loans,
# MAGIC     total_recovery_amount
# MAGIC FROM workspace.gold.gold_collection_activity_summary
# MAGIC ORDER BY
# MAGIC     collection_mode,
# MAGIC     collection_status;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Module 6: Collection Activity vs Loan Delinquency
# MAGIC %sql
# MAGIC
# MAGIC -- Module 6: Collection Activity vs Loan Delinquency
# MAGIC
# MAGIC SELECT
# MAGIC     loan_delinquency_status,
# MAGIC     loan_delinquency_bucket,
# MAGIC     total_activities,
# MAGIC     distinct_loans,
# MAGIC     pending_activities,
# MAGIC     escalated_activities,
# MAGIC     maximum_loan_dpd,
# MAGIC     total_recovery_amount
# MAGIC FROM workspace.gold.gold_collection_risk_summary
# MAGIC ORDER BY
# MAGIC     CASE loan_delinquency_bucket
# MAGIC         WHEN 'DPD_1_30' THEN 1
# MAGIC         WHEN 'DPD_31_60' THEN 2
# MAGIC         WHEN 'DPD_61_90' THEN 3
# MAGIC         WHEN 'DPD_90_PLUS' THEN 4
# MAGIC         ELSE 5
# MAGIC     END;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Module 7: High-Risk Loan Monitoring
# MAGIC
# MAGIC SELECT
# MAGIC     loan_id,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     loan_type,
# MAGIC     principal_amount,
# MAGIC     total_emi_outstanding,
# MAGIC     overdue_emi_count,
# MAGIC     max_dpd,
# MAGIC     loan_delinquency_bucket,
# MAGIC     failed_payment_attempts,
# MAGIC     total_collection_activities,
# MAGIC     pending_collection_activities,
# MAGIC     escalated_collection_activities
# MAGIC FROM workspace.gold.vw_loan_risk_profile
# MAGIC WHERE total_emi_outstanding > 0
# MAGIC ORDER BY
# MAGIC     max_dpd DESC,
# MAGIC     total_emi_outstanding DESC
# MAGIC LIMIT 20;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Module 8: Collection Priority Queue
# MAGIC %sql
# MAGIC
# MAGIC -- Module 8: Collection Priority Queue
# MAGIC
# MAGIC SELECT
# MAGIC     queue_position,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     customer_risk_category,
# MAGIC     collection_priority,
# MAGIC     customer_max_dpd,
# MAGIC     total_emi_outstanding,
# MAGIC     total_overdue_emis,
# MAGIC     total_collection_activities,
# MAGIC     pending_collection_activities,
# MAGIC     escalated_collection_activities,
# MAGIC     collection_action_status
# MAGIC FROM workspace.gold.vw_collection_priority
# MAGIC ORDER BY queue_position
# MAGIC LIMIT 20;
# MAGIC

# COMMAND ----------

