# Databricks notebook source
# DBTITLE 1,Portfolio overview
# MAGIC %sql
# MAGIC
# MAGIC -- LOANGUARD: PORTFOLIO OVERVIEW
# MAGIC -- Business Question: What is the current portfolio health?
# MAGIC
# MAGIC SELECT
# MAGIC     as_of_date,
# MAGIC     total_customers,
# MAGIC     total_loans,
# MAGIC     active_loans,
# MAGIC     total_principal_disbursed,
# MAGIC     total_scheduled_emis,
# MAGIC     total_emi_paid,
# MAGIC     total_emi_outstanding,
# MAGIC     delinquent_loans,
# MAGIC     non_delinquent_loans,
# MAGIC     portfolio_delinquency_rate_pct,
# MAGIC     total_payment_attempts,
# MAGIC     successful_payment_attempts,
# MAGIC     failed_payment_attempts,
# MAGIC     payment_attempt_success_rate_pct
# MAGIC FROM workspace.gold.gold_portfolio_summary;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- LOANGUARD: LOAN TYPE PORTFOLIO ANALYSIS
# MAGIC
# MAGIC SELECT
# MAGIC     loan_type,
# MAGIC
# MAGIC     COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC
# MAGIC     SUM(principal_amount) AS total_principal_disbursed,
# MAGIC
# MAGIC     SUM(total_emi_paid) AS total_emi_paid,
# MAGIC
# MAGIC     SUM(total_emi_outstanding) AS total_emi_outstanding,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN loan_delinquency_status = 'DELINQUENT'
# MAGIC             THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS delinquent_loans,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(
# MAGIC             CASE
# MAGIC                 WHEN loan_delinquency_status = 'DELINQUENT'
# MAGIC                 THEN 1
# MAGIC                 ELSE 0
# MAGIC             END
# MAGIC         ) / COUNT(*),
# MAGIC         2
# MAGIC     ) AS delinquency_rate_pct
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC GROUP BY loan_type
# MAGIC
# MAGIC ORDER BY total_principal_disbursed DESC;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- LOANGUARD: HIGH-RISK LOAN IDENTIFICATION
# MAGIC
# MAGIC SELECT
# MAGIC     loan_id,
# MAGIC     customer_id,
# MAGIC     loan_type,
# MAGIC     principal_amount,
# MAGIC     total_emi_outstanding,
# MAGIC     outstanding_emi_count,
# MAGIC     overdue_emi_count,
# MAGIC     max_dpd,
# MAGIC     loan_delinquency_status,
# MAGIC     loan_delinquency_bucket,
# MAGIC     escalated_collection_activities,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN max_dpd > 90
# MAGIC              AND escalated_collection_activities > 0
# MAGIC             THEN 'CRITICAL'
# MAGIC
# MAGIC         WHEN max_dpd > 90
# MAGIC             THEN 'HIGH'
# MAGIC
# MAGIC         WHEN max_dpd > 60
# MAGIC             THEN 'MEDIUM'
# MAGIC
# MAGIC         ELSE 'LOW'
# MAGIC     END AS risk_priority
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC WHERE loan_delinquency_status = 'DELINQUENT'
# MAGIC
# MAGIC ORDER BY
# MAGIC     max_dpd DESC,
# MAGIC     total_emi_outstanding DESC
# MAGIC
# MAGIC LIMIT 20;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- LOANGUARD: DELINQUENCY BUCKET ANALYSIS
# MAGIC
# MAGIC SELECT
# MAGIC     delinquency_bucket,
# MAGIC
# MAGIC     distinct_delinquent_loans,
# MAGIC
# MAGIC     overdue_emi_count,
# MAGIC
# MAGIC     scheduled_emi_amount,
# MAGIC
# MAGIC     amount_paid,
# MAGIC
# MAGIC     outstanding_emi_amount,
# MAGIC
# MAGIC     maximum_dpd,
# MAGIC
# MAGIC     average_dpd,
# MAGIC
# MAGIC     outstanding_exposure_pct,
# MAGIC
# MAGIC     overdue_emi_share_pct
# MAGIC
# MAGIC FROM workspace.gold.gold_delinquency_summary
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE delinquency_bucket
# MAGIC         WHEN 'DPD_1_30' THEN 1
# MAGIC         WHEN 'DPD_31_60' THEN 2
# MAGIC         WHEN 'DPD_61_90' THEN 3
# MAGIC         WHEN 'DPD_90_PLUS' THEN 4
# MAGIC     END;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Monthly repayment trend
# MAGIC %sql
# MAGIC -- LOANGUARD: MONTHLY REPAYMENT TREND
# MAGIC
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
# MAGIC -- LOANGUARD: COLLECTION ACTIVITY ANALYSIS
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

# COMMAND ----------

# DBTITLE 1,Collection risk analysis
# MAGIC %sql
# MAGIC -- LOANGUARD: COLLECTION RISK ANALYSIS
# MAGIC
# MAGIC SELECT
# MAGIC     loan_delinquency_status,
# MAGIC     loan_delinquency_bucket,
# MAGIC     total_activities,
# MAGIC     distinct_loans,
# MAGIC     pending_activities,
# MAGIC     escalated_activities,
# MAGIC     maximum_loan_dpd
# MAGIC FROM workspace.gold.gold_collection_risk_summary
# MAGIC ORDER BY
# MAGIC     CASE loan_delinquency_bucket
# MAGIC         WHEN 'CURRENT' THEN 1
# MAGIC         WHEN 'DPD_1_30' THEN 2
# MAGIC         WHEN 'DPD_31_60' THEN 3
# MAGIC         WHEN 'DPD_61_90' THEN 4
# MAGIC         WHEN 'DPD_90_PLUS' THEN 5
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER SEGMENTATION BY EMPLOYMENT TYPE
# MAGIC
# MAGIC SELECT
# MAGIC     c.employment_type,
# MAGIC     COUNT(DISTINCT f.customer_id) AS total_customers,
# MAGIC     COUNT(DISTINCT f.loan_id) AS total_loans,
# MAGIC
# MAGIC     ROUND(SUM(f.principal_amount), 2) AS total_principal_disbursed,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN f.loan_delinquency_status = 'DELINQUENT'
# MAGIC         THEN f.loan_id
# MAGIC     END) AS delinquent_loans,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT(DISTINCT CASE
# MAGIC             WHEN f.loan_delinquency_status = 'DELINQUENT'
# MAGIC             THEN f.loan_id
# MAGIC         END) / COUNT(DISTINCT f.loan_id),
# MAGIC         2
# MAGIC     ) AS delinquency_rate_pct
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance f
# MAGIC JOIN workspace.gold.dim_customer c
# MAGIC     ON f.customer_id = c.customer_id
# MAGIC
# MAGIC GROUP BY c.employment_type
# MAGIC ORDER BY total_principal_disbursed DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER SEGMENTATION BY INCOME BAND
# MAGIC
# MAGIC SELECT
# MAGIC     c.income_band,
# MAGIC
# MAGIC     COUNT(DISTINCT f.customer_id) AS total_customers,
# MAGIC     COUNT(DISTINCT f.loan_id) AS total_loans,
# MAGIC
# MAGIC     ROUND(SUM(f.principal_amount), 2) AS total_principal_disbursed,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN f.loan_delinquency_status = 'DELINQUENT'
# MAGIC         THEN f.loan_id
# MAGIC     END) AS delinquent_loans,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT(DISTINCT CASE
# MAGIC             WHEN f.loan_delinquency_status = 'DELINQUENT'
# MAGIC             THEN f.loan_id
# MAGIC         END) / COUNT(DISTINCT f.loan_id),
# MAGIC         2
# MAGIC     ) AS delinquency_rate_pct
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance f
# MAGIC
# MAGIC JOIN workspace.gold.dim_customer c
# MAGIC     ON f.customer_id = c.customer_id
# MAGIC
# MAGIC GROUP BY c.income_band
# MAGIC
# MAGIC ORDER BY total_principal_disbursed DESC;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: INCOME BAND DISTRIBUTION CHECK
# MAGIC
# MAGIC SELECT
# MAGIC     income_band,
# MAGIC     COUNT(*) AS customer_count,
# MAGIC     MIN(annual_income) AS minimum_annual_income,
# MAGIC     MAX(annual_income) AS maximum_annual_income
# MAGIC FROM workspace.gold.dim_customer
# MAGIC GROUP BY income_band
# MAGIC ORDER BY income_band;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER RISK RANKING
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC
# MAGIC     COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC
# MAGIC     ROUND(SUM(principal_amount), 2) AS total_principal,
# MAGIC
# MAGIC     ROUND(SUM(total_emi_outstanding), 2)
# MAGIC         AS total_outstanding_amount,
# MAGIC
# MAGIC     SUM(overdue_emi_count) AS total_overdue_emis,
# MAGIC
# MAGIC     MAX(max_dpd) AS maximum_dpd,
# MAGIC
# MAGIC     SUM(total_collection_activities)
# MAGIC         AS total_collection_activities,
# MAGIC
# MAGIC     SUM(escalated_collection_activities)
# MAGIC         AS escalated_activities,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN MAX(max_dpd) > 90 THEN 'CRITICAL'
# MAGIC         WHEN MAX(max_dpd) > 60 THEN 'HIGH'
# MAGIC         WHEN MAX(max_dpd) > 30 THEN 'MEDIUM'
# MAGIC         ELSE 'LOW'
# MAGIC     END AS customer_risk_category
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC GROUP BY customer_id
# MAGIC
# MAGIC HAVING SUM(total_emi_outstanding) > 0
# MAGIC
# MAGIC ORDER BY
# MAGIC     total_outstanding_amount DESC,
# MAGIC     maximum_dpd DESC
# MAGIC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER RISK CATEGORY SUMMARY
# MAGIC
# MAGIC WITH customer_risk AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         SUM(total_emi_outstanding) AS customer_outstanding,
# MAGIC         MAX(max_dpd) AS maximum_dpd,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN MAX(max_dpd) > 90 THEN 'CRITICAL'
# MAGIC             WHEN MAX(max_dpd) > 60 THEN 'HIGH'
# MAGIC             WHEN MAX(max_dpd) > 30 THEN 'MEDIUM'
# MAGIC             ELSE 'LOW'
# MAGIC         END AS risk_category
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC     GROUP BY customer_id
# MAGIC     HAVING SUM(total_emi_outstanding) > 0
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     risk_category,
# MAGIC
# MAGIC     COUNT(DISTINCT customer_id) AS customer_count,
# MAGIC
# MAGIC     ROUND(SUM(customer_outstanding), 2)
# MAGIC         AS total_outstanding,
# MAGIC
# MAGIC     ROUND(AVG(customer_outstanding), 2)
# MAGIC         AS average_customer_outstanding,
# MAGIC
# MAGIC     MAX(maximum_dpd) AS maximum_dpd,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(customer_outstanding)
# MAGIC         / SUM(SUM(customer_outstanding)) OVER (),
# MAGIC         2
# MAGIC     ) AS outstanding_exposure_pct
# MAGIC
# MAGIC FROM customer_risk
# MAGIC
# MAGIC GROUP BY risk_category
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE risk_category
# MAGIC         WHEN 'CRITICAL' THEN 1
# MAGIC         WHEN 'HIGH' THEN 2
# MAGIC         WHEN 'MEDIUM' THEN 3
# MAGIC         WHEN 'LOW' THEN 4
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER EXPOSURE CONCENTRATION
# MAGIC
# MAGIC WITH customer_exposure AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC         MAX(max_dpd) AS maximum_dpd,
# MAGIC         COUNT(DISTINCT loan_id) AS total_loans
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC     GROUP BY customer_id
# MAGIC     HAVING SUM(total_emi_outstanding) > 0
# MAGIC ),
# MAGIC
# MAGIC ranked_customers AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         total_loans,
# MAGIC         total_outstanding,
# MAGIC         maximum_dpd,
# MAGIC
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             ORDER BY total_outstanding DESC
# MAGIC         ) AS exposure_rank,
# MAGIC
# MAGIC         SUM(total_outstanding) OVER (
# MAGIC             ORDER BY total_outstanding DESC
# MAGIC             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC         ) AS cumulative_outstanding
# MAGIC
# MAGIC     FROM customer_exposure
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     exposure_rank,
# MAGIC     total_loans,
# MAGIC     ROUND(total_outstanding, 2) AS total_outstanding,
# MAGIC     maximum_dpd,
# MAGIC     ROUND(cumulative_outstanding, 2) AS cumulative_outstanding,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * cumulative_outstanding /
# MAGIC         SUM(total_outstanding) OVER (),
# MAGIC         2
# MAGIC     ) AS cumulative_exposure_pct
# MAGIC
# MAGIC FROM ranked_customers
# MAGIC
# MAGIC ORDER BY exposure_rank
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: LOAN RANKING WITHIN LOAN TYPE
# MAGIC
# MAGIC SELECT
# MAGIC     loan_id,
# MAGIC     customer_id,
# MAGIC     loan_type,
# MAGIC     principal_amount,
# MAGIC     total_emi_outstanding,
# MAGIC     max_dpd,
# MAGIC     loan_delinquency_bucket,
# MAGIC
# MAGIC     ROW_NUMBER() OVER (
# MAGIC         PARTITION BY loan_type
# MAGIC         ORDER BY total_emi_outstanding DESC
# MAGIC     ) AS loan_rank,
# MAGIC
# MAGIC     RANK() OVER (
# MAGIC         PARTITION BY loan_type
# MAGIC         ORDER BY total_emi_outstanding DESC
# MAGIC     ) AS exposure_rank
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC ORDER BY
# MAGIC     loan_type,
# MAGIC     loan_rank
# MAGIC
# MAGIC LIMIT 30;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: TOP 3 HIGHEST-EXPOSURE LOANS PER LOAN TYPE
# MAGIC
# MAGIC WITH ranked_loans AS (
# MAGIC     SELECT
# MAGIC         loan_id,
# MAGIC         customer_id,
# MAGIC         loan_type,
# MAGIC         principal_amount,
# MAGIC         total_emi_outstanding,
# MAGIC         max_dpd,
# MAGIC         loan_delinquency_bucket,
# MAGIC
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY loan_type
# MAGIC             ORDER BY total_emi_outstanding DESC, loan_id
# MAGIC         ) AS loan_rank
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC )
# MAGIC
# MAGIC SELECT *
# MAGIC FROM ranked_loans
# MAGIC WHERE loan_rank <= 3
# MAGIC ORDER BY loan_type, loan_rank;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: LOAN-LEVEL EXPOSURE CONCENTRATION
# MAGIC
# MAGIC WITH ranked_exposure AS (
# MAGIC     SELECT
# MAGIC         loan_id,
# MAGIC         customer_id,
# MAGIC         loan_type,
# MAGIC         total_emi_outstanding,
# MAGIC
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             ORDER BY total_emi_outstanding DESC, loan_id
# MAGIC         ) AS exposure_rank,
# MAGIC
# MAGIC         SUM(total_emi_outstanding) OVER (
# MAGIC             ORDER BY total_emi_outstanding DESC, loan_id
# MAGIC             ROWS BETWEEN UNBOUNDED PRECEDING
# MAGIC             AND CURRENT ROW
# MAGIC         ) AS cumulative_outstanding,
# MAGIC
# MAGIC         SUM(total_emi_outstanding) OVER () AS portfolio_outstanding
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     loan_id,
# MAGIC     customer_id,
# MAGIC     loan_type,
# MAGIC     total_emi_outstanding,
# MAGIC     exposure_rank,
# MAGIC     cumulative_outstanding,
# MAGIC
# MAGIC     ROUND(
# MAGIC         cumulative_outstanding * 100.0
# MAGIC         / portfolio_outstanding,
# MAGIC         2
# MAGIC     ) AS cumulative_exposure_pct
# MAGIC
# MAGIC FROM ranked_exposure
# MAGIC WHERE exposure_rank <= 10
# MAGIC ORDER BY exposure_rank;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER-LEVEL EXPOSURE CONCENTRATION
# MAGIC
# MAGIC WITH customer_exposure AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC         SUM(principal_amount) AS total_principal,
# MAGIC         SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC         MAX(max_dpd) AS max_dpd
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC ranked_customers AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             ORDER BY total_outstanding DESC, customer_id
# MAGIC         ) AS customer_rank,
# MAGIC
# MAGIC         SUM(total_outstanding) OVER (
# MAGIC             ORDER BY total_outstanding DESC, customer_id
# MAGIC             ROWS BETWEEN UNBOUNDED PRECEDING
# MAGIC             AND CURRENT ROW
# MAGIC         ) AS cumulative_outstanding,
# MAGIC
# MAGIC         SUM(total_outstanding) OVER () AS portfolio_outstanding
# MAGIC
# MAGIC     FROM customer_exposure
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     total_loans,
# MAGIC     total_principal,
# MAGIC     total_outstanding,
# MAGIC     max_dpd,
# MAGIC     customer_rank,
# MAGIC     cumulative_outstanding,
# MAGIC
# MAGIC     ROUND(
# MAGIC         cumulative_outstanding * 100.0
# MAGIC         / portfolio_outstanding,
# MAGIC         2
# MAGIC     ) AS cumulative_exposure_pct
# MAGIC
# MAGIC FROM ranked_customers
# MAGIC
# MAGIC ORDER BY customer_rank
# MAGIC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER RISK SEGMENTATION
# MAGIC
# MAGIC WITH customer_exposure AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC         SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC         MAX(max_dpd) AS max_dpd
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC customer_risk AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN total_outstanding = 0 THEN 'NO_OUTSTANDING'
# MAGIC             WHEN max_dpd > 90 THEN 'CRITICAL'
# MAGIC             WHEN max_dpd > 60 THEN 'HIGH'
# MAGIC             WHEN max_dpd > 30 THEN 'MEDIUM'
# MAGIC             WHEN max_dpd > 0 THEN 'LOW'
# MAGIC             ELSE 'CURRENT'
# MAGIC         END AS risk_category
# MAGIC
# MAGIC     FROM customer_exposure
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     risk_category,
# MAGIC     COUNT(*) AS customer_count,
# MAGIC     SUM(total_loans) AS total_loans,
# MAGIC     ROUND(SUM(total_outstanding), 2) AS total_outstanding,
# MAGIC     ROUND(AVG(total_outstanding), 2) AS avg_customer_outstanding,
# MAGIC     MAX(max_dpd) AS highest_dpd,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(total_outstanding) * 100.0
# MAGIC         / SUM(SUM(total_outstanding)) OVER (),
# MAGIC         2
# MAGIC     ) AS exposure_pct
# MAGIC
# MAGIC FROM customer_risk
# MAGIC
# MAGIC GROUP BY risk_category
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE risk_category
# MAGIC         WHEN 'CRITICAL' THEN 1
# MAGIC         WHEN 'HIGH' THEN 2
# MAGIC         WHEN 'MEDIUM' THEN 3
# MAGIC         WHEN 'LOW' THEN 4
# MAGIC         WHEN 'CURRENT' THEN 5
# MAGIC         ELSE 6
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CRITICAL CUSTOMER COLLECTION PRIORITY
# MAGIC
# MAGIC WITH customer_exposure AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC         SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC         MAX(max_dpd) AS max_dpd
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC customer_collections AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(*) AS total_collection_activities,
# MAGIC         SUM(pending_flag) AS pending_activities,
# MAGIC         SUM(escalated_flag) AS escalated_activities
# MAGIC
# MAGIC     FROM workspace.gold.fact_collection_activity
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC customer_risk AS (
# MAGIC     SELECT
# MAGIC         e.customer_id,
# MAGIC         e.total_loans,
# MAGIC         e.total_outstanding,
# MAGIC         e.max_dpd,
# MAGIC
# MAGIC         COALESCE(c.total_collection_activities, 0)
# MAGIC             AS total_collection_activities,
# MAGIC
# MAGIC         COALESCE(c.pending_activities, 0)
# MAGIC             AS pending_activities,
# MAGIC
# MAGIC         COALESCE(c.escalated_activities, 0)
# MAGIC             AS escalated_activities
# MAGIC
# MAGIC     FROM customer_exposure e
# MAGIC
# MAGIC     LEFT JOIN customer_collections c
# MAGIC         ON e.customer_id = c.customer_id
# MAGIC
# MAGIC     WHERE e.total_outstanding > 0
# MAGIC       AND e.max_dpd > 90
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     *,
# MAGIC     CASE
# MAGIC         WHEN escalated_activities = 0 THEN 'REVIEW_REQUIRED'
# MAGIC         WHEN pending_activities > 0 THEN 'FOLLOW_UP_REQUIRED'
# MAGIC         ELSE 'ESCALATION_RECORDED'
# MAGIC     END AS collection_attention_status
# MAGIC
# MAGIC FROM customer_risk
# MAGIC
# MAGIC ORDER BY
# MAGIC     total_outstanding DESC,
# MAGIC     max_dpd DESC
# MAGIC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: COLLECTION COVERAGE BY CUSTOMER RISK
# MAGIC
# MAGIC WITH customer_exposure AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC         SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC         MAX(max_dpd) AS max_dpd
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC customer_collections AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(*) AS collection_activity_count
# MAGIC
# MAGIC     FROM workspace.gold.fact_collection_activity
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC customer_risk AS (
# MAGIC     SELECT
# MAGIC         e.customer_id,
# MAGIC         e.total_outstanding,
# MAGIC         e.max_dpd,
# MAGIC
# MAGIC         COALESCE(c.collection_activity_count, 0)
# MAGIC             AS collection_activity_count,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN e.total_outstanding = 0 THEN 'NO_OUTSTANDING'
# MAGIC             WHEN e.max_dpd > 90 THEN 'CRITICAL'
# MAGIC             WHEN e.max_dpd > 60 THEN 'HIGH'
# MAGIC             WHEN e.max_dpd > 30 THEN 'MEDIUM'
# MAGIC             WHEN e.max_dpd > 0 THEN 'LOW'
# MAGIC             ELSE 'CURRENT'
# MAGIC         END AS risk_category
# MAGIC
# MAGIC     FROM customer_exposure e
# MAGIC
# MAGIC     LEFT JOIN customer_collections c
# MAGIC         ON e.customer_id = c.customer_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     risk_category,
# MAGIC
# MAGIC     COUNT(*) AS total_customers,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN collection_activity_count > 0
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS customers_with_collection_activity,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN collection_activity_count = 0
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS customers_without_collection_activity,
# MAGIC
# MAGIC     SUM(collection_activity_count) AS total_collection_activities,
# MAGIC
# MAGIC     ROUND(SUM(total_outstanding), 2) AS total_outstanding,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(
# MAGIC             CASE WHEN collection_activity_count = 0
# MAGIC                  THEN total_outstanding ELSE 0 END
# MAGIC         ),
# MAGIC         2
# MAGIC     ) AS outstanding_without_collection_activity
# MAGIC
# MAGIC FROM customer_risk
# MAGIC
# MAGIC GROUP BY risk_category
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE risk_category
# MAGIC         WHEN 'CRITICAL' THEN 1
# MAGIC         WHEN 'HIGH' THEN 2
# MAGIC         WHEN 'MEDIUM' THEN 3
# MAGIC         WHEN 'LOW' THEN 4
# MAGIC         WHEN 'CURRENT' THEN 5
# MAGIC         ELSE 6
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: COLLECTION INTENSITY BY RISK CATEGORY
# MAGIC
# MAGIC WITH customer_exposure AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC         MAX(max_dpd) AS max_dpd
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC customer_collections AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(*) AS collection_activities
# MAGIC
# MAGIC     FROM workspace.gold.fact_collection_activity
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC customer_risk AS (
# MAGIC     SELECT
# MAGIC         e.customer_id,
# MAGIC         e.total_outstanding,
# MAGIC
# MAGIC         COALESCE(c.collection_activities, 0)
# MAGIC             AS collection_activities,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN e.total_outstanding = 0 THEN 'NO_OUTSTANDING'
# MAGIC             WHEN e.max_dpd > 90 THEN 'CRITICAL'
# MAGIC             WHEN e.max_dpd > 60 THEN 'HIGH'
# MAGIC             WHEN e.max_dpd > 30 THEN 'MEDIUM'
# MAGIC             WHEN e.max_dpd > 0 THEN 'LOW'
# MAGIC             ELSE 'CURRENT'
# MAGIC         END AS risk_category
# MAGIC
# MAGIC     FROM customer_exposure e
# MAGIC
# MAGIC     LEFT JOIN customer_collections c
# MAGIC         ON e.customer_id = c.customer_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     risk_category,
# MAGIC
# MAGIC     COUNT(*) AS customer_count,
# MAGIC
# MAGIC     SUM(collection_activities) AS total_activities,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(total_outstanding),
# MAGIC         2
# MAGIC     ) AS avg_outstanding_per_customer,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(collection_activities),
# MAGIC         2
# MAGIC     ) AS avg_activities_per_customer,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(collection_activities) * 100000.0
# MAGIC         / NULLIF(SUM(total_outstanding), 0),
# MAGIC         2
# MAGIC     ) AS activities_per_lakh_outstanding
# MAGIC
# MAGIC FROM customer_risk
# MAGIC
# MAGIC GROUP BY risk_category
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE risk_category
# MAGIC         WHEN 'CRITICAL' THEN 1
# MAGIC         WHEN 'HIGH' THEN 2
# MAGIC         WHEN 'MEDIUM' THEN 3
# MAGIC         WHEN 'LOW' THEN 4
# MAGIC         ELSE 5
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER COLLECTION ACTIVITY CONTRIBUTION
# MAGIC
# MAGIC WITH customer_activity AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(*) AS total_activities,
# MAGIC         SUM(pending_flag) AS pending_activities,
# MAGIC         SUM(escalated_flag) AS escalated_activities
# MAGIC
# MAGIC     FROM workspace.gold.fact_collection_activity
# MAGIC     GROUP BY customer_id
# MAGIC ),
# MAGIC
# MAGIC ranked_activity AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             ORDER BY total_activities DESC, customer_id
# MAGIC         ) AS activity_rank,
# MAGIC
# MAGIC         SUM(total_activities) OVER (
# MAGIC             ORDER BY total_activities DESC, customer_id
# MAGIC             ROWS BETWEEN UNBOUNDED PRECEDING
# MAGIC             AND CURRENT ROW
# MAGIC         ) AS cumulative_activities,
# MAGIC
# MAGIC         SUM(total_activities) OVER () AS portfolio_activities
# MAGIC
# MAGIC     FROM customer_activity
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     total_activities,
# MAGIC     pending_activities,
# MAGIC     escalated_activities,
# MAGIC     activity_rank,
# MAGIC     cumulative_activities,
# MAGIC
# MAGIC     ROUND(
# MAGIC         total_activities * 100.0 / portfolio_activities,
# MAGIC         2
# MAGIC     ) AS activity_contribution_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         cumulative_activities * 100.0 / portfolio_activities,
# MAGIC         2
# MAGIC     ) AS cumulative_activity_pct
# MAGIC
# MAGIC FROM ranked_activity
# MAGIC
# MAGIC ORDER BY activity_rank
# MAGIC
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: COLLECTION CHANNEL PERFORMANCE MATRIX
# MAGIC
# MAGIC SELECT
# MAGIC     collection_mode,
# MAGIC
# MAGIC     COUNT(*) AS total_activities,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN collection_status = 'PENDING'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS pending_activities,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN collection_status = 'ESCALATED'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS escalated_activities,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(
# MAGIC             CASE WHEN collection_status = 'ESCALATED'
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) * 100.0 / COUNT(*),
# MAGIC         2
# MAGIC     ) AS escalation_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(recovery_amount),
# MAGIC         2
# MAGIC     ) AS total_recovery_amount
# MAGIC
# MAGIC FROM workspace.gold.fact_collection_activity
# MAGIC
# MAGIC GROUP BY collection_mode
# MAGIC
# MAGIC ORDER BY total_activities DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: COLLECTION CHANNEL VS DELINQUENCY SEVERITY
# MAGIC
# MAGIC SELECT
# MAGIC     f.collection_mode,
# MAGIC     p.loan_delinquency_bucket,
# MAGIC
# MAGIC     COUNT(*) AS total_activities,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN f.collection_status = 'PENDING'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS pending_activities,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN f.collection_status = 'ESCALATED'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS escalated_activities,
# MAGIC
# MAGIC     COUNT(DISTINCT f.loan_id) AS distinct_loans,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(f.recovery_amount),
# MAGIC         2
# MAGIC     ) AS total_recovery_amount
# MAGIC
# MAGIC FROM workspace.gold.fact_collection_activity f
# MAGIC
# MAGIC INNER JOIN workspace.gold.fact_loan_performance p
# MAGIC     ON f.loan_id = p.loan_id
# MAGIC
# MAGIC GROUP BY
# MAGIC     f.collection_mode,
# MAGIC     p.loan_delinquency_bucket
# MAGIC
# MAGIC ORDER BY
# MAGIC     p.loan_delinquency_bucket,
# MAGIC     total_activities DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: COLLECTION WORKLOAD VS OUTSTANDING EXPOSURE
# MAGIC
# MAGIC SELECT
# MAGIC     p.loan_delinquency_bucket,
# MAGIC
# MAGIC     COUNT(DISTINCT p.loan_id) AS total_loans,
# MAGIC
# MAGIC     SUM(p.total_emi_outstanding) AS total_outstanding,
# MAGIC
# MAGIC     COUNT(DISTINCT f.collection_id) AS total_collection_activities,
# MAGIC
# MAGIC     COUNT(DISTINCT f.loan_id) AS loans_with_collection_activity,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(p.total_emi_outstanding) /
# MAGIC         NULLIF(COUNT(DISTINCT p.loan_id), 0),
# MAGIC         2
# MAGIC     ) AS avg_outstanding_per_loan,
# MAGIC
# MAGIC     ROUND(
# MAGIC         COUNT(DISTINCT f.collection_id) * 100000 /
# MAGIC         NULLIF(SUM(p.total_emi_outstanding), 0),
# MAGIC         2
# MAGIC     ) AS activities_per_lakh_outstanding
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance p
# MAGIC
# MAGIC LEFT JOIN workspace.gold.fact_collection_activity f
# MAGIC     ON p.loan_id = f.loan_id
# MAGIC
# MAGIC WHERE p.loan_delinquency_status = 'DELINQUENT'
# MAGIC
# MAGIC GROUP BY
# MAGIC     p.loan_delinquency_bucket
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE p.loan_delinquency_bucket
# MAGIC         WHEN 'DPD_1_30' THEN 1
# MAGIC         WHEN 'DPD_31_60' THEN 2
# MAGIC         WHEN 'DPD_61_90' THEN 3
# MAGIC         WHEN 'DPD_90_PLUS' THEN 4
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: HIGH-RISK LOANS WITH LOW COLLECTION ACTIVITY
# MAGIC
# MAGIC SELECT
# MAGIC     p.loan_id,
# MAGIC     p.customer_id,
# MAGIC     p.loan_type,
# MAGIC     p.loan_delinquency_bucket,
# MAGIC     p.max_dpd,
# MAGIC     p.total_emi_outstanding,
# MAGIC     p.overdue_emi_count,
# MAGIC
# MAGIC     COUNT(f.collection_id) AS collection_activities,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN f.collection_status = 'PENDING' THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS pending_activities,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN f.collection_status = 'ESCALATED' THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS escalated_activities
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance p
# MAGIC
# MAGIC LEFT JOIN workspace.gold.fact_collection_activity f
# MAGIC     ON p.loan_id = f.loan_id
# MAGIC
# MAGIC WHERE
# MAGIC     p.loan_delinquency_status = 'DELINQUENT'
# MAGIC     AND p.max_dpd >= 90
# MAGIC
# MAGIC GROUP BY
# MAGIC     p.loan_id,
# MAGIC     p.customer_id,
# MAGIC     p.loan_type,
# MAGIC     p.loan_delinquency_bucket,
# MAGIC     p.max_dpd,
# MAGIC     p.total_emi_outstanding,
# MAGIC     p.overdue_emi_count
# MAGIC
# MAGIC HAVING COUNT(f.collection_id) <= 1
# MAGIC
# MAGIC ORDER BY
# MAGIC     p.total_emi_outstanding DESC,
# MAGIC     p.max_dpd DESC
# MAGIC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: LOAN DISBURSEMENT COHORT ANALYSIS
# MAGIC
# MAGIC SELECT
# MAGIC     DATE_FORMAT(
# MAGIC         d.disbursement_date,
# MAGIC         'yyyy-MM'
# MAGIC     ) AS disbursement_month,
# MAGIC
# MAGIC     d.loan_type,
# MAGIC
# MAGIC     COUNT(DISTINCT d.loan_id) AS total_loans,
# MAGIC
# MAGIC     SUM(d.principal_amount) AS total_principal_disbursed,
# MAGIC
# MAGIC     SUM(p.total_emi_outstanding) AS total_emi_outstanding,
# MAGIC
# MAGIC     COUNT(
# MAGIC         DISTINCT CASE
# MAGIC             WHEN p.loan_delinquency_status = 'DELINQUENT'
# MAGIC             THEN p.loan_id
# MAGIC         END
# MAGIC     ) AS delinquent_loans,
# MAGIC
# MAGIC     ROUND(
# MAGIC         COUNT(
# MAGIC             DISTINCT CASE
# MAGIC                 WHEN p.loan_delinquency_status = 'DELINQUENT'
# MAGIC                 THEN p.loan_id
# MAGIC             END
# MAGIC         ) * 100.0 /
# MAGIC         NULLIF(COUNT(DISTINCT d.loan_id), 0),
# MAGIC         2
# MAGIC     ) AS delinquency_rate_pct
# MAGIC
# MAGIC FROM workspace.gold.dim_loan d
# MAGIC
# MAGIC INNER JOIN workspace.gold.fact_loan_performance p
# MAGIC     ON d.loan_id = p.loan_id
# MAGIC
# MAGIC GROUP BY
# MAGIC     DATE_FORMAT(d.disbursement_date, 'yyyy-MM'),
# MAGIC     d.loan_type
# MAGIC
# MAGIC ORDER BY
# MAGIC     disbursement_month,
# MAGIC     d.loan_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: LOAN AGE VS DELINQUENCY ANALYSIS
# MAGIC
# MAGIC WITH loan_age AS (
# MAGIC     SELECT
# MAGIC         p.loan_id,
# MAGIC         p.loan_type,
# MAGIC         p.loan_delinquency_status,
# MAGIC         p.total_emi_outstanding,
# MAGIC         p.max_dpd,
# MAGIC
# MAGIC         FLOOR(
# MAGIC             MONTHS_BETWEEN(
# MAGIC                 TO_DATE(p.as_of_date),
# MAGIC                 TO_DATE(d.disbursement_date)
# MAGIC             )
# MAGIC         ) AS loan_age_months
# MAGIC
# MAGIC     FROM workspace.gold.fact_loan_performance p
# MAGIC
# MAGIC     INNER JOIN workspace.gold.dim_loan d
# MAGIC         ON p.loan_id = d.loan_id
# MAGIC ),
# MAGIC
# MAGIC loan_age_bands AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN loan_age_months < 6 THEN '0-5 MONTHS'
# MAGIC             WHEN loan_age_months < 12 THEN '6-11 MONTHS'
# MAGIC             WHEN loan_age_months < 18 THEN '12-17 MONTHS'
# MAGIC             ELSE '18+ MONTHS'
# MAGIC         END AS loan_age_band
# MAGIC
# MAGIC     FROM loan_age
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     loan_age_band,
# MAGIC
# MAGIC     COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC
# MAGIC     COUNT(
# MAGIC         DISTINCT CASE
# MAGIC             WHEN loan_delinquency_status = 'DELINQUENT'
# MAGIC             THEN loan_id
# MAGIC         END
# MAGIC     ) AS delinquent_loans,
# MAGIC
# MAGIC     ROUND(
# MAGIC         COUNT(
# MAGIC             DISTINCT CASE
# MAGIC                 WHEN loan_delinquency_status = 'DELINQUENT'
# MAGIC                 THEN loan_id
# MAGIC             END
# MAGIC         ) * 100.0 /
# MAGIC         NULLIF(COUNT(DISTINCT loan_id), 0),
# MAGIC         2
# MAGIC     ) AS delinquency_rate_pct,
# MAGIC
# MAGIC     ROUND(SUM(total_emi_outstanding), 2) AS total_outstanding,
# MAGIC
# MAGIC     ROUND(AVG(loan_age_months), 2) AS avg_loan_age_months,
# MAGIC
# MAGIC     MAX(max_dpd) AS maximum_dpd
# MAGIC
# MAGIC FROM loan_age_bands
# MAGIC
# MAGIC GROUP BY loan_age_band
# MAGIC
# MAGIC ORDER BY
# MAGIC     CASE loan_age_band
# MAGIC         WHEN '0-5 MONTHS' THEN 1
# MAGIC         WHEN '6-11 MONTHS' THEN 2
# MAGIC         WHEN '12-17 MONTHS' THEN 3
# MAGIC         ELSE 4
# MAGIC     END;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: LOAN AGE AND DPD CHRONOLOGY CHECK
# MAGIC
# MAGIC SELECT
# MAGIC     p.loan_id,
# MAGIC     p.customer_id,
# MAGIC     d.disbursement_date,
# MAGIC     p.as_of_date,
# MAGIC     p.max_dpd,
# MAGIC     p.total_emi_outstanding,
# MAGIC     p.overdue_emi_count,
# MAGIC
# MAGIC     DATEDIFF(
# MAGIC         TO_DATE(p.as_of_date),
# MAGIC         TO_DATE(d.disbursement_date)
# MAGIC     ) AS loan_age_days,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN p.max_dpd >
# MAGIC              DATEDIFF(
# MAGIC                  TO_DATE(p.as_of_date),
# MAGIC                  TO_DATE(d.disbursement_date)
# MAGIC              )
# MAGIC         THEN 'REVIEW_REQUIRED'
# MAGIC         ELSE 'VALID'
# MAGIC     END AS chronology_status
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance p
# MAGIC
# MAGIC INNER JOIN workspace.gold.dim_loan d
# MAGIC     ON p.loan_id = d.loan_id
# MAGIC
# MAGIC WHERE p.loan_delinquency_status = 'DELINQUENT'
# MAGIC
# MAGIC ORDER BY
# MAGIC     chronology_status DESC,
# MAGIC     p.max_dpd DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: LOAN-LEVEL VS EMI-LEVEL MAX DPD RECONCILIATION
# MAGIC
# MAGIC WITH emi_dpd AS (
# MAGIC     SELECT
# MAGIC         loan_id,
# MAGIC         MAX(dpd) AS calculated_max_dpd,
# MAGIC         COUNT(
# MAGIC             CASE WHEN outstanding_amount > 0
# MAGIC                  AND dpd > 0
# MAGIC                  THEN 1 END
# MAGIC         ) AS overdue_emi_count
# MAGIC     FROM workspace.gold.fact_emi_delinquency
# MAGIC     GROUP BY loan_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     p.loan_id,
# MAGIC     p.max_dpd AS loan_level_max_dpd,
# MAGIC     COALESCE(e.calculated_max_dpd, 0) AS emi_level_max_dpd,
# MAGIC
# MAGIC     p.overdue_emi_count AS loan_level_overdue_emi_count,
# MAGIC     COALESCE(e.overdue_emi_count, 0) AS emi_level_overdue_emi_count,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN p.max_dpd = COALESCE(e.calculated_max_dpd, 0)
# MAGIC          AND p.overdue_emi_count = COALESCE(e.overdue_emi_count, 0)
# MAGIC         THEN 'MATCH'
# MAGIC         ELSE 'MISMATCH'
# MAGIC     END AS reconciliation_status
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance p
# MAGIC
# MAGIC LEFT JOIN emi_dpd e
# MAGIC     ON p.loan_id = e.loan_id
# MAGIC
# MAGIC ORDER BY
# MAGIC     reconciliation_status DESC,
# MAGIC     p.loan_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: REPAYMENT BEHAVIOUR BY LOAN TYPE
# MAGIC
# MAGIC SELECT
# MAGIC     l.loan_type,
# MAGIC
# MAGIC     COUNT(r.payment_id) AS total_payment_attempts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN r.payment_status = 'SUCCESS'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS successful_attempts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN r.payment_status = 'FAILED'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS failed_attempts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(
# MAGIC             CASE WHEN r.payment_status = 'SUCCESS'
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) * 100.0 /
# MAGIC         NULLIF(COUNT(r.payment_id), 0),
# MAGIC         2
# MAGIC     ) AS attempt_success_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(r.successful_payment_amount),
# MAGIC         2
# MAGIC     ) AS successful_cash_received
# MAGIC
# MAGIC FROM workspace.gold.fact_repayment r
# MAGIC
# MAGIC INNER JOIN workspace.gold.dim_loan l
# MAGIC     ON r.loan_id = l.loan_id
# MAGIC
# MAGIC GROUP BY l.loan_type
# MAGIC
# MAGIC ORDER BY attempt_success_rate_pct DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: FAILED REPAYMENTS VS LOAN DELINQUENCY
# MAGIC
# MAGIC SELECT
# MAGIC     l.loan_type,
# MAGIC     p.loan_delinquency_status,
# MAGIC     p.loan_delinquency_bucket,
# MAGIC
# MAGIC     COUNT(r.payment_id) AS total_attempts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN r.payment_status = 'FAILED'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS failed_attempts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN r.payment_status = 'SUCCESS'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS successful_attempts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(
# MAGIC             CASE WHEN r.payment_status = 'FAILED'
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) * 100.0 /
# MAGIC         NULLIF(COUNT(r.payment_id), 0),
# MAGIC         2
# MAGIC     ) AS failure_rate_pct
# MAGIC
# MAGIC FROM workspace.gold.fact_repayment r
# MAGIC
# MAGIC INNER JOIN workspace.gold.dim_loan l
# MAGIC     ON r.loan_id = l.loan_id
# MAGIC
# MAGIC INNER JOIN workspace.gold.fact_loan_performance p
# MAGIC     ON r.loan_id = p.loan_id
# MAGIC
# MAGIC GROUP BY
# MAGIC     l.loan_type,
# MAGIC     p.loan_delinquency_status,
# MAGIC     p.loan_delinquency_bucket
# MAGIC
# MAGIC ORDER BY
# MAGIC     l.loan_type,
# MAGIC     p.loan_delinquency_status,
# MAGIC     failed_attempts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: REPAYMENT FAILURE RATE BY CURRENT LOAN STATUS
# MAGIC
# MAGIC SELECT
# MAGIC     p.loan_delinquency_status,
# MAGIC
# MAGIC     COUNT(r.payment_id) AS total_attempts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN r.payment_status = 'FAILED'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS failed_attempts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN r.payment_status = 'SUCCESS'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS successful_attempts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(
# MAGIC             CASE WHEN r.payment_status = 'FAILED'
# MAGIC                  THEN 1 ELSE 0 END
# MAGIC         ) * 100.0 /
# MAGIC         NULLIF(COUNT(r.payment_id), 0),
# MAGIC         2
# MAGIC     ) AS failure_rate_pct,
# MAGIC
# MAGIC     COUNT(DISTINCT r.loan_id) AS distinct_loans
# MAGIC
# MAGIC FROM workspace.gold.fact_repayment r
# MAGIC
# MAGIC INNER JOIN workspace.gold.fact_loan_performance p
# MAGIC     ON r.loan_id = p.loan_id
# MAGIC
# MAGIC GROUP BY
# MAGIC     p.loan_delinquency_status
# MAGIC
# MAGIC ORDER BY
# MAGIC     failure_rate_pct DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER-LEVEL REPAYMENT BEHAVIOUR
# MAGIC
# MAGIC WITH repayment_metrics AS (
# MAGIC     SELECT
# MAGIC         loan_id,
# MAGIC         COUNT(payment_id) AS total_attempts,
# MAGIC         SUM(CASE WHEN payment_status = 'SUCCESS' THEN 1 ELSE 0 END)
# MAGIC             AS successful_attempts,
# MAGIC         SUM(CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END)
# MAGIC             AS failed_attempts
# MAGIC     FROM workspace.gold.fact_repayment
# MAGIC     GROUP BY loan_id
# MAGIC ),
# MAGIC
# MAGIC customer_repayments AS (
# MAGIC     SELECT
# MAGIC         l.customer_id,
# MAGIC         SUM(r.total_attempts) AS total_attempts,
# MAGIC         SUM(r.successful_attempts) AS successful_attempts,
# MAGIC         SUM(r.failed_attempts) AS failed_attempts
# MAGIC     FROM repayment_metrics r
# MAGIC     INNER JOIN workspace.gold.dim_loan l
# MAGIC         ON r.loan_id = l.loan_id
# MAGIC     GROUP BY l.customer_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     c.customer_id,
# MAGIC     c.customer_name,
# MAGIC
# MAGIC     p.loan_count,
# MAGIC     p.total_emi_outstanding,
# MAGIC     p.max_dpd,
# MAGIC
# MAGIC     r.total_attempts,
# MAGIC     r.successful_attempts,
# MAGIC     r.failed_attempts,
# MAGIC
# MAGIC     ROUND(
# MAGIC         r.failed_attempts * 100.0 /
# MAGIC         NULLIF(r.total_attempts, 0),
# MAGIC         2
# MAGIC     ) AS failure_rate_pct,
# MAGIC
# MAGIC     p.loan_delinquency_status,
# MAGIC     p.loan_delinquency_bucket
# MAGIC
# MAGIC FROM customer_repayments r
# MAGIC
# MAGIC INNER JOIN (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         COUNT(DISTINCT loan_id) AS loan_count,
# MAGIC         SUM(total_emi_outstanding) AS total_emi_outstanding,
# MAGIC         MAX(max_dpd) AS max_dpd,
# MAGIC         MAX(loan_delinquency_status) AS loan_delinquency_status,
# MAGIC         MAX(loan_delinquency_bucket) AS loan_delinquency_bucket
# MAGIC     FROM workspace.gold.fact_loan_performance
# MAGIC     GROUP BY customer_id
# MAGIC ) p
# MAGIC     ON r.customer_id = p.customer_id
# MAGIC
# MAGIC INNER JOIN workspace.gold.dim_customer c
# MAGIC     ON r.customer_id = c.customer_id
# MAGIC
# MAGIC ORDER BY
# MAGIC     r.failed_attempts DESC,
# MAGIC     failure_rate_pct DESC,
# MAGIC     p.total_emi_outstanding DESC
# MAGIC
# MAGIC LIMIT 20;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER-LEVEL RISK CLASSIFICATION
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC
# MAGIC     COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC
# MAGIC     SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN loan_delinquency_status = 'DELINQUENT'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS delinquent_loans,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN loan_delinquency_status = 'NOT_DELINQUENT'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS non_delinquent_loans,
# MAGIC
# MAGIC     MAX(max_dpd) AS customer_max_dpd,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN MAX(max_dpd) > 90 THEN 'CRITICAL'
# MAGIC         WHEN MAX(max_dpd) > 60 THEN 'HIGH'
# MAGIC         WHEN MAX(max_dpd) > 30 THEN 'MEDIUM'
# MAGIC         WHEN MAX(max_dpd) > 0 THEN 'LOW'
# MAGIC         ELSE 'NO_DELINQUENCY'
# MAGIC     END AS customer_risk_category,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN SUM(total_emi_outstanding) > 0
# MAGIC              AND MAX(max_dpd) > 90
# MAGIC             THEN 'PRIORITY_1'
# MAGIC
# MAGIC         WHEN SUM(total_emi_outstanding) > 0
# MAGIC              AND MAX(max_dpd) > 60
# MAGIC             THEN 'PRIORITY_2'
# MAGIC
# MAGIC         WHEN SUM(total_emi_outstanding) > 0
# MAGIC             THEN 'PRIORITY_3'
# MAGIC
# MAGIC         ELSE 'NO_ACTION_FROM_CURRENT_EXPOSURE'
# MAGIC     END AS collection_priority
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC GROUP BY customer_id
# MAGIC
# MAGIC ORDER BY
# MAGIC     customer_max_dpd DESC,
# MAGIC     total_outstanding DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- LOANGUARD: CUSTOMER-LEVEL RISK CLASSIFICATION
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC
# MAGIC     COUNT(DISTINCT loan_id) AS total_loans,
# MAGIC
# MAGIC     SUM(total_emi_outstanding) AS total_outstanding,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN loan_delinquency_status = 'DELINQUENT'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS delinquent_loans,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN loan_delinquency_status = 'NOT_DELINQUENT'
# MAGIC              THEN 1 ELSE 0 END
# MAGIC     ) AS non_delinquent_loans,
# MAGIC
# MAGIC     MAX(max_dpd) AS customer_max_dpd,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN MAX(max_dpd) > 90 THEN 'CRITICAL'
# MAGIC         WHEN MAX(max_dpd) > 60 THEN 'HIGH'
# MAGIC         WHEN MAX(max_dpd) > 30 THEN 'MEDIUM'
# MAGIC         WHEN MAX(max_dpd) > 0 THEN 'LOW'
# MAGIC         ELSE 'NO_DELINQUENCY'
# MAGIC     END AS customer_risk_category,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN SUM(total_emi_outstanding) > 0
# MAGIC              AND MAX(max_dpd) > 90
# MAGIC             THEN 'PRIORITY_1'
# MAGIC
# MAGIC         WHEN SUM(total_emi_outstanding) > 0
# MAGIC              AND MAX(max_dpd) > 60
# MAGIC             THEN 'PRIORITY_2'
# MAGIC
# MAGIC         WHEN SUM(total_emi_outstanding) > 0
# MAGIC             THEN 'PRIORITY_3'
# MAGIC
# MAGIC         ELSE 'NO_ACTION_FROM_CURRENT_EXPOSURE'
# MAGIC     END AS collection_priority
# MAGIC
# MAGIC FROM workspace.gold.fact_loan_performance
# MAGIC
# MAGIC GROUP BY customer_id
# MAGIC
# MAGIC ORDER BY
# MAGIC     customer_max_dpd DESC,
# MAGIC     total_outstanding DESC;

# COMMAND ----------

