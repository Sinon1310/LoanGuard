# Databricks notebook source
# MAGIC %md
# MAGIC # LoanGuard — Detailed Data Dictionary
# MAGIC
# MAGIC ## Objective
# MAGIC
# MAGIC Document the structure, meaning and business usage of
# MAGIC the Gold layer tables and curated analytics views.
# MAGIC
# MAGIC ## Documentation Scope
# MAGIC
# MAGIC 1. Dimension Tables
# MAGIC 2. Fact Tables
# MAGIC 3. Aggregate Analytical Tables
# MAGIC 4. Curated SQL Views
# MAGIC
# MAGIC ## Metadata Captured
# MAGIC
# MAGIC - Database object name
# MAGIC - Column name
# MAGIC - Data type
# MAGIC - Business definition
# MAGIC - Source or derivation
# MAGIC - Business usage
# MAGIC
# MAGIC ## Source Schema
# MAGIC
# MAGIC workspace.gold
# MAGIC
# MAGIC ## Reporting Snapshot
# MAGIC
# MAGIC 2026-11-02

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_name,
# MAGIC     column_name,
# MAGIC     ordinal_position,
# MAGIC     data_type,
# MAGIC     is_nullable
# MAGIC FROM workspace.information_schema.columns
# MAGIC WHERE table_schema = 'gold'
# MAGIC   AND (
# MAGIC       table_name IN (
# MAGIC           'dim_customer',
# MAGIC           'dim_loan',
# MAGIC           'dim_date',
# MAGIC           'fact_repayment',
# MAGIC           'fact_emi_delinquency',
# MAGIC           'fact_collection_activity',
# MAGIC           'fact_loan_performance',
# MAGIC           'gold_portfolio_summary',
# MAGIC           'gold_delinquency_summary',
# MAGIC           'gold_monthly_repayment_summary',
# MAGIC           'gold_collection_activity_summary',
# MAGIC           'gold_collection_risk_summary',
# MAGIC           'vw_customer_360',
# MAGIC           'vw_portfolio_kpis',
# MAGIC           'vw_collection_priority',
# MAGIC           'vw_loan_risk_profile',
# MAGIC           'vw_repayment_performance'
# MAGIC       )
# MAGIC   )
# MAGIC ORDER BY
# MAGIC     table_name,
# MAGIC     ordinal_position;

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # 1. Dimension Tables
# MAGIC
# MAGIC Dimension tables provide descriptive business context for analytical reporting and are used to enrich fact records.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 1.1 dim_customer
# MAGIC
# MAGIC **Schema:** `workspace.gold.dim_customer`
# MAGIC
# MAGIC **Grain:** One row per customer  
# MAGIC **Record Count:** 200  
# MAGIC **Primary Key:** `customer_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | customer_id | STRING | Unique customer identifier |
# MAGIC | customer_name | STRING | Customer's full name |
# MAGIC | date_of_birth | DATE | Customer's date of birth |
# MAGIC | city | STRING | Customer's residential city |
# MAGIC | employment_type | STRING | Customer's employment category |
# MAGIC | annual_income | DECIMAL | Customer's annual income |
# MAGIC | customer_since | DATE | Date the customer relationship began |
# MAGIC | customer_age | INT | Customer age as of the reporting date |
# MAGIC | income_band | STRING | Categorised customer income segment |
# MAGIC | customer_tenure_years | INT | Duration of customer relationship in years |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold record was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Customer-level portfolio segmentation.
# MAGIC - Income and employment analysis.
# MAGIC - Customer relationship tenure analysis.
# MAGIC - Customer 360 reporting.
# MAGIC - Customer risk profiling.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 1.2 dim_loan
# MAGIC
# MAGIC **Schema:** `workspace.gold.dim_loan`
# MAGIC
# MAGIC **Grain:** One row per loan account  
# MAGIC **Record Count:** 180  
# MAGIC **Primary Key:** `loan_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | loan_id | STRING | Unique loan account identifier |
# MAGIC | application_id | STRING | Associated loan application identifier |
# MAGIC | customer_id | STRING | Identifier of the customer associated with the loan |
# MAGIC | customer_name | STRING | Borrower's full name |
# MAGIC | city | STRING | Customer's residential city |
# MAGIC | employment_type | STRING | Customer's employment category |
# MAGIC | annual_income | DECIMAL | Customer's annual income |
# MAGIC | income_band | STRING | Categorised customer income segment |
# MAGIC | loan_type | STRING | Loan product category |
# MAGIC | principal_amount | DECIMAL | Principal amount associated with the loan |
# MAGIC | requested_amount | DECIMAL | Amount requested by the applicant |
# MAGIC | approved_amount | DECIMAL | Amount approved by the lender |
# MAGIC | interest_rate | DECIMAL | Contractual loan interest rate |
# MAGIC | tenure_months | INT | Contractual loan tenure in months |
# MAGIC | application_date | DATE | Date of loan application |
# MAGIC | disbursement_date | DATE | Date the loan was disbursed |
# MAGIC | loan_status | STRING | Current loan account status |
# MAGIC | maturity_date | DATE | Contractual loan maturity date |
# MAGIC | loan_age_months | INT | Loan age in months as of the reporting date |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold record was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Loan portfolio analysis.
# MAGIC - Loan product segmentation.
# MAGIC - Customer-to-loan relationship analysis.
# MAGIC - Loan lifecycle monitoring.
# MAGIC - Loan-level risk profiling.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 1.3 dim_date
# MAGIC
# MAGIC **Schema:** `workspace.gold.dim_date`
# MAGIC
# MAGIC **Grain:** One row per calendar date  
# MAGIC **Record Count:** 1,826  
# MAGIC **Primary Key:** `date_key`
# MAGIC
# MAGIC **Date Range:** 2025-01-01 to 2029-12-31
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | calendar_date | DATE | Actual calendar date |
# MAGIC | date_key | INT | Date identifier in YYYYMMDD format |
# MAGIC | year | INT | Calendar year |
# MAGIC | quarter | INT | Calendar quarter |
# MAGIC | month | INT | Calendar month number |
# MAGIC | month_name | STRING | Calendar month name |
# MAGIC | month_year | STRING | Combined month and year display label |
# MAGIC | day | INT | Day of the month |
# MAGIC | day_of_week | STRING | Name of the weekday |
# MAGIC | day_of_week_number | INT | Numeric representation of weekday |
# MAGIC | week_of_year | INT | Calendar week number |
# MAGIC | is_weekend | BOOLEAN | Indicates whether the date falls on a weekend |
# MAGIC | is_month_start | BOOLEAN | Indicates whether the date is the first day of the month |
# MAGIC | is_month_end | BOOLEAN | Indicates whether the date is the last day of the month |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold record was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Time-based analytical reporting.
# MAGIC - Monthly and quarterly performance analysis.
# MAGIC - Repayment trend analysis.
# MAGIC - Date-based fact table relationships.
# MAGIC - Calendar-based filtering and aggregation.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 1.4 Dimension Relationship Summary
# MAGIC
# MAGIC | Dimension | Relationship | Related Table |
# MAGIC |---|---|---|
# MAGIC | dim_customer | One-to-Many | dim_loan |
# MAGIC | dim_loan | One-to-Many | fact_repayment |
# MAGIC | dim_loan | One-to-Many | fact_emi_delinquency |
# MAGIC | dim_loan | One-to-Many | fact_collection_activity |
# MAGIC | dim_date | One-to-Many | fact_repayment |
# MAGIC | dim_date | One-to-Many | fact_collection_activity |
# MAGIC
# MAGIC **Design Note:**
# MAGIC
# MAGIC Dimension tables store descriptive attributes, while fact tables store measurable business events and processes.
# MAGIC
# MAGIC The dimension model supports consistent customer, loan and time-based analysis across LoanGuard.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # 2. Fact Tables
# MAGIC
# MAGIC Fact tables store measurable business events and processes. Each fact table follows a defined grain to ensure accurate aggregation and prevent double counting.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 2.1 fact_repayment
# MAGIC
# MAGIC **Schema:** `workspace.gold.fact_repayment`
# MAGIC
# MAGIC **Grain:** One row per repayment attempt  
# MAGIC **Record Count:** 1,244  
# MAGIC **Primary Key:** `payment_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | payment_id | STRING | Unique repayment attempt identifier |
# MAGIC | emi_id | STRING | Identifier of the EMI associated with the repayment |
# MAGIC | loan_id | STRING | Associated loan account identifier |
# MAGIC | customer_id | STRING | Identifier of the customer making the repayment |
# MAGIC | date_key | INT | Date dimension key associated with the payment date |
# MAGIC | payment_date | DATE | Date on which the repayment was recorded |
# MAGIC | amount_paid | DECIMAL | Amount recorded for the repayment attempt |
# MAGIC | payment_status | STRING | Repayment outcome, such as SUCCESS or FAILED |
# MAGIC | successful_payment_amount | DECIMAL | Amount recognised as successfully received |
# MAGIC | failed_attempt_flag | INT | Indicator identifying failed repayment attempts |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold record was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Repayment success and failure analysis.
# MAGIC - Payment attempt monitoring.
# MAGIC - Cash received analysis.
# MAGIC - Loan-level repayment behaviour.
# MAGIC - Failed payment identification.
# MAGIC - Repayment trend reporting.
# MAGIC
# MAGIC **Important Business Rule:**
# MAGIC
# MAGIC Failed repayment attempts are retained for operational analysis. They must not be included in successful cash received calculations. Failed attempts in the current sample have no payment date and therefore are excluded from date-based monthly reporting.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 2.2 fact_emi_delinquency
# MAGIC
# MAGIC **Schema:** `workspace.gold.fact_emi_delinquency`
# MAGIC
# MAGIC **Grain:** One row per scheduled EMI  
# MAGIC **Record Count:** 1,080  
# MAGIC **Primary Key:** `emi_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | emi_id | STRING | Unique EMI schedule identifier |
# MAGIC | loan_id | STRING | Associated loan account identifier |
# MAGIC | installment_number | INT | Sequential installment number within the loan |
# MAGIC | due_date | DATE | Scheduled EMI payment due date |
# MAGIC | principal_due | DECIMAL | Principal component of the scheduled EMI |
# MAGIC | interest_due | DECIMAL | Interest component of the scheduled EMI |
# MAGIC | emi_amount | DECIMAL | Total scheduled EMI amount |
# MAGIC | _source_file | STRING | Name of the original source file |
# MAGIC | _ingested_at | TIMESTAMP | Timestamp when the record was ingested into Bronze |
# MAGIC | _batch_id | STRING | Identifier of the ingestion batch |
# MAGIC | _silver_processed_at | TIMESTAMP | Timestamp when the record was processed in Silver |
# MAGIC | total_successful_paid | DECIMAL | Total successful repayment amount allocated to the EMI |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts associated with the EMI |
# MAGIC | failed_attempts | LONG | Number of failed repayment attempts associated with the EMI |
# MAGIC | outstanding_amount | DECIMAL | Remaining unpaid EMI amount |
# MAGIC | settlement_status | STRING | EMI settlement classification |
# MAGIC | dpd | INT | Days past due as of the reporting date |
# MAGIC | delinquency_bucket | STRING | Delinquency category based on DPD |
# MAGIC | as_of_date | DATE | Reporting date used for delinquency calculation |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold record was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - EMI-level delinquency monitoring.
# MAGIC - Days Past Due (DPD) analysis.
# MAGIC - Outstanding EMI exposure calculation.
# MAGIC - Settlement status monitoring.
# MAGIC - Delinquency bucket reporting.
# MAGIC - Identification of overdue and partially paid EMIs.
# MAGIC
# MAGIC **Important Business Rules:**
# MAGIC
# MAGIC - Outstanding amount is calculated as the scheduled EMI amount minus successful payments, with a minimum value of zero.
# MAGIC - An EMI is classified as SETTLED when its outstanding amount is zero.
# MAGIC - An EMI with an outstanding balance and a future due date is classified as NOT_DUE.
# MAGIC - Partially paid and unpaid EMIs are classified using their outstanding balance and payment history.
# MAGIC - DPD is calculated relative to the reporting date, 2026-11-02.
# MAGIC - Delinquency buckets are CURRENT, DPD_1_30, DPD_31_60, DPD_61_90 and DPD_90_PLUS.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 2.3 fact_collection_activity
# MAGIC
# MAGIC **Schema:** `workspace.gold.fact_collection_activity`
# MAGIC
# MAGIC **Grain:** One row per collection activity  
# MAGIC **Record Count:** 258  
# MAGIC **Primary Key:** `collection_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | collection_id | STRING | Unique collection activity identifier |
# MAGIC | loan_id | STRING | Loan account associated with the collection activity |
# MAGIC | customer_id | STRING | Customer associated with the collection activity |
# MAGIC | date_key | INT | Date dimension key associated with the follow-up date |
# MAGIC | followup_date | DATE | Date on which the collection follow-up occurred |
# MAGIC | collection_mode | STRING | Collection communication channel, such as CALL, EMAIL or VISIT |
# MAGIC | collection_status | STRING | Collection activity status, such as PENDING or ESCALATED |
# MAGIC | recovery_amount | DECIMAL | Amount recovered through the collection activity |
# MAGIC | pending_flag | INT | Indicator identifying pending collection activities |
# MAGIC | escalated_flag | INT | Indicator identifying escalated collection activities |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold record was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Collection activity monitoring.
# MAGIC - Collection channel performance analysis.
# MAGIC - Pending and escalated follow-up tracking.
# MAGIC - Loan-level collection coverage.
# MAGIC - Collection workload analysis.
# MAGIC - Recovery amount reporting.
# MAGIC
# MAGIC **Important Business Rule:**
# MAGIC
# MAGIC Collection activities represent follow-up actions and must not be treated as successful repayment transactions. The current synthetic dataset contains zero recovery amounts, so collection activity counts should not be interpreted as cash recovery.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 2.4 fact_loan_performance
# MAGIC
# MAGIC **Schema:** `workspace.gold.fact_loan_performance`
# MAGIC
# MAGIC **Grain:** One row per loan account as of the reporting date  
# MAGIC **Record Count:** 180  
# MAGIC **Primary Key:** `loan_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | loan_id | STRING | Unique loan account identifier |
# MAGIC | application_id | STRING | Associated loan application identifier |
# MAGIC | customer_id | STRING | Customer associated with the loan |
# MAGIC | loan_type | STRING | Loan product category |
# MAGIC | principal_amount | DECIMAL | Principal amount associated with the loan |
# MAGIC | loan_status | STRING | Current loan account status |
# MAGIC | total_scheduled_emis | LONG | Total number of scheduled EMIs |
# MAGIC | total_scheduled_amount | DOUBLE | Total scheduled EMI amount |
# MAGIC | total_emi_paid | DOUBLE | Total successful amount paid towards scheduled EMIs |
# MAGIC | total_emi_outstanding | DOUBLE | Total outstanding amount across scheduled EMIs |
# MAGIC | outstanding_emi_count | LONG | Number of EMIs with an outstanding balance |
# MAGIC | overdue_emi_count | LONG | Number of EMIs overdue as of the reporting date |
# MAGIC | max_dpd | INT | Maximum DPD across the loan's overdue EMIs |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts associated with the loan |
# MAGIC | successful_payment_attempts | LONG | Number of successful repayment attempts |
# MAGIC | failed_payment_attempts | LONG | Number of failed repayment attempts |
# MAGIC | total_successful_cash_received | DOUBLE | Total successful repayment cash received for the loan |
# MAGIC | total_collection_activities | LONG | Total collection activities associated with the loan |
# MAGIC | pending_collection_activities | LONG | Number of pending collection activities |
# MAGIC | escalated_collection_activities | LONG | Number of escalated collection activities |
# MAGIC | total_collection_recovery | DOUBLE | Total recovery amount recorded through collection activities |
# MAGIC | as_of_date | DATE | Reporting date used for loan performance calculations |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold record was created |
# MAGIC | loan_delinquency_status | STRING | Overall loan delinquency classification |
# MAGIC | loan_delinquency_bucket | STRING | Loan-level delinquency bucket based on maximum DPD |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Consolidated loan performance monitoring.
# MAGIC - Loan-level outstanding exposure analysis.
# MAGIC - Delinquency classification and risk segmentation.
# MAGIC - Repayment behaviour analysis.
# MAGIC - Collection activity monitoring.
# MAGIC - Portfolio-level aggregation and reporting.
# MAGIC
# MAGIC **Important Engineering Decisions:**
# MAGIC
# MAGIC - The table maintains one record per loan account.
# MAGIC - EMI, repayment and collection metrics are independently aggregated by loan before being joined.
# MAGIC - This prevents join fanout and avoids double counting across fact tables.
# MAGIC - Loan delinquency is classified using overdue EMI information as of the reporting date.
# MAGIC - Maximum DPD represents the highest days-past-due value among the loan's overdue EMIs.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 2.5 Fact Table Design Summary
# MAGIC
# MAGIC | Fact Table | Grain | Primary Key | Business Focus |
# MAGIC |---|---|---|---|
# MAGIC | fact_repayment | One row per repayment attempt | payment_id | Repayment transactions |
# MAGIC | fact_emi_delinquency | One row per scheduled EMI | emi_id | EMI settlement and delinquency |
# MAGIC | fact_collection_activity | One row per collection activity | collection_id | Collection operations |
# MAGIC | fact_loan_performance | One row per loan account | loan_id | Consolidated loan performance |
# MAGIC
# MAGIC **Design Note:**
# MAGIC
# MAGIC The four fact tables represent different business grains. They should not be directly joined together without first considering their individual grains and aggregation levels.
# MAGIC
# MAGIC For example, joining repayment attempts directly with collection activities can multiply records when a loan has multiple repayments and multiple collection activities. LoanGuard avoids this by independently aggregating the respective facts before combining loan-level metrics.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # 3. Gold Aggregate Tables
# MAGIC
# MAGIC Gold aggregate tables contain pre-calculated business metrics designed for portfolio monitoring, operational reporting and analytical consumption.
# MAGIC
# MAGIC These tables reduce the need to repeatedly aggregate detailed fact records for commonly used business metrics.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 3.1 gold_portfolio_summary
# MAGIC
# MAGIC **Schema:** `workspace.gold.gold_portfolio_summary`
# MAGIC
# MAGIC **Grain:** One row per portfolio reporting snapshot  
# MAGIC **Record Count:** 1  
# MAGIC **Snapshot Date:** 2026-11-02
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | total_customers | LONG | Total number of customers in the portfolio |
# MAGIC | total_loans | LONG | Total number of loan accounts |
# MAGIC | total_principal_disbursed | DECIMAL | Total principal amount disbursed |
# MAGIC | active_loans | LONG | Number of active loan accounts |
# MAGIC | total_scheduled_emis | LONG | Total number of scheduled EMIs |
# MAGIC | total_scheduled_amount | DECIMAL | Total amount scheduled across EMIs |
# MAGIC | total_emi_paid | DECIMAL | Total successful EMI payments |
# MAGIC | total_emi_outstanding | DECIMAL | Total outstanding amount across scheduled EMIs |
# MAGIC | outstanding_emi_count | LONG | Number of EMIs with outstanding balances |
# MAGIC | overdue_emi_count | LONG | Number of overdue EMIs |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts |
# MAGIC | successful_payment_attempts | LONG | Total successful repayment attempts |
# MAGIC | failed_payment_attempts | LONG | Total failed repayment attempts |
# MAGIC | total_cash_received | DECIMAL | Total cash received through successful repayments |
# MAGIC | payment_attempt_success_rate | DOUBLE | Percentage of successful repayment attempts |
# MAGIC | delinquent_loans | LONG | Number of loans classified as delinquent |
# MAGIC | non_delinquent_loans | LONG | Number of loans classified as non-delinquent |
# MAGIC | loan_delinquency_rate | DOUBLE | Loan delinquency rate calculated at portfolio level |
# MAGIC | total_overdue_emis | LONG | Total number of overdue EMIs |
# MAGIC | total_collection_activities | LONG | Total recorded collection activities |
# MAGIC | pending_activities | LONG | Total pending collection activities |
# MAGIC | escalated_activities | LONG | Total escalated collection activities |
# MAGIC | call_activities | LONG | Total collection activities performed through calls |
# MAGIC | email_activities | LONG | Total collection activities performed through emails |
# MAGIC | visit_activities | LONG | Total collection activities performed through visits |
# MAGIC | total_collection_recovery | DECIMAL | Total recovery amount recorded through collection activities |
# MAGIC | as_of_date | DATE | Reporting date of the portfolio snapshot |
# MAGIC | portfolio_delinquency_rate_pct | DOUBLE | Portfolio delinquency rate expressed as a percentage |
# MAGIC | payment_attempt_success_rate_pct | DOUBLE | Payment attempt success rate expressed as a percentage |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold aggregate was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Overall portfolio health monitoring.
# MAGIC - Portfolio-level financial exposure reporting.
# MAGIC - Repayment performance monitoring.
# MAGIC - Delinquency rate tracking.
# MAGIC - Collection workload analysis.
# MAGIC - Executive KPI reporting.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 3.2 gold_delinquency_summary
# MAGIC
# MAGIC **Schema:** `workspace.gold.gold_delinquency_summary`
# MAGIC
# MAGIC **Grain:** One row per overdue EMI delinquency bucket  
# MAGIC **Record Count:** 4
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | delinquency_bucket | STRING | DPD category used to classify overdue EMIs |
# MAGIC | distinct_delinquent_loans | LONG | Number of distinct loans represented in the bucket |
# MAGIC | overdue_emi_count | LONG | Number of overdue EMIs in the bucket |
# MAGIC | scheduled_emi_amount | DECIMAL | Total scheduled EMI amount in the bucket |
# MAGIC | amount_paid | DECIMAL | Total successful amount paid towards the bucket's EMIs |
# MAGIC | outstanding_emi_amount | DECIMAL | Total outstanding EMI amount in the bucket |
# MAGIC | maximum_dpd | INT | Maximum days past due in the bucket |
# MAGIC | average_dpd | DOUBLE | Average days past due in the bucket |
# MAGIC | as_of_date | DATE | Reporting date used for delinquency calculations |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold aggregate was created |
# MAGIC | outstanding_exposure_pct | DECIMAL | Percentage contribution of the bucket to total overdue EMI outstanding |
# MAGIC | overdue_emi_share_pct | DOUBLE | Percentage contribution of the bucket to total overdue EMI count |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Delinquency distribution analysis.
# MAGIC - DPD bucket-level exposure monitoring.
# MAGIC - Identification of severe delinquency concentrations.
# MAGIC - Outstanding exposure comparison across risk categories.
# MAGIC - Portfolio risk reporting.
# MAGIC
# MAGIC **Important Business Rule:**
# MAGIC
# MAGIC A loan may have overdue EMIs in multiple DPD buckets. Therefore, summing `distinct_delinquent_loans` across buckets can count the same loan more than once.
# MAGIC
# MAGIC The `outstanding_exposure_pct` represents each bucket's share of total overdue EMI outstanding, while `overdue_emi_share_pct` represents its share of total overdue EMI count.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 3.3 gold_monthly_repayment_summary
# MAGIC
# MAGIC **Schema:** `workspace.gold.gold_monthly_repayment_summary`
# MAGIC
# MAGIC **Grain:** One row per calendar month with dated repayment activity  
# MAGIC **Record Count:** 13
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | payment_year | INT | Calendar year of repayment activity |
# MAGIC | payment_month | INT | Calendar month number of repayment activity |
# MAGIC | month_year | STRING | Combined month and year reporting label |
# MAGIC | total_payment_attempts | LONG | Number of dated repayment attempts in the month |
# MAGIC | successful_payment_attempts | LONG | Number of successful dated repayment attempts |
# MAGIC | failed_payment_attempts | LONG | Number of failed dated repayment attempts |
# MAGIC | total_cash_received | DECIMAL | Total successful repayment cash received during the month |
# MAGIC | payment_success_rate_pct | DOUBLE | Monthly success rate based on dated repayment attempts |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold aggregate was created |
# MAGIC | previous_month_cash | DECIMAL | Cash received in the preceding calendar month |
# MAGIC | cash_change_amount | DECIMAL | Difference between current-month and previous-month cash |
# MAGIC | cash_change_pct | DECIMAL | Percentage change in cash received compared with the previous month |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Monthly repayment trend analysis.
# MAGIC - Cash collection monitoring.
# MAGIC - Month-over-month repayment comparison.
# MAGIC - Repayment performance reporting.
# MAGIC - Identification of changes in monthly cash receipts.
# MAGIC
# MAGIC **Important Business Rule:**
# MAGIC
# MAGIC The monthly summary includes repayment attempts with a valid payment date. In the current dataset, all 94 failed repayment attempts have NULL payment dates.
# MAGIC
# MAGIC Consequently, the monthly summary contains only the 1,150 dated successful attempts. Its monthly success rate must not be interpreted as the overall portfolio payment success rate, which is 92.44%.
# MAGIC
# MAGIC November 2026 is a partial reporting month in the current dataset.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 3.4 gold_collection_activity_summary
# MAGIC
# MAGIC **Schema:** `workspace.gold.gold_collection_activity_summary`
# MAGIC
# MAGIC **Grain:** One row per collection mode and collection status combination  
# MAGIC **Record Count:** 6
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | collection_mode | STRING | Collection communication channel, such as CALL, EMAIL or VISIT |
# MAGIC | collection_status | STRING | Collection activity status, such as PENDING or ESCALATED |
# MAGIC | total_activities | LONG | Total collection activities for the mode and status combination |
# MAGIC | distinct_loans | LONG | Number of distinct loans associated with the activities |
# MAGIC | pending_activities | LONG | Number of pending collection activities |
# MAGIC | escalated_activities | LONG | Number of escalated collection activities |
# MAGIC | total_recovery_amount | DECIMAL | Total recovery amount recorded for the combination |
# MAGIC | as_of_date | DATE | Reporting date of the collection summary |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold aggregate was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Collection channel performance analysis.
# MAGIC - Pending versus escalated activity monitoring.
# MAGIC - Collection workload distribution.
# MAGIC - Loan coverage analysis by collection channel.
# MAGIC - Operational collection reporting.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 3.5 gold_collection_risk_summary
# MAGIC
# MAGIC **Schema:** `workspace.gold.gold_collection_risk_summary`
# MAGIC
# MAGIC **Grain:** One row per loan delinquency status and delinquency bucket combination  
# MAGIC **Record Count:** 4
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | loan_delinquency_status | STRING | Overall loan delinquency classification |
# MAGIC | loan_delinquency_bucket | STRING | DPD-based loan delinquency category |
# MAGIC | total_activities | LONG | Total collection activities associated with the risk group |
# MAGIC | distinct_loans | LONG | Number of distinct loans represented in the risk group |
# MAGIC | pending_activities | LONG | Number of pending collection activities |
# MAGIC | escalated_activities | LONG | Number of escalated collection activities |
# MAGIC | total_recovery_amount | DECIMAL | Total recovery amount recorded for the risk group |
# MAGIC | maximum_loan_dpd | INT | Maximum loan-level DPD within the risk group |
# MAGIC | as_of_date | DATE | Reporting date used for risk classification |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the Gold aggregate was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Collection activity analysis by delinquency severity.
# MAGIC - Identification of collection workload concentration.
# MAGIC - Pending and escalated follow-up monitoring across risk groups.
# MAGIC - Prioritisation of collection operations.
# MAGIC - Analysis of collection activity against loan delinquency.
# MAGIC
# MAGIC **Important Business Rule:**
# MAGIC
# MAGIC This table groups collection activities using the delinquency classification of their associated loans. It is an operational summary and does not represent cash recovery.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 3.6 Aggregate Table Summary
# MAGIC
# MAGIC | Aggregate Table | Grain | Records | Business Focus |
# MAGIC |---|---|---:|---|
# MAGIC | gold_portfolio_summary | One portfolio snapshot | 1 | Overall portfolio KPIs |
# MAGIC | gold_delinquency_summary | One row per EMI DPD bucket | 4 | Delinquency exposure |
# MAGIC | gold_monthly_repayment_summary | One row per month | 13 | Monthly repayment trends |
# MAGIC | gold_collection_activity_summary | Collection mode and status | 6 | Collection operations |
# MAGIC | gold_collection_risk_summary | Loan risk status and bucket | 4 | Risk-based collection monitoring |
# MAGIC
# MAGIC **Design Note:**
# MAGIC
# MAGIC Gold aggregate tables provide pre-calculated metrics for frequently used reporting requirements. Their aggregation grain must be understood before combining them with other tables to avoid double counting or incorrect totals.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # 4. Curated SQL Views
# MAGIC
# MAGIC Curated SQL views provide business-ready analytical datasets on top of the Gold layer.
# MAGIC
# MAGIC They encapsulate reusable business logic, calculations and classifications so that downstream users can consume consistent metrics without repeatedly writing complex SQL queries.
# MAGIC
# MAGIC All five views are created in the `workspace.gold` schema.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 4.1 vw_customer_360
# MAGIC
# MAGIC **Schema:** `workspace.gold.vw_customer_360`
# MAGIC
# MAGIC **Grain:** One row per customer  
# MAGIC **Validated Record Count:** 200  
# MAGIC **Primary Key:** `customer_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | customer_id | STRING | Unique customer identifier |
# MAGIC | customer_name | STRING | Customer's full name |
# MAGIC | employment_type | STRING | Customer's employment category |
# MAGIC | income_band | STRING | Categorised customer income segment |
# MAGIC | total_loans | LONG | Total number of loans associated with the customer |
# MAGIC | delinquent_loans | LONG | Number of delinquent loans associated with the customer |
# MAGIC | non_delinquent_loans | LONG | Number of non-delinquent loans |
# MAGIC | total_emi_outstanding | DOUBLE | Total outstanding EMI amount across the customer's loans |
# MAGIC | total_overdue_emis | LONG | Total number of overdue EMIs |
# MAGIC | customer_max_dpd | INT | Maximum DPD across the customer's loans |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts made by the customer |
# MAGIC | successful_attempts | LONG | Number of successful repayment attempts |
# MAGIC | failed_attempts | LONG | Number of failed repayment attempts |
# MAGIC | repayment_failure_rate_pct | DECIMAL | Percentage of failed repayment attempts |
# MAGIC | total_collection_activities | LONG | Total collection activities associated with the customer |
# MAGIC | pending_collection_activities | LONG | Number of pending collection activities |
# MAGIC | escalated_collection_activities | LONG | Number of escalated collection activities |
# MAGIC | total_collection_recovery | DECIMAL | Total recovery amount recorded for the customer |
# MAGIC | collection_coverage_status | STRING | Indicates whether collection activity has been recorded |
# MAGIC | customer_risk_category | STRING | Customer-level risk classification based on maximum DPD and loan availability |
# MAGIC | collection_priority | STRING | Project-defined customer collection priority |
# MAGIC | view_refreshed_at | TIMESTAMP | Timestamp when the view was queried or refreshed |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Customer 360 reporting.
# MAGIC - Customer-level delinquency analysis.
# MAGIC - Repayment behaviour monitoring.
# MAGIC - Customer risk segmentation.
# MAGIC - Collection coverage monitoring.
# MAGIC - Identification of high-priority customers.
# MAGIC
# MAGIC **Important Business Logic:**
# MAGIC
# MAGIC Customer metrics are independently aggregated before being joined to the customer dimension. This prevents duplication caused by joining multiple fact tables directly.
# MAGIC
# MAGIC Customers without loans are retained through the customer dimension as the driving population.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 4.2 vw_portfolio_kpis
# MAGIC
# MAGIC **Schema:** `workspace.gold.vw_portfolio_kpis`
# MAGIC
# MAGIC **Grain:** One row per portfolio reporting snapshot  
# MAGIC **Validated Record Count:** 1  
# MAGIC **Primary Key:** `as_of_date`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | as_of_date | DATE | Reporting date of the portfolio snapshot |
# MAGIC | total_customers | LONG | Total number of customers |
# MAGIC | total_loans | LONG | Total number of loan accounts |
# MAGIC | active_loans | LONG | Number of active loans |
# MAGIC | total_principal_disbursed | DECIMAL | Total principal amount disbursed |
# MAGIC | total_scheduled_emis | LONG | Total number of scheduled EMIs |
# MAGIC | total_scheduled_amount | DECIMAL | Total scheduled EMI amount |
# MAGIC | total_emi_paid | DECIMAL | Total successful EMI payments |
# MAGIC | total_emi_outstanding | DECIMAL | Total outstanding EMI amount |
# MAGIC | outstanding_emi_count | LONG | Number of EMIs with outstanding balances |
# MAGIC | overdue_emi_count | LONG | Number of overdue EMIs |
# MAGIC | total_overdue_emis | LONG | Total overdue EMI count in the portfolio |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts |
# MAGIC | successful_payment_attempts | LONG | Number of successful repayment attempts |
# MAGIC | failed_payment_attempts | LONG | Number of failed repayment attempts |
# MAGIC | total_cash_received | DECIMAL | Total cash received through successful repayments |
# MAGIC | payment_attempt_success_rate_pct | DOUBLE | Percentage of successful repayment attempts |
# MAGIC | delinquent_loans | LONG | Number of delinquent loans |
# MAGIC | non_delinquent_loans | LONG | Number of non-delinquent loans |
# MAGIC | portfolio_delinquency_rate_pct | DOUBLE | Percentage of loans classified as delinquent |
# MAGIC | total_collection_activities | LONG | Total collection activities |
# MAGIC | pending_activities | LONG | Total pending collection activities |
# MAGIC | escalated_activities | LONG | Total escalated collection activities |
# MAGIC | call_activities | LONG | Collection activities performed through calls |
# MAGIC | email_activities | LONG | Collection activities performed through emails |
# MAGIC | visit_activities | LONG | Collection activities performed through visits |
# MAGIC | total_collection_recovery | DECIMAL | Total recovery amount recorded through collections |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the underlying Gold aggregate was created |
# MAGIC | view_refreshed_at | TIMESTAMP | Timestamp when the view was queried or refreshed |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Executive portfolio dashboards.
# MAGIC - Overall lending performance monitoring.
# MAGIC - Portfolio delinquency tracking.
# MAGIC - Repayment and cash collection reporting.
# MAGIC - Collection operations monitoring.
# MAGIC - Snapshot-based KPI reporting.
# MAGIC
# MAGIC **Important Business Logic:**
# MAGIC
# MAGIC This view exposes the pre-calculated portfolio metrics from `gold_portfolio_summary`, preserving the underlying Gold metric definitions.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 4.3 vw_collection_priority
# MAGIC
# MAGIC **Schema:** `workspace.gold.vw_collection_priority`
# MAGIC
# MAGIC **Grain:** One row per customer requiring overdue review  
# MAGIC **Validated Record Count:** 99  
# MAGIC **Primary Key:** `customer_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | customer_id | STRING | Unique customer identifier |
# MAGIC | customer_name | STRING | Customer's full name |
# MAGIC | employment_type | STRING | Customer's employment category |
# MAGIC | income_band | STRING | Customer income segment |
# MAGIC | total_loans | LONG | Total number of loans associated with the customer |
# MAGIC | delinquent_loans | LONG | Number of delinquent loans |
# MAGIC | total_emi_outstanding | DOUBLE | Total outstanding EMI amount |
# MAGIC | total_overdue_emis | LONG | Number of overdue EMIs |
# MAGIC | customer_max_dpd | INT | Maximum DPD across the customer's loans |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts |
# MAGIC | successful_attempts | LONG | Number of successful repayment attempts |
# MAGIC | failed_attempts | LONG | Number of failed repayment attempts |
# MAGIC | repayment_failure_rate_pct | DECIMAL | Percentage of failed repayment attempts |
# MAGIC | total_collection_activities | LONG | Total collection activities |
# MAGIC | pending_collection_activities | LONG | Number of pending collection activities |
# MAGIC | escalated_collection_activities | LONG | Number of escalated collection activities |
# MAGIC | total_collection_recovery | DECIMAL | Total recorded collection recovery |
# MAGIC | collection_coverage_status | STRING | Indicates whether collection activity has been recorded |
# MAGIC | customer_risk_category | STRING | Customer-level risk classification |
# MAGIC | collection_priority | STRING | Assigned collection priority category |
# MAGIC | priority_rank | INT | Numeric ranking used to order the collection queue |
# MAGIC | collection_action_status | STRING | Operational status of collection follow-up |
# MAGIC | view_refreshed_at | TIMESTAMP | Timestamp when the view was queried or refreshed |
# MAGIC | queue_position | INT | Sequential position in the collection priority queue |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Collection team work queues.
# MAGIC - Customer follow-up prioritisation.
# MAGIC - Identification of high-risk overdue customers.
# MAGIC - Monitoring pending and escalated activities.
# MAGIC - Operational collection workload planning.
# MAGIC
# MAGIC **Important Business Logic:**
# MAGIC
# MAGIC The view includes customers with positive outstanding EMI balances and overdue EMIs.
# MAGIC
# MAGIC Priority categories are project-defined rules, not actual bank-approved collection SLAs.
# MAGIC
# MAGIC The queue is ordered using priority rank, maximum DPD, outstanding exposure and customer identifier.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 4.4 vw_loan_risk_profile
# MAGIC
# MAGIC **Schema:** `workspace.gold.vw_loan_risk_profile`
# MAGIC
# MAGIC **Grain:** One row per loan account  
# MAGIC **Validated Record Count:** 180  
# MAGIC **Primary Key:** `loan_id`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | loan_id | STRING | Unique loan account identifier |
# MAGIC | application_id | STRING | Associated loan application identifier |
# MAGIC | customer_id | STRING | Customer associated with the loan |
# MAGIC | customer_name | STRING | Borrower's full name |
# MAGIC | city | STRING | Customer's residential city |
# MAGIC | employment_type | STRING | Customer's employment category |
# MAGIC | annual_income | DECIMAL | Customer's annual income |
# MAGIC | income_band | STRING | Categorised customer income segment |
# MAGIC | loan_type | STRING | Loan product category |
# MAGIC | loan_status | STRING | Loan account status |
# MAGIC | principal_amount | DECIMAL | Principal amount associated with the loan |
# MAGIC | requested_amount | DECIMAL | Amount requested by the applicant |
# MAGIC | approved_amount | DECIMAL | Amount approved by the lender |
# MAGIC | interest_rate | DECIMAL | Contractual interest rate |
# MAGIC | tenure_months | INT | Contractual loan tenure in months |
# MAGIC | application_date | DATE | Date of loan application |
# MAGIC | disbursement_date | DATE | Date of loan disbursement |
# MAGIC | maturity_date | DATE | Contractual loan maturity date |
# MAGIC | loan_age_months | INT | Loan age in months |
# MAGIC | total_scheduled_emis | LONG | Total number of scheduled EMIs |
# MAGIC | total_scheduled_amount | DOUBLE | Total scheduled EMI amount |
# MAGIC | total_emi_paid | DOUBLE | Total successful EMI payments |
# MAGIC | total_emi_outstanding | DOUBLE | Total outstanding EMI amount |
# MAGIC | outstanding_emi_count | LONG | Number of EMIs with outstanding balances |
# MAGIC | overdue_emi_count | LONG | Number of overdue EMIs |
# MAGIC | max_dpd | INT | Maximum DPD across the loan's overdue EMIs |
# MAGIC | loan_delinquency_status | STRING | Overall loan delinquency classification |
# MAGIC | loan_delinquency_bucket | STRING | DPD-based loan delinquency category |
# MAGIC | risk_severity | STRING | Risk severity classification derived from maximum DPD |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts |
# MAGIC | successful_payment_attempts | LONG | Number of successful repayment attempts |
# MAGIC | failed_payment_attempts | LONG | Number of failed repayment attempts |
# MAGIC | total_successful_cash_received | DOUBLE | Total cash received through successful repayments |
# MAGIC | repayment_failure_rate_pct | DECIMAL | Percentage of failed repayment attempts |
# MAGIC | total_collection_activities | LONG | Total collection activities |
# MAGIC | pending_collection_activities | LONG | Number of pending collection activities |
# MAGIC | escalated_collection_activities | LONG | Number of escalated collection activities |
# MAGIC | total_collection_recovery | DOUBLE | Total recovery amount recorded |
# MAGIC | collection_action_status | STRING | Operational status of collection follow-up |
# MAGIC | as_of_date | DATE | Reporting date of the loan risk snapshot |
# MAGIC | gold_created_at | TIMESTAMP | Timestamp when the underlying Gold record was created |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Loan-level risk analysis.
# MAGIC - Delinquency severity monitoring.
# MAGIC - Loan exposure analysis.
# MAGIC - Repayment performance assessment.
# MAGIC - Customer and loan segmentation.
# MAGIC - Collection follow-up monitoring.
# MAGIC
# MAGIC **Important Business Logic:**
# MAGIC
# MAGIC Risk severity is derived from maximum DPD:
# MAGIC
# MAGIC - CRITICAL: DPD greater than 90.
# MAGIC - HIGH: DPD greater than 60 and up to 90.
# MAGIC - MEDIUM: DPD greater than 30 and up to 60.
# MAGIC - LOW: DPD greater than 0 and up to 30.
# MAGIC - CURRENT: DPD equal to zero.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 4.5 vw_repayment_performance
# MAGIC
# MAGIC **Schema:** `workspace.gold.vw_repayment_performance`
# MAGIC
# MAGIC **Grain:** One row per loan type  
# MAGIC **Validated Record Count:** 3  
# MAGIC **Primary Key:** `loan_type`
# MAGIC
# MAGIC | Column Name | Data Type | Business Definition |
# MAGIC |---|---|---|
# MAGIC | loan_type | STRING | Loan product category |
# MAGIC | total_payment_attempts | LONG | Total repayment attempts for the loan type |
# MAGIC | successful_payment_attempts | LONG | Number of successful repayment attempts |
# MAGIC | failed_payment_attempts | LONG | Number of failed repayment attempts |
# MAGIC | total_cash_received | DECIMAL | Total cash received through successful repayments |
# MAGIC | payment_attempt_success_rate_pct | DECIMAL | Percentage of successful repayment attempts |
# MAGIC | payment_failure_rate_pct | DECIMAL | Percentage of failed repayment attempts |
# MAGIC | dated_payment_attempts | LONG | Number of repayment attempts with a valid payment date |
# MAGIC | undated_payment_attempts | LONG | Number of repayment attempts without a payment date |
# MAGIC | view_refreshed_at | TIMESTAMP | Timestamp when the view was queried or refreshed |
# MAGIC
# MAGIC **Business Usage:**
# MAGIC - Repayment performance comparison by loan type.
# MAGIC - Loan product-level payment success analysis.
# MAGIC - Failed repayment monitoring.
# MAGIC - Cash received comparison across loan products.
# MAGIC - Repayment behaviour segmentation.
# MAGIC
# MAGIC **Important Business Logic:**
# MAGIC
# MAGIC All repayment attempts, including undated failed attempts, are included in the overall success and failure rate calculations.
# MAGIC
# MAGIC The monthly repayment trend is maintained separately in `gold_monthly_repayment_summary` to avoid joining different aggregation grains and multiplying records.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 4.6 Curated View Summary
# MAGIC
# MAGIC | Curated View | Grain | Records | Primary Business Purpose |
# MAGIC |---|---|---:|---|
# MAGIC | vw_customer_360 | One row per customer | 200 | Customer-level portfolio overview |
# MAGIC | vw_portfolio_kpis | One row per reporting snapshot | 1 | Portfolio KPI reporting |
# MAGIC | vw_collection_priority | One row per customer requiring overdue review | 99 | Collection prioritisation |
# MAGIC | vw_loan_risk_profile | One row per loan | 180 | Loan-level risk analysis |
# MAGIC | vw_repayment_performance | One row per loan type | 3 | Repayment performance analysis |
# MAGIC
# MAGIC **Design Note:**
# MAGIC
# MAGIC Curated views provide a reusable interface between the Gold data model and downstream reporting consumers.
# MAGIC
# MAGIC They centralise business logic, improve consistency and reduce repeated SQL development across analytical use cases.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # 5. Data Lineage, Validation and Reconciliation
# MAGIC
# MAGIC This section documents the end-to-end movement of data through LoanGuard, the quality controls applied at each layer, reconciliation results and known limitations of the current implementation.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.1 End-to-End Data Lineage
# MAGIC
# MAGIC LoanGuard follows a Medallion Architecture with Bronze, Silver and Gold layers, followed by curated SQL views.
# MAGIC
# MAGIC | Layer | Schema / Location | Purpose |
# MAGIC |---|---|---|
# MAGIC | Source | `workspace.default.loanguard_source` | Stores generated source CSV files |
# MAGIC | Bronze | `workspace.bronze` | Raw ingestion and batch-level traceability |
# MAGIC | Silver | `workspace.silver` | Cleaned, standardised and validated records |
# MAGIC | Gold | `workspace.gold` | Dimensional model, fact tables and aggregate metrics |
# MAGIC | Curated Analytics | `workspace.gold` | Business-ready SQL views |
# MAGIC | Audit | `workspace.audit` | Ingestion audit records |
# MAGIC
# MAGIC ### Data Flow
# MAGIC
# MAGIC 1. Synthetic source data is generated for six lending entities.
# MAGIC 2. Source CSV files are written to the Unity Catalog Volume landing directory.
# MAGIC 3. Bronze ingestion loads the source files into managed Bronze tables.
# MAGIC 4. Ingestion metadata and batch information are recorded in the audit layer.
# MAGIC 5. Silver transformations standardise data types, validate records and enforce business relationships.
# MAGIC 6. Gold engineering creates dimensions, facts and aggregate reporting tables.
# MAGIC 7. Curated SQL views expose reusable business-ready datasets.
# MAGIC 8. Validation notebooks verify data quality, relationships and financial reconciliation.
# MAGIC
# MAGIC ### Source-to-Target Entity Mapping
# MAGIC
# MAGIC | Source Entity | Bronze Table | Silver Table | Gold Output |
# MAGIC |---|---|---|---|
# MAGIC | Customers | bronze_customers | silver_customers | dim_customer |
# MAGIC | Loan Applications | bronze_loan_applications | silver_loan_applications | dim_loan |
# MAGIC | Loan Accounts | bronze_loan_accounts | silver_loan_accounts | dim_loan, fact_loan_performance |
# MAGIC | EMI Schedule | bronze_emi_schedule | silver_emi_schedule | dim_date, fact_emi_delinquency |
# MAGIC | Loan Repayments | bronze_loan_repayments | silver_loan_repayments | fact_repayment, fact_emi_delinquency |
# MAGIC | Collections | bronze_collections | silver_collections | fact_collection_activity |
# MAGIC
# MAGIC Additional Gold aggregate tables are derived from the dimensions and fact tables.
# MAGIC
# MAGIC **Note:** This mapping represents the primary analytical lineage. Gold outputs may combine multiple Silver entities and Gold tables rather than following a strict one-source-to-one-target relationship.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.2 Source Snapshot and Batch Information
# MAGIC
# MAGIC | Attribute | Value |
# MAGIC |---|---|
# MAGIC | Project | LoanGuard |
# MAGIC | Source Type | Synthetic lending data |
# MAGIC | Reporting Date | 2026-11-02 |
# MAGIC | Authoritative Ingestion Batch | 20261104_055641 |
# MAGIC | Source Entities | 6 |
# MAGIC | Total Source Records | 3,222 |
# MAGIC
# MAGIC ### Source Record Counts
# MAGIC
# MAGIC | Source Entity | Record Count |
# MAGIC |---|---:|
# MAGIC | Customers | 200 |
# MAGIC | Loan Applications | 260 |
# MAGIC | Loan Accounts | 180 |
# MAGIC | EMI Schedule | 1,080 |
# MAGIC | Loan Repayments | 1,244 |
# MAGIC | Collections | 258 |
# MAGIC | **Total** | **3,222** |
# MAGIC
# MAGIC The same authoritative ingestion batch was used to rebuild and validate the Silver layer.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.3 Data Quality Controls
# MAGIC
# MAGIC Data quality checks were implemented across the Bronze, Silver and Gold layers.
# MAGIC
# MAGIC | Quality Dimension | Validation Performed |
# MAGIC |---|---|
# MAGIC | Completeness | Checks for missing mandatory identifiers and required attributes |
# MAGIC | Uniqueness | Primary key and duplicate record validation |
# MAGIC | Referential Integrity | Foreign key validation across related entities |
# MAGIC | Validity | Data type, status, date and business-rule validation |
# MAGIC | Financial Accuracy | Reconciliation of payments, outstanding amounts and scheduled EMIs |
# MAGIC | Chronology | Validation of application, disbursement and related transaction dates |
# MAGIC | Batch Consistency | Verification that Silver records belong to the authoritative ingestion batch |
# MAGIC | Reporting Consistency | Verification of reporting dates across snapshot-based Gold tables |
# MAGIC
# MAGIC ### Silver Layer Validation
# MAGIC
# MAGIC All six Silver tables passed their final reconciliation checks.
# MAGIC
# MAGIC | Silver Table | Expected Rows | Actual Rows | Invalid Records |
# MAGIC |---|---:|---:|---:|
# MAGIC | silver_customers | 200 | 200 | 0 |
# MAGIC | silver_loan_applications | 260 | 260 | 0 |
# MAGIC | silver_loan_accounts | 180 | 180 | 0 |
# MAGIC | silver_emi_schedule | 1,080 | 1,080 | 0 |
# MAGIC | silver_loan_repayments | 1,244 | 1,244 | 0 |
# MAGIC | silver_collections | 258 | 258 | 0 |
# MAGIC | **Total** | **3,222** | **3,222** | **0** |
# MAGIC
# MAGIC **Result:** Full Silver Layer Reconciliation Passed.
# MAGIC
# MAGIC ### Gold Layer Validation
# MAGIC
# MAGIC The Gold validation notebook performed checks covering:
# MAGIC
# MAGIC - Gold table inventory.
# MAGIC - Primary key uniqueness and null checks.
# MAGIC - Foreign key relationships.
# MAGIC - Financial reconciliation.
# MAGIC - Reporting-date consistency.
# MAGIC - Available batch lineage.
# MAGIC
# MAGIC | Validation Category | Checks Passed | Failed |
# MAGIC |---|---:|---:|
# MAGIC | Gold Table Inventory | 12 | 0 |
# MAGIC | Primary Key Validation | 7 | 0 |
# MAGIC | Foreign Key Validation | 9 | 0 |
# MAGIC | Financial Reconciliation | 6 | 0 |
# MAGIC | Reporting Date Validation | 6 | 0 |
# MAGIC | Available Batch Lineage | 1 | 0 |
# MAGIC | **Total** | **41** | **0** |
# MAGIC
# MAGIC **Result:** GOLD QUALITY GATE PASSED.
# MAGIC
# MAGIC ### Curated Analytics Validation
# MAGIC
# MAGIC All five curated SQL views were validated for existence, grain, uniqueness, financial consistency, operational metrics and business rules.
# MAGIC
# MAGIC | Validation Module | Checks Passed |
# MAGIC |---|---:|
# MAGIC | View Inventory | 5 |
# MAGIC | Grain and Uniqueness | 5 |
# MAGIC | Financial Reconciliation | 4 |
# MAGIC | Operational Metric Reconciliation | 7 |
# MAGIC | Business Rule Validation | 3 |
# MAGIC | Reporting Date Validation | 2 |
# MAGIC | **Total** | **26** |
# MAGIC
# MAGIC **Result:** All 26 Curated Analytics validation checks passed.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.4 Financial Reconciliation
# MAGIC
# MAGIC Financial reconciliation ensures that key metrics remain consistent across the Gold fact tables, aggregate tables and curated views.
# MAGIC
# MAGIC | Metric | Reconciled Value | Result |
# MAGIC |---|---:|---|
# MAGIC | Successful Cash Received | ₹45,889,347.72 | PASSED |
# MAGIC | Total EMI Paid | ₹45,889,347.72 | PASSED |
# MAGIC | Total EMI Outstanding | ₹6,321,761.52 | PASSED |
# MAGIC | Scheduled EMI Count | 1,080 | PASSED |
# MAGIC | Total Repayment Attempts | 1,244 | PASSED |
# MAGIC | Successful Repayment Attempts | 1,150 | PASSED |
# MAGIC | Failed Repayment Attempts | 94 | PASSED |
# MAGIC
# MAGIC Floating-point comparisons between loan-level and portfolio-level aggregates were validated using a tolerance of ₹0.01 to account for minor precision differences.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.5 Lineage and Audit Metadata
# MAGIC
# MAGIC The pipeline retains metadata to support ingestion traceability and processing auditability.
# MAGIC
# MAGIC | Metadata Field | Purpose |
# MAGIC |---|---|
# MAGIC | _source_file | Identifies the original source file |
# MAGIC | _ingested_at | Records when a source record was ingested |
# MAGIC | _batch_id | Identifies the ingestion batch |
# MAGIC | _silver_processed_at | Records when a record was processed in Silver |
# MAGIC | gold_created_at | Records when a Gold record was created |
# MAGIC | as_of_date | Identifies the reporting snapshot date |
# MAGIC
# MAGIC The Bronze ingestion audit table is maintained at:
# MAGIC
# MAGIC `workspace.audit.bronze_ingestion_audit`
# MAGIC
# MAGIC The authoritative ingestion batch used for the current implementation is:
# MAGIC
# MAGIC `20261104_055641`
# MAGIC
# MAGIC **Lineage Limitation:**
# MAGIC
# MAGIC The `_batch_id` field is retained in `fact_emi_delinquency`, but it is not consistently exposed across all Gold tables. The current lineage implementation therefore provides partial Gold-level batch traceability rather than complete end-to-end lineage for every Gold object.
# MAGIC
# MAGIC The `gold_created_at` timestamp records Gold creation time; it does not independently identify the source ingestion batch.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.6 Known Limitations and Assumptions
# MAGIC
# MAGIC The following limitations should be considered when interpreting LoanGuard's current analytical outputs.
# MAGIC
# MAGIC ### 1. Synthetic Dataset
# MAGIC
# MAGIC All source records are synthetically generated for project development and demonstration.
# MAGIC
# MAGIC The portfolio metrics should not be interpreted as actual bank performance or customer behaviour.
# MAGIC
# MAGIC ### 2. Limited EMI Schedule Horizon
# MAGIC
# MAGIC Each loan currently contains six scheduled EMI records, even though contractual loan tenures may be longer.
# MAGIC
# MAGIC Consequently, EMI outstanding represents exposure across the available six-installment sample horizon and should not be interpreted as the complete contractual loan balance.
# MAGIC
# MAGIC ### 3. Undated Failed Repayment Attempts
# MAGIC
# MAGIC The dataset contains 94 failed repayment attempts with NULL payment dates.
# MAGIC
# MAGIC These attempts are included in overall repayment performance calculations but are excluded from date-based monthly repayment trends.
# MAGIC
# MAGIC ### 4. Partial Reporting Month
# MAGIC
# MAGIC November 2026 contains only partial-month repayment activity.
# MAGIC
# MAGIC Month-over-month comparisons involving November should therefore be interpreted cautiously.
# MAGIC
# MAGIC ### 5. Collection Recovery Amount
# MAGIC
# MAGIC Collection activities currently have zero recorded recovery amounts.
# MAGIC
# MAGIC Collection metrics represent operational follow-up activity and must not be interpreted as cash received.
# MAGIC
# MAGIC ### 6. Project-Defined Collection Prioritisation
# MAGIC
# MAGIC Customer risk categories and collection priority rules are defined for this project.
# MAGIC
# MAGIC They are analytical demonstration rules and are not equivalent to actual bank-approved collection policies or regulatory risk models.
# MAGIC
# MAGIC ### 7. Gold Batch Lineage
# MAGIC
# MAGIC Batch identifiers are not consistently propagated to all Gold tables.
# MAGIC
# MAGIC A future enhancement should establish consistent source-to-target batch lineage across every Gold object.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.7 Future Engineering Enhancements
# MAGIC
# MAGIC The following improvements can extend LoanGuard towards a more production-oriented data engineering implementation.
# MAGIC
# MAGIC | Area | Proposed Enhancement |
# MAGIC |---|---|
# MAGIC | Data Ingestion | Incremental ingestion and reliable file processing |
# MAGIC | Data Quality | Persistent data quality results and quarantine handling |
# MAGIC | Data Lineage | Consistent batch and source lineage across all layers |
# MAGIC | Pipeline Orchestration | Automated execution and dependency management |
# MAGIC | Historical Reporting | Snapshot history and trend analysis across reporting dates |
# MAGIC | Data Modelling | Full contractual EMI schedules and richer loan lifecycle data |
# MAGIC | Analytics | Expanded risk and collection performance metrics |
# MAGIC | Visualisation | Interactive portfolio and delinquency dashboards |
# MAGIC | Predictive Analytics | Delinquency prediction and early-warning indicators |
# MAGIC | Production Readiness | Monitoring, alerting, access controls and recovery procedures |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5.8 Data Dictionary Completion Summary
# MAGIC
# MAGIC LoanGuard's documented analytical model contains:
# MAGIC
# MAGIC | Object Category | Object Count |
# MAGIC |---|---:|
# MAGIC | Gold Dimension Tables | 3 |
# MAGIC | Gold Fact Tables | 4 |
# MAGIC | Gold Aggregate Tables | 5 |
# MAGIC | Curated SQL Views | 5 |
# MAGIC | **Total Documented Objects** | **17** |
# MAGIC
# MAGIC ### Final Project Snapshot
# MAGIC
# MAGIC - 3,222 source records across six lending entities.
# MAGIC - Six validated Silver tables.
# MAGIC - Twelve persisted Gold tables.
# MAGIC - Five curated SQL views.
# MAGIC - 41 successful Gold quality checks.
# MAGIC - 26 successful Curated Analytics validation checks.
# MAGIC - Financial reconciliation completed.
# MAGIC - Reporting and data limitations documented.
# MAGIC
# MAGIC **Documentation Status:** Completed.
# MAGIC
# MAGIC **Overall Outcome:**
# MAGIC
# MAGIC LoanGuard demonstrates an end-to-end lending data engineering workflow using Databricks, PySpark, SQL and Unity Catalog. The implementation covers ingestion, transformation, dimensional modelling, analytical aggregation, validation, reconciliation and business-facing data consumption.
# MAGIC

# COMMAND ----------

