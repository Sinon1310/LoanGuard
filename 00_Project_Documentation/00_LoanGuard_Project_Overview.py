# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # LoanGuard
# MAGIC ## Lending Portfolio Risk & Delinquency Monitoring Platform
# MAGIC
# MAGIC **Project Category:** Banking & Financial Services — Data Engineering & Analytics  
# MAGIC **Platform:** Databricks | Unity Catalog | PySpark | Spark SQL  
# MAGIC **Architecture:** Medallion Architecture (Bronze → Silver → Gold)  
# MAGIC **Reporting Snapshot:** 02 November 2026  
# MAGIC **Data Classification:** Synthetic / Demonstration Dataset  
# MAGIC **Project Status:** Core data engineering and curated analytics implemented
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 1. Executive Overview
# MAGIC
# MAGIC LoanGuard is an end-to-end data engineering and analytics solution designed to demonstrate how lending institutions can consolidate loan, repayment, EMI and collection data into a structured analytical platform.
# MAGIC
# MAGIC The platform transforms multiple operational data sources into trusted, analytics-ready datasets using Databricks and a Medallion Architecture.
# MAGIC
# MAGIC It enables portfolio-level monitoring, loan delinquency analysis, repayment performance measurement and collection prioritisation through curated analytical datasets and SQL views.
# MAGIC
# MAGIC The project demonstrates practical data engineering capabilities across ingestion, transformation, dimensional modelling, data quality, financial reconciliation and business-facing analytics.
# MAGIC
# MAGIC ## 2. Business Problem
# MAGIC
# MAGIC Lending institutions work with multiple interconnected datasets covering:
# MAGIC
# MAGIC - Customer information
# MAGIC - Loan applications and disbursements
# MAGIC - Scheduled EMI obligations
# MAGIC - Repayment transactions
# MAGIC - Collection and follow-up activities
# MAGIC
# MAGIC When these datasets are analysed independently, it becomes difficult to establish a consistent view of portfolio performance and borrower repayment behaviour.
# MAGIC
# MAGIC LoanGuard addresses this analytical challenge by integrating these entities into a unified data platform.
# MAGIC
# MAGIC ## 3. Project Objectives
# MAGIC
# MAGIC 1. Build a structured ingestion pipeline for multiple lending-related datasets.
# MAGIC 2. Implement Bronze, Silver and Gold data layers.
# MAGIC 3. Apply data cleansing, standardisation and relational integrity checks.
# MAGIC 4. Develop dimensional and fact-based analytical models.
# MAGIC 5. Calculate EMI outstanding amounts and days past due (DPD).
# MAGIC 6. Analyse repayment performance and collection activities.
# MAGIC 7. Develop reusable SQL views for portfolio monitoring and risk prioritisation.
# MAGIC 8. Implement validation and financial reconciliation controls.
# MAGIC
# MAGIC ## 4. Project Scope
# MAGIC
# MAGIC **Included**
# MAGIC
# MAGIC - Six interconnected synthetic source entities.
# MAGIC - Batch-oriented Bronze ingestion.
# MAGIC - Silver data standardisation and validation.
# MAGIC - Gold dimensional modelling and analytical aggregations.
# MAGIC - Portfolio, delinquency, repayment and collection analytics.
# MAGIC - Curated SQL views and quality validation.
# MAGIC
# MAGIC **Not yet implemented**
# MAGIC
# MAGIC - Production source-system connectivity.
# MAGIC - Automated job orchestration and scheduling.
# MAGIC - Production monitoring and alerting.
# MAGIC - Historical snapshot management.
# MAGIC - Predictive credit-risk modelling.
# MAGIC - Production business dashboards.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Important:** All records and portfolio metrics in this demonstration are synthetic. They do not represent actual customer accounts or a real financial institution's portfolio.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### 5.1 End-to-End Data Flow
# MAGIC
# MAGIC The LoanGuard platform follows this processing sequence:
# MAGIC
# MAGIC **1. SOURCE DATA**
# MAGIC
# MAGIC Six synthetic CSV datasets:
# MAGIC - Customers
# MAGIC - Loan Applications
# MAGIC - Loan Accounts
# MAGIC - EMI Schedule
# MAGIC - Loan Repayments
# MAGIC - Collections
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC **2. LANDING ZONE**
# MAGIC
# MAGIC `workspace.default.loanguard_source`
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC **3. BRONZE LAYER**
# MAGIC
# MAGIC `workspace.bronze`
# MAGIC
# MAGIC Raw ingestion of source records with batch metadata and ingestion audit tracking.
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC **4. SILVER LAYER**
# MAGIC
# MAGIC `workspace.silver`
# MAGIC
# MAGIC Data cleansing, standardisation, type conversion, relationship validation and quality checks.
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC **5. GOLD LAYER**
# MAGIC
# MAGIC `workspace.gold`
# MAGIC
# MAGIC Business-oriented dimensional and analytical modelling:
# MAGIC
# MAGIC - 3 Dimension Tables
# MAGIC - 4 Fact Tables
# MAGIC - 5 Aggregate Tables
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC **6. CURATED ANALYTICS**
# MAGIC
# MAGIC Five reusable SQL views:
# MAGIC
# MAGIC - Customer 360
# MAGIC - Portfolio KPIs
# MAGIC - Collection Priority
# MAGIC - Loan Risk Profile
# MAGIC - Repayment Performance
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC **7. BUSINESS CONSUMPTION**
# MAGIC
# MAGIC - Portfolio performance monitoring
# MAGIC - EMI delinquency analysis
# MAGIC - Repayment performance analysis
# MAGIC - Customer and loan risk assessment
# MAGIC - Collection prioritisation
# MAGIC
# MAGIC **Supporting controls:** Bronze ingestion audit, data quality validation and financial reconciliation operate across the pipeline.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 6. Source Data Inventory
# MAGIC
# MAGIC LoanGuard uses six interconnected synthetic source datasets representing the core operational entities of a retail lending environment.
# MAGIC
# MAGIC ### 6.1 Source Entities
# MAGIC
# MAGIC | Source Entity | Description | Records |
# MAGIC |---|---|---:|
# MAGIC | Customers | Customer profile and demographic information | 200 |
# MAGIC | Loan Applications | Loan application and approval details | 260 |
# MAGIC | Loan Accounts | Approved and disbursed loan accounts | 180 |
# MAGIC | EMI Schedule | Scheduled instalment obligations | 1,080 |
# MAGIC | Loan Repayments | Successful and failed repayment attempts | 1,244 |
# MAGIC | Collections | Collection follow-up activities | 258 |
# MAGIC | **Total** | **Six source entities** | **3,222** |
# MAGIC
# MAGIC ### 6.2 Entity Relationships
# MAGIC
# MAGIC The source datasets represent the following business relationships:
# MAGIC
# MAGIC - A customer can submit multiple loan applications.
# MAGIC - An approved application can result in a loan account.
# MAGIC - A loan account can have multiple scheduled EMIs.
# MAGIC - An EMI can have multiple repayment attempts.
# MAGIC - A loan account can have multiple collection activities.
# MAGIC
# MAGIC These relationships form the foundation for the Silver transformations and Gold analytical model.
# MAGIC
# MAGIC ### 6.3 Source Data Snapshot
# MAGIC
# MAGIC | Attribute | Value |
# MAGIC |---|---|
# MAGIC | Source format | CSV |
# MAGIC | Source location | `workspace.default.loanguard_source` |
# MAGIC | Landing directory | `/Volumes/workspace/default/loanguard_source/landing/` |
# MAGIC | Reporting date | 2026-11-02 |
# MAGIC | Bronze batch ID | `20261104_055641` |
# MAGIC | Dataset classification | Synthetic demonstration data |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 7. Gold Data Model
# MAGIC
# MAGIC The Gold layer provides a structured analytical model designed to support portfolio reporting, repayment analysis, delinquency monitoring and collection operations.
# MAGIC
# MAGIC It consists of three dimensions, four fact tables and five aggregate tables.
# MAGIC
# MAGIC ### 7.1 Dimension Tables
# MAGIC
# MAGIC | Dimension | Grain | Purpose |
# MAGIC |---|---|---|
# MAGIC | `dim_customer` | One row per customer | Customer profile, employment, income and segmentation |
# MAGIC | `dim_loan` | One row per loan account | Loan attributes, customer details and contractual information |
# MAGIC | `dim_date` | One row per calendar date | Calendar attributes for time-based analysis |
# MAGIC
# MAGIC ### 7.2 Fact Tables
# MAGIC
# MAGIC | Fact Table | Grain | Purpose |
# MAGIC |---|---|---|
# MAGIC | `fact_repayment` | One row per repayment attempt | Successful and failed payment activity |
# MAGIC | `fact_emi_delinquency` | One row per scheduled EMI | Payment allocation, outstanding amount and DPD |
# MAGIC | `fact_collection_activity` | One row per collection activity | Follow-up channel, status and recovery information |
# MAGIC | `fact_loan_performance` | One row per loan account | Consolidated loan-level performance snapshot |
# MAGIC
# MAGIC ### 7.3 Aggregate Tables
# MAGIC
# MAGIC | Aggregate Table | Analytical Purpose |
# MAGIC |---|---|
# MAGIC | `gold_portfolio_summary` | Overall lending portfolio KPIs |
# MAGIC | `gold_delinquency_summary` | Outstanding exposure by DPD bucket |
# MAGIC | `gold_monthly_repayment_summary` | Monthly repayment activity and cash trends |
# MAGIC | `gold_collection_activity_summary` | Collection activity by channel and status |
# MAGIC | `gold_collection_risk_summary` | Collection activity segmented by loan delinquency risk |
# MAGIC
# MAGIC ### 7.4 Model Design Considerations
# MAGIC
# MAGIC The Gold model follows several important analytical design principles:
# MAGIC
# MAGIC **Fact table grain**
# MAGIC
# MAGIC Each fact table has a clearly defined business grain. Repayment attempts, scheduled EMIs, collection activities and loan-level performance are maintained separately.
# MAGIC
# MAGIC **Dimension-based analysis**
# MAGIC
# MAGIC Customer, loan and date dimensions provide reusable descriptive attributes for analytical queries.
# MAGIC
# MAGIC **Controlled fact aggregation**
# MAGIC
# MAGIC Repayment, EMI and collection metrics are aggregated independently before being combined at the loan level. This prevents fact-to-fact join fanout and inflated financial measures.
# MAGIC
# MAGIC **Snapshot-based delinquency**
# MAGIC
# MAGIC Delinquency metrics are calculated against the reporting date of 2 November 2026.
# MAGIC
# MAGIC **Financial consistency**
# MAGIC
# MAGIC Successful repayments are used for cash received and EMI settlement calculations. Failed attempts are retained for operational analysis but do not contribute to cash received.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 8. Curated SQL Consumption Layer
# MAGIC
# MAGIC Five reusable SQL views are developed over the Gold data model.
# MAGIC
# MAGIC | Curated View | Grain | Business Purpose |
# MAGIC |---|---|---|
# MAGIC | `vw_customer_360` | One row per customer | Consolidated customer-level financial and risk profile |
# MAGIC | `vw_portfolio_kpis` | One portfolio snapshot | Overall portfolio performance indicators |
# MAGIC | `vw_collection_priority` | One row per customer requiring overdue review | Prioritised collection review queue |
# MAGIC | `vw_loan_risk_profile` | One row per loan account | Loan-level delinquency and repayment assessment |
# MAGIC | `vw_repayment_performance` | One row per loan type | Repayment success, failure and cash performance |
# MAGIC
# MAGIC These views provide reusable business-facing interfaces over the underlying Gold tables.
# MAGIC
# MAGIC They separate analytical consumption logic from the physical fact and dimension structures.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 9. Technology Stack
# MAGIC
# MAGIC LoanGuard is implemented using the Databricks Lakehouse environment, combining distributed data processing, SQL analytics and governed data storage.
# MAGIC
# MAGIC ### 9.1 Core Technologies
# MAGIC
# MAGIC | Technology | Role in LoanGuard |
# MAGIC |---|---|
# MAGIC | Databricks | Unified environment for data engineering and analytics |
# MAGIC | Apache Spark | Distributed processing engine |
# MAGIC | PySpark | Data ingestion, transformation and analytical engineering |
# MAGIC | Spark SQL | SQL-based analysis, aggregation and curated views |
# MAGIC | Unity Catalog | Centralised data organisation and governance |
# MAGIC | Delta Lake | Managed table storage and transactional data management |
# MAGIC | Python | Source data generation and engineering logic |
# MAGIC | Markdown | Technical documentation and project handover |
# MAGIC
# MAGIC ### 9.2 Technology Responsibilities
# MAGIC
# MAGIC **Databricks Workspace**
# MAGIC
# MAGIC Hosts the project notebooks, engineering workflows, validation logic and documentation.
# MAGIC
# MAGIC **Apache Spark and PySpark**
# MAGIC
# MAGIC Used for:
# MAGIC - Reading and processing source datasets.
# MAGIC - Applying transformations across the Silver layer.
# MAGIC - Building Gold dimensions and fact tables.
# MAGIC - Aggregating repayment, EMI and collection metrics.
# MAGIC - Performing data quality and reconciliation checks.
# MAGIC
# MAGIC **Spark SQL**
# MAGIC
# MAGIC Used for:
# MAGIC - Exploratory business analysis.
# MAGIC - Window functions and analytical queries.
# MAGIC - Portfolio KPI calculations.
# MAGIC - Customer and loan risk segmentation.
# MAGIC - Creating reusable curated SQL views.
# MAGIC
# MAGIC **Unity Catalog**
# MAGIC
# MAGIC Organises project datasets into separate schemas:
# MAGIC
# MAGIC - `workspace.default`
# MAGIC - `workspace.bronze`
# MAGIC - `workspace.silver`
# MAGIC - `workspace.gold`
# MAGIC - `workspace.audit`
# MAGIC
# MAGIC **Delta Lake**
# MAGIC
# MAGIC Provides the managed table storage format used by the Databricks environment, supporting reliable table operations and transactional consistency.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 10. Engineering Implementation
# MAGIC
# MAGIC ### 10.1 Source Data Generation
# MAGIC
# MAGIC A Python-based source generation process creates six related synthetic datasets.
# MAGIC
# MAGIC The generator establishes entity relationships across customers, applications, loan accounts, EMI schedules, repayments and collection activities.
# MAGIC
# MAGIC The resulting CSV files are written to the Unity Catalog landing volume.
# MAGIC
# MAGIC ### 10.2 Bronze Ingestion
# MAGIC
# MAGIC The Bronze ingestion process:
# MAGIC
# MAGIC 1. Reads the source CSV files.
# MAGIC 2. Ingests records into six Bronze tables.
# MAGIC 3. Associates records with the ingestion batch.
# MAGIC 4. Captures ingestion metadata.
# MAGIC 5. Writes audit information to `workspace.audit.bronze_ingestion_audit`.
# MAGIC 6. Validates expected record counts.
# MAGIC
# MAGIC **Authoritative batch:** `20261104_055641`
# MAGIC
# MAGIC ### 10.3 Silver Transformation
# MAGIC
# MAGIC The Silver process transforms Bronze datasets into validated analytical source tables.
# MAGIC
# MAGIC Key implementation areas:
# MAGIC
# MAGIC - Data type standardisation.
# MAGIC - Null and invalid-value handling.
# MAGIC - Duplicate identifier checks.
# MAGIC - Foreign key and relationship validation.
# MAGIC - Financial and chronological consistency checks.
# MAGIC - Batch-level reconciliation.
# MAGIC - Persistence of validated Silver tables.
# MAGIC
# MAGIC All six Silver datasets were reconciled against the expected source counts.
# MAGIC
# MAGIC ### 10.4 Gold Engineering
# MAGIC
# MAGIC The Gold engineering process implements the analytical data model.
# MAGIC
# MAGIC **Dimensions**
# MAGIC - Customer
# MAGIC - Loan
# MAGIC - Date
# MAGIC
# MAGIC **Facts**
# MAGIC - Repayment
# MAGIC - EMI delinquency
# MAGIC - Collection activity
# MAGIC - Loan performance
# MAGIC
# MAGIC **Aggregate outputs**
# MAGIC - Portfolio summary
# MAGIC - Delinquency summary
# MAGIC - Monthly repayment summary
# MAGIC - Collection activity summary
# MAGIC - Collection risk summary
# MAGIC
# MAGIC Loan-level financial and operational metrics are independently aggregated before joining, preventing duplicate multiplication caused by fact-to-fact join fanout.
# MAGIC
# MAGIC ### 10.5 SQL Analytics
# MAGIC
# MAGIC The SQL analytics layer contains:
# MAGIC
# MAGIC - Exploratory business analysis.
# MAGIC - Customer-level risk segmentation.
# MAGIC - Portfolio KPI calculations.
# MAGIC - Delinquency analysis.
# MAGIC - Collection prioritisation.
# MAGIC - Repayment performance analysis.
# MAGIC - Five reusable curated SQL views.
# MAGIC
# MAGIC ### 10.6 Validation and Reconciliation
# MAGIC
# MAGIC Validation is performed at multiple stages.
# MAGIC
# MAGIC | Validation Area | Engineering Control |
# MAGIC |---|---|
# MAGIC | Bronze | Expected record counts and batch reconciliation |
# MAGIC | Silver | Record counts, duplicate checks and entity relationships |
# MAGIC | Gold | Primary keys, foreign keys and financial reconciliation |
# MAGIC | Curated SQL | View grain, uniqueness, business rules and metric reconciliation |
# MAGIC
# MAGIC The Gold quality gate completed with 41 successful checks and zero failures.
# MAGIC
# MAGIC The curated analytics validation completed with 26 successful checks and zero failures.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 11. Engineering Design Decisions
# MAGIC
# MAGIC | Design Decision | Rationale |
# MAGIC |---|---|
# MAGIC | Medallion architecture | Separates raw, standardised and analytical responsibilities |
# MAGIC | Dedicated fact tables | Preserves the individual business grains of repayment, EMI and collection events |
# MAGIC | Loan-level performance snapshot | Provides consolidated performance metrics at loan grain |
# MAGIC | Independent fact aggregation | Prevents join fanout and inflated financial values |
# MAGIC | Reporting-date-based DPD | Provides consistent delinquency calculations for a defined snapshot |
# MAGIC | Failed payment retention | Preserves failed attempts for operational analysis |
# MAGIC | Separate collection activity | Avoids treating follow-up activities as actual cash recovery |
# MAGIC | Curated SQL views | Provides reusable business-facing analytical interfaces |
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 12. Portfolio Performance and Business Insights
# MAGIC
# MAGIC This section presents the key analytical findings generated by the LoanGuard Gold data model for the reporting snapshot of 2 November 2026.
# MAGIC
# MAGIC All metrics are derived from synthetic demonstration data.
# MAGIC
# MAGIC ### 12.1 Portfolio Overview
# MAGIC
# MAGIC | Portfolio Metric | Value |
# MAGIC |---|---:|
# MAGIC | Total Customers | 200 |
# MAGIC | Total Loan Accounts | 180 |
# MAGIC | Active Loans | 180 |
# MAGIC | Principal Disbursed | ₹16,71,81,856.47 |
# MAGIC | Scheduled EMIs | 1,080 |
# MAGIC | Scheduled EMI Amount | ₹5,22,11,109.24 |
# MAGIC | EMI Amount Paid | ₹4,58,89,347.72 |
# MAGIC | Outstanding EMI Amount | ₹63,21,761.52 |
# MAGIC | Outstanding EMIs | 258 |
# MAGIC | Delinquent Loans | 139 |
# MAGIC | Non-Delinquent Loans | 41 |
# MAGIC | Loan Delinquency Rate | 77.22% |
# MAGIC
# MAGIC ### 12.2 Repayment Performance
# MAGIC
# MAGIC The repayment dataset contains 1,244 repayment attempts.
# MAGIC
# MAGIC | Repayment Metric | Value |
# MAGIC |---|---:|
# MAGIC | Total Payment Attempts | 1,244 |
# MAGIC | Successful Attempts | 1,150 |
# MAGIC | Failed Attempts | 94 |
# MAGIC | Payment Attempt Success Rate | 92.44% |
# MAGIC | Successful Cash Received | ₹4,58,89,347.72 |
# MAGIC
# MAGIC The successful payment amount contributes to EMI settlement and cash received calculations.
# MAGIC
# MAGIC Failed attempts are retained for operational analysis but do not contribute to successful cash received.
# MAGIC
# MAGIC **Important observation:** All 94 failed attempts have no payment date in the synthetic source data. Consequently, they are excluded from the monthly repayment trend, which contains only dated successful attempts.
# MAGIC
# MAGIC ### 12.3 EMI Delinquency Analysis
# MAGIC
# MAGIC The EMI delinquency fact table contains 1,080 scheduled EMI records.
# MAGIC
# MAGIC | EMI Settlement Status | EMI Count |
# MAGIC |---|---:|
# MAGIC | Settled | 822 |
# MAGIC | Partially Paid | 164 |
# MAGIC | Unpaid | 94 |
# MAGIC | **Total** | **1,080** |
# MAGIC
# MAGIC Overdue EMI distribution:
# MAGIC
# MAGIC | DPD Bucket | Overdue EMI Count | Outstanding Amount |
# MAGIC |---|---:|---:|
# MAGIC | DPD 1–30 | 13 | ₹4,11,000.73 |
# MAGIC | DPD 31–60 | 21 | ₹5,41,432.10 |
# MAGIC | DPD 61–90 | 38 | ₹9,26,638.77 |
# MAGIC | DPD 90+ | 186 | ₹44,42,689.92 |
# MAGIC | **Total** | **258** | **₹63,21,761.52** |
# MAGIC
# MAGIC The DPD 90+ bucket represents 70.28% of total overdue EMI exposure.
# MAGIC
# MAGIC This indicates that a substantial share of the sample's overdue exposure is concentrated in severely overdue instalments.
# MAGIC
# MAGIC ### 12.4 Loan-Level Risk
# MAGIC
# MAGIC The loan performance snapshot identifies:
# MAGIC
# MAGIC - 139 delinquent loans.
# MAGIC - 41 non-delinquent loans.
# MAGIC - Maximum observed DPD of 317 days.
# MAGIC - Total EMI outstanding of ₹63,21,761.52.
# MAGIC
# MAGIC Loan-level delinquency is determined using the presence of overdue EMIs.
# MAGIC
# MAGIC The maximum DPD represents the highest days-past-due value among the loan's overdue instalments.
# MAGIC
# MAGIC ### 12.5 Collection Activity Analysis
# MAGIC
# MAGIC A total of 258 collection activities are recorded.
# MAGIC
# MAGIC | Collection Metric | Value |
# MAGIC |---|---:|
# MAGIC | Total Collection Activities | 258 |
# MAGIC | Pending Activities | 129 |
# MAGIC | Escalated Activities | 129 |
# MAGIC | Call Activities | 82 |
# MAGIC | Email Activities | 77 |
# MAGIC | Visit Activities | 99 |
# MAGIC | Recorded Recovery Amount | ₹0 |
# MAGIC
# MAGIC Collection activities represent follow-up actions such as calls, emails and visits.
# MAGIC
# MAGIC The synthetic dataset records zero recovery amount. Therefore, collection activity counts must not be interpreted as recovered cash.
# MAGIC
# MAGIC ### 12.6 Business Interpretation
# MAGIC
# MAGIC The analytical outputs demonstrate how LoanGuard can support lending portfolio monitoring.
# MAGIC
# MAGIC **Portfolio monitoring**
# MAGIC
# MAGIC Provides a consolidated view of customers, loans, disbursements, repayment performance and EMI exposure.
# MAGIC
# MAGIC **Delinquency monitoring**
# MAGIC
# MAGIC Highlights overdue instalments and outstanding exposure across DPD buckets.
# MAGIC
# MAGIC **Risk assessment**
# MAGIC
# MAGIC Provides customer-level and loan-level risk classifications to support further review.
# MAGIC
# MAGIC **Collection prioritisation**
# MAGIC
# MAGIC Creates a review queue based on overdue exposure, delinquency severity and collection activity.
# MAGIC
# MAGIC **Repayment monitoring**
# MAGIC
# MAGIC Separates successful and failed attempts, enabling operational analysis alongside financial reporting.
# MAGIC
# MAGIC ### 12.7 Interpretation Limitations
# MAGIC
# MAGIC The following points must be considered when interpreting these results:
# MAGIC
# MAGIC 1. The dataset is synthetic and is not representative of an actual bank portfolio.
# MAGIC 2. The EMI schedule contains six sample instalments per loan, not necessarily the complete contractual repayment schedule.
# MAGIC 3. Outstanding EMI exposure therefore represents the sample schedule horizon, not the complete contractual principal balance.
# MAGIC 4. Failed repayment attempts are undated in the generated data and are excluded from monthly dated-payment trends.
# MAGIC 5. November 2026 represents a partial month in the monthly repayment dataset.
# MAGIC 6. Collection recovery amounts are zero in this sample.
# MAGIC 7. Delinquency and collection priority classifications are project-defined analytical rules, not an institution's approved credit policy or regulatory classification.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 13. Data Quality, Validation and Reconciliation
# MAGIC
# MAGIC LoanGuard implements validation controls across the Bronze, Silver, Gold and Curated Analytics layers.
# MAGIC
# MAGIC The objective is to ensure data completeness, entity integrity, financial consistency and reliability of business-facing analytical outputs.
# MAGIC
# MAGIC ### 13.1 Bronze Validation
# MAGIC
# MAGIC Bronze ingestion was validated against the expected source record counts.
# MAGIC
# MAGIC | Source Table | Expected Records | Ingested Records |
# MAGIC |---|---:|---:|
# MAGIC | Customers | 200 | 200 |
# MAGIC | Loan Applications | 260 | 260 |
# MAGIC | Loan Accounts | 180 | 180 |
# MAGIC | EMI Schedule | 1,080 | 1,080 |
# MAGIC | Loan Repayments | 1,244 | 1,244 |
# MAGIC | Collections | 258 | 258 |
# MAGIC | **Total** | **3,222** | **3,222** |
# MAGIC
# MAGIC **Result:** Final Bronze reconciliation passed.
# MAGIC
# MAGIC Batch ID: `20261104_055641`
# MAGIC
# MAGIC ### 13.2 Silver Validation
# MAGIC
# MAGIC All six Silver tables were validated for record completeness, duplicate identifiers, relationship integrity and batch consistency.
# MAGIC
# MAGIC | Silver Table | Valid Records | Invalid Records |
# MAGIC |---|---:|---:|
# MAGIC | silver_customers | 200 | 0 |
# MAGIC | silver_loan_applications | 260 | 0 |
# MAGIC | silver_loan_accounts | 180 | 0 |
# MAGIC | silver_emi_schedule | 1,080 | 0 |
# MAGIC | silver_loan_repayments | 1,244 | 0 |
# MAGIC | silver_collections | 258 | 0 |
# MAGIC | **Total** | **3,222** | **0** |
# MAGIC
# MAGIC Additional checks included:
# MAGIC
# MAGIC - Unique customer, application, loan, EMI, repayment and collection identifiers.
# MAGIC - Application-to-loan relationships.
# MAGIC - Loan-to-customer consistency.
# MAGIC - EMI-to-loan consistency.
# MAGIC - Repayment-to-EMI consistency.
# MAGIC - Collection-to-loan consistency.
# MAGIC - Financial and chronological validations.
# MAGIC - Reporting batch consistency.
# MAGIC
# MAGIC **Result:** Full Silver layer reconciliation passed.
# MAGIC
# MAGIC ### 13.3 Gold Layer Validation
# MAGIC
# MAGIC The Gold quality gate covered table inventory, key integrity, relationships, financial reconciliation, reporting dates and available batch lineage.
# MAGIC
# MAGIC | Validation Category | Checks Passed |
# MAGIC |---|---:|
# MAGIC | Gold Table Inventory | 12 |
# MAGIC | Primary Key Validation | 7 |
# MAGIC | Foreign Key Validation | 9 |
# MAGIC | Financial Reconciliation | 6 |
# MAGIC | Reporting Date Validation | 6 |
# MAGIC | Available Batch Lineage | 1 |
# MAGIC | **Total** | **41** |
# MAGIC
# MAGIC **Result: 41 passed, 0 failed.**
# MAGIC
# MAGIC Key financial reconciliations included:
# MAGIC
# MAGIC - Successful repayment cash against portfolio cash received.
# MAGIC - EMI paid against portfolio EMI paid.
# MAGIC - EMI outstanding against portfolio outstanding.
# MAGIC - Loan-level paid and outstanding amounts against portfolio totals.
# MAGIC - Scheduled EMI count against the source fact.
# MAGIC
# MAGIC A tolerance of ₹0.01 was used for floating-point reconciliation to account for negligible numerical precision differences.
# MAGIC
# MAGIC ### 13.4 Curated Analytics Validation
# MAGIC
# MAGIC The five curated SQL views were independently validated.
# MAGIC
# MAGIC | Validation Category | Checks Passed |
# MAGIC |---|---:|
# MAGIC | View Existence and Persistence | 5 |
# MAGIC | Grain and Uniqueness | 5 |
# MAGIC | Financial Reconciliation | 4 |
# MAGIC | Operational Metric Reconciliation | 7 |
# MAGIC | Business Rule Validation | 3 |
# MAGIC | Reporting Date Validation | 2 |
# MAGIC | **Total** | **26** |
# MAGIC
# MAGIC **Result: 26 passed, 0 failed.**
# MAGIC
# MAGIC Validation included customer, loan and portfolio counts, repayment attempts, failed payments, overdue EMIs, collection activities, financial exposure and collection priority eligibility.
# MAGIC
# MAGIC ### 13.5 Financial Reconciliation Controls
# MAGIC
# MAGIC The following core measures were reconciled across the analytical model:
# MAGIC
# MAGIC | Financial Measure | Validated Amount |
# MAGIC |---|---:|
# MAGIC | Successful Cash Received | ₹4,58,89,347.72 |
# MAGIC | EMI Amount Paid | ₹4,58,89,347.72 |
# MAGIC | EMI Outstanding | ₹63,21,761.52 |
# MAGIC
# MAGIC Loan-level totals were also reconciled against portfolio-level totals.
# MAGIC
# MAGIC Minor floating-point differences were within the accepted ₹0.01 tolerance.
# MAGIC
# MAGIC ### 13.6 Validation Evidence and Limitations
# MAGIC
# MAGIC Validation evidence is retained in the relevant Databricks notebooks and persisted analytical tables.
# MAGIC
# MAGIC The Gold layer contains `_batch_id` in `fact_emi_delinquency`, but batch lineage is not consistently exposed across all Gold tables.
# MAGIC
# MAGIC The curated collection priority view does not expose an `as_of_date` column, so it was not included in the curated reporting-date checks.
# MAGIC
# MAGIC These are documented metadata limitations rather than failed validation results.
# MAGIC
# MAGIC ### 13.7 Quality Assurance Summary
# MAGIC
# MAGIC | Layer | Validation Outcome |
# MAGIC |---|---|
# MAGIC | Bronze | 3,222 records reconciled |
# MAGIC | Silver | 3,222 valid records, 0 invalid |
# MAGIC | Gold | 41 checks passed, 0 failed |
# MAGIC | Curated Analytics | 26 checks passed, 0 failed |
# MAGIC
# MAGIC The validation framework provides evidence that the current synthetic dataset has passed the implemented completeness, integrity and financial consistency controls.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 14. Operational Runbook
# MAGIC
# MAGIC This section documents the operational execution sequence, dependencies, validation requirements and recovery considerations for the LoanGuard data pipeline.
# MAGIC
# MAGIC ### 14.1 Pipeline Execution Sequence
# MAGIC
# MAGIC The pipeline is organised into the following execution stages:
# MAGIC
# MAGIC | Sequence | Component | Notebook |
# MAGIC |---|---|---|
# MAGIC | 1 | Source Data Generation | `00_LoanGuard_Source_Data_Genr.` |
# MAGIC | 2 | Bronze Ingestion | `01_Bronze_Data_Ingestion` |
# MAGIC | 3 | Silver Transformation | `01_Silver_Data_Transformation` |
# MAGIC | 4 | Gold Engineering | `1_Gold_Analytics` |
# MAGIC | 5 | Gold Validation | `01_Gold_Layer_Validation` |
# MAGIC | 6 | Exploratory Analytics | `01_LoanGuard_Business_Analytics` |
# MAGIC | 7 | Curated Analytics | `02_LoanGuard_Curated_Analytics` |
# MAGIC | 8 | Curated Validation | `01_Curated_Analytics_Validation` |
# MAGIC
# MAGIC Project documentation is maintained separately under `00_Project_Documentation`.
# MAGIC
# MAGIC ### 14.2 Execution Dependencies
# MAGIC
# MAGIC The expected dependency sequence is:
# MAGIC
# MAGIC **Source Generation → Bronze → Silver → Gold → Gold Validation → Curated Analytics → Curated Validation**
# MAGIC
# MAGIC Exploratory analytics can be performed after the relevant Gold tables are available.
# MAGIC
# MAGIC The curated views depend on the Gold tables and should be validated after their creation or refresh.
# MAGIC
# MAGIC ### 14.3 Environment and Data Locations
# MAGIC
# MAGIC **Catalog:** `workspace`
# MAGIC
# MAGIC **Schemas:**
# MAGIC - `workspace.default`
# MAGIC - `workspace.bronze`
# MAGIC - `workspace.silver`
# MAGIC - `workspace.gold`
# MAGIC - `workspace.audit`
# MAGIC
# MAGIC **Source Volume:**
# MAGIC
# MAGIC `/Volumes/workspace/default/loanguard_source/`
# MAGIC
# MAGIC **Landing Directory:**
# MAGIC
# MAGIC `/Volumes/workspace/default/loanguard_source/landing/`
# MAGIC
# MAGIC ### 14.4 Batch Management
# MAGIC
# MAGIC The current validated Bronze batch is:
# MAGIC
# MAGIC `20261104_055641`
# MAGIC
# MAGIC The same batch identifier is used to reconcile the current Silver datasets.
# MAGIC
# MAGIC Batch identifiers provide a way to associate ingested records with a particular ingestion execution.
# MAGIC
# MAGIC The current implementation is batch-oriented. A fully automated incremental ingestion and replay framework has not yet been implemented.
# MAGIC
# MAGIC ### 14.5 Operational Validation Checklist
# MAGIC
# MAGIC Before accepting a pipeline execution:
# MAGIC
# MAGIC **Bronze**
# MAGIC - Confirm all six source files are available.
# MAGIC - Verify expected ingestion counts.
# MAGIC - Check ingestion audit records.
# MAGIC - Confirm the intended batch identifier.
# MAGIC
# MAGIC **Silver**
# MAGIC - Verify all six Silver tables exist.
# MAGIC - Check duplicate and null identifiers.
# MAGIC - Validate entity relationships.
# MAGIC - Reconcile row counts with the source batch.
# MAGIC
# MAGIC **Gold**
# MAGIC - Verify dimensions, facts and aggregate tables.
# MAGIC - Validate primary and foreign keys.
# MAGIC - Reconcile financial measures.
# MAGIC - Confirm the reporting date.
# MAGIC
# MAGIC **Curated Analytics**
# MAGIC - Confirm all five views exist.
# MAGIC - Validate their expected grain.
# MAGIC - Reconcile business metrics with Gold.
# MAGIC - Check business rule outputs.
# MAGIC
# MAGIC ### 14.6 Troubleshooting Guidelines
# MAGIC
# MAGIC | Issue | Investigation |
# MAGIC |---|---|
# MAGIC | Missing source file | Verify landing volume and filename |
# MAGIC | Unexpected Bronze count | Compare source counts, ingestion batch and audit records |
# MAGIC | Duplicate records | Inspect business identifiers and batch selection |
# MAGIC | Silver relationship failure | Check parent-child identifiers and source consistency |
# MAGIC | Gold financial mismatch | Investigate aggregation logic, joins and fact-table grain |
# MAGIC | Unexpected DPD result | Verify reporting date, EMI due date and successful payments |
# MAGIC | Curated view mismatch | Compare view logic with underlying Gold tables |
# MAGIC | Notebook execution failure | Inspect the failing cell, dependencies and execution output |
# MAGIC
# MAGIC ### 14.7 Recovery and Rerun Considerations
# MAGIC
# MAGIC The current project has validated its initial ingestion and transformation outputs.
# MAGIC
# MAGIC The following operational controls should be established before treating the pipeline as production-ready:
# MAGIC
# MAGIC - Explicit idempotency testing for repeated Bronze ingestion.
# MAGIC - Controlled batch replay and recovery.
# MAGIC - Failure isolation and quarantine handling.
# MAGIC - Consistent batch lineage propagation across Gold tables.
# MAGIC - Automated dependency orchestration.
# MAGIC - Job-level monitoring and alerting.
# MAGIC
# MAGIC Reruns should not be performed against the validated source snapshot without first establishing the expected write behaviour and recovery procedure.
# MAGIC
# MAGIC ### 14.8 Current Operational Status
# MAGIC
# MAGIC LoanGuard currently runs through Databricks notebooks with manually controlled execution.
# MAGIC
# MAGIC Automated Databricks Workflows, scheduled execution, production monitoring and alerting have not yet been implemented.
# MAGIC
# MAGIC This runbook describes the current implementation and identifies the additional controls required for operational deployment.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 15. Project Limitations, Risks and Future Roadmap
# MAGIC
# MAGIC LoanGuard demonstrates an end-to-end lending analytics pipeline using Databricks. The current implementation establishes the core data engineering and analytical foundation.
# MAGIC
# MAGIC The following limitations and enhancements have been identified for future development.
# MAGIC
# MAGIC ### 15.1 Current Implementation Limitations
# MAGIC
# MAGIC | Area | Current State | Limitation |
# MAGIC |---|---|---|
# MAGIC | Source Data | Synthetic CSV datasets | No live banking source-system integration |
# MAGIC | EMI Schedule | Six sample instalments per loan | Does not represent complete contractual repayment schedules |
# MAGIC | Failed Repayments | 94 failed attempts | Payment dates are missing in the generated records |
# MAGIC | Collection Recovery | Recovery amount is zero | No actual recovery events are represented |
# MAGIC | Batch Lineage | Batch metadata available in selected outputs | Not consistently propagated across all Gold tables |
# MAGIC | Reporting | SQL views and analytical outputs | No completed business dashboard |
# MAGIC | Orchestration | Notebook-driven execution | No automated job scheduling or dependency management |
# MAGIC | Monitoring | Notebook-level validation | No centralised production alerting |
# MAGIC | Historical Analysis | Reporting snapshot of 2 November 2026 | No persistent historical portfolio snapshot framework |
# MAGIC
# MAGIC ### 15.2 Engineering Risks and Considerations
# MAGIC
# MAGIC **Data completeness**
# MAGIC
# MAGIC Synthetic datasets provide controlled development inputs but do not capture the full complexity of production banking systems.
# MAGIC
# MAGIC **Idempotency**
# MAGIC
# MAGIC Repeated ingestion must be tested to establish safe rerun behaviour and prevent duplicate records.
# MAGIC
# MAGIC **Lineage consistency**
# MAGIC
# MAGIC Batch identifiers and source metadata should be propagated consistently through downstream transformations.
# MAGIC
# MAGIC **Financial precision**
# MAGIC
# MAGIC Financial calculations should use appropriate fixed-precision decimal types and controlled rounding rather than relying on floating-point approximations.
# MAGIC
# MAGIC **Historical reporting**
# MAGIC
# MAGIC A single reporting snapshot is insufficient for analysing portfolio migration, delinquency roll rates and historical risk trends.
# MAGIC
# MAGIC **Operational reliability**
# MAGIC
# MAGIC Manual notebook execution introduces operational dependency and requires stronger orchestration and failure-handling controls before production deployment.
# MAGIC
# MAGIC ### 15.3 Future Enhancement Roadmap
# MAGIC
# MAGIC #### Phase 1 — Engineering Hardening
# MAGIC
# MAGIC - Implement idempotent Bronze ingestion.
# MAGIC - Establish controlled batch replay and recovery.
# MAGIC - Standardise lineage metadata across all Gold outputs.
# MAGIC - Introduce reusable validation frameworks.
# MAGIC - Strengthen financial precision and reconciliation controls.
# MAGIC - Establish consistent error handling and quarantine management.
# MAGIC
# MAGIC #### Phase 2 — Orchestration and Operations
# MAGIC
# MAGIC - Implement Databricks Workflows.
# MAGIC - Configure task dependencies across pipeline stages.
# MAGIC - Introduce automated execution and retry policies.
# MAGIC - Add execution monitoring and failure notifications.
# MAGIC - Maintain operational execution history.
# MAGIC
# MAGIC #### Phase 3 — Advanced Analytics
# MAGIC
# MAGIC - Build historical portfolio snapshots.
# MAGIC - Analyse delinquency migration and roll rates.
# MAGIC - Develop repayment behaviour trends.
# MAGIC - Introduce customer-level risk segmentation enhancements.
# MAGIC - Explore predictive delinquency modelling.
# MAGIC
# MAGIC #### Phase 4 — Business Intelligence
# MAGIC
# MAGIC - Develop portfolio performance dashboards.
# MAGIC - Visualise DPD distribution and outstanding exposure.
# MAGIC - Build collection prioritisation dashboards.
# MAGIC - Introduce loan-level drill-down analysis.
# MAGIC - Provide business-facing KPI reporting.
# MAGIC
# MAGIC #### Phase 5 — Production Readiness
# MAGIC
# MAGIC - Integrate governed source-system feeds.
# MAGIC - Establish environment separation and deployment controls.
# MAGIC - Implement access governance and sensitive-data protection.
# MAGIC - Define service-level objectives and operational ownership.
# MAGIC - Introduce production monitoring and incident management.
# MAGIC
# MAGIC ### 15.4 Future-State Architecture Direction
# MAGIC
# MAGIC The future platform can evolve from manually executed notebooks into an orchestrated and monitored Lakehouse pipeline.
# MAGIC
# MAGIC The intended progression is:
# MAGIC
# MAGIC Source Integration  
# MAGIC → Automated Bronze Ingestion  
# MAGIC → Validated Silver Transformations  
# MAGIC → Gold Analytical Modelling  
# MAGIC → Curated Business Views  
# MAGIC → Business Intelligence and Advanced Analytics
# MAGIC
# MAGIC Supporting capabilities will include workflow orchestration, lineage, monitoring, data quality enforcement and controlled deployment.
# MAGIC
# MAGIC ### 15.5 Project Maturity Assessment
# MAGIC
# MAGIC | Capability | Current Status |
# MAGIC |---|---|
# MAGIC | Source data generation | Implemented |
# MAGIC | Bronze ingestion | Implemented and validated |
# MAGIC | Silver transformation | Implemented and validated |
# MAGIC | Gold analytical modelling | Implemented and validated |
# MAGIC | Curated SQL analytics | Implemented and validated |
# MAGIC | Data quality and reconciliation | Implemented |
# MAGIC | Project documentation | Implemented |
# MAGIC | Automated orchestration | Future enhancement |
# MAGIC | Production monitoring | Future enhancement |
# MAGIC | Business dashboards | Future enhancement |
# MAGIC | Predictive analytics | Future enhancement |
# MAGIC
# MAGIC LoanGuard currently represents a completed core engineering and analytical demonstration, with a defined roadmap for operational hardening and production-oriented capabilities.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 16. Project Deliverables and Completion Summary
# MAGIC
# MAGIC LoanGuard has been developed as an end-to-end Databricks lending analytics solution, covering source data generation, ingestion, transformation, analytical modelling, SQL consumption and validation.
# MAGIC
# MAGIC ### 16.1 Engineering Deliverables
# MAGIC
# MAGIC | Deliverable | Workspace Location | Status |
# MAGIC |---|---|---|
# MAGIC | Source Data Generation | `01_Data_Generation` | Completed |
# MAGIC | Bronze Ingestion | `02_Bronze_Ingestion` | Completed |
# MAGIC | Silver Transformation | `03_Silver_Transformation` | Completed |
# MAGIC | Gold Analytics Engineering | `04_Gold_Analytics` | Completed |
# MAGIC | Gold Layer Validation | `05_Data_Quality` | Validated |
# MAGIC | Exploratory SQL Analytics | `06_SQL_Analytics/01_Exploratory_Analysis` | Completed |
# MAGIC | Curated SQL Analytics | `06_SQL_Analytics/02_Curated_Analytics` | Completed |
# MAGIC | Curated Analytics Validation | `06_SQL_Analytics/03_Validation_and_Reconciliation` | Validated |
# MAGIC
# MAGIC ### 16.2 Documentation Deliverables
# MAGIC
# MAGIC | Document | Purpose |
# MAGIC |---|---|
# MAGIC | LoanGuard Project Overview | Project entry point and consolidated summary |
# MAGIC | Architecture and Data Dictionary | Platform architecture and analytical model |
# MAGIC | Detailed Data Dictionary | Table and column-level metadata |
# MAGIC | Operational Runbook | Execution sequence and operational guidance |
# MAGIC
# MAGIC ### 16.3 Implementation Summary
# MAGIC
# MAGIC | Component | Delivered |
# MAGIC |---|---:|
# MAGIC | Source Entities | 6 |
# MAGIC | Source Records | 3,222 |
# MAGIC | Bronze Tables | 6 |
# MAGIC | Silver Tables | 6 |
# MAGIC | Gold Dimensions | 3 |
# MAGIC | Gold Fact Tables | 4 |
# MAGIC | Gold Aggregate Tables | 5 |
# MAGIC | Curated SQL Views | 5 |
# MAGIC | Gold Validation Checks | 41 passed |
# MAGIC | Curated Validation Checks | 26 passed |
# MAGIC
# MAGIC ### 16.4 Final Project Status
# MAGIC
# MAGIC **Core Engineering:** Implemented
# MAGIC
# MAGIC **Analytical Modelling:** Implemented
# MAGIC
# MAGIC **Curated SQL Consumption:** Implemented
# MAGIC
# MAGIC **Data Quality and Reconciliation:** Validated
# MAGIC
# MAGIC **Technical Documentation:** Consolidated
# MAGIC
# MAGIC **Automated Orchestration:** Future enhancement
# MAGIC
# MAGIC **Business Dashboard:** Future enhancement
# MAGIC
# MAGIC **Production Deployment:** Not implemented
# MAGIC
# MAGIC ### 16.5 Project Outcome
# MAGIC
# MAGIC LoanGuard demonstrates the development of a structured lending analytics platform using Databricks and the Medallion Architecture.
# MAGIC
# MAGIC The solution integrates six related lending datasets into a governed analytical environment, applies data quality controls and develops reusable business-facing SQL views.
# MAGIC
# MAGIC It demonstrates practical engineering concepts including batch ingestion, data transformation, dimensional modelling, fact-level aggregation, delinquency calculations, financial reconciliation and customer-level risk analysis.
# MAGIC
# MAGIC The completed implementation provides a foundation for future development in automated data pipelines, historical portfolio monitoring, business intelligence and predictive risk analytics.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 17. Project Navigation Index
# MAGIC
# MAGIC Use the following workspace structure to navigate the LoanGuard implementation.
# MAGIC
# MAGIC | Project Area | Workspace Folder |
# MAGIC |---|---|
# MAGIC | Project Overview and Documentation | `00_Project_Documentation` |
# MAGIC | Source Data Generation | `01_Data_Generation` |
# MAGIC | Bronze Ingestion | `02_Bronze_Ingestion` |
# MAGIC | Silver Transformation | `03_Silver_Transformation` |
# MAGIC | Gold Analytics | `04_Gold_Analytics` |
# MAGIC | Data Quality | `05_Data_Quality` |
# MAGIC | SQL Analytics | `06_SQL_Analytics` |
# MAGIC | Dashboard and Reporting | `07_Dashboard_and_Reporting` |
# MAGIC | Project Delivery | `08_Project_Delivery` |
# MAGIC
# MAGIC **Recommended Review Sequence**
# MAGIC
# MAGIC 1. Start with this Project Overview.
# MAGIC 2. Review the Architecture and Data Dictionary.
# MAGIC 3. Inspect the source generation and Bronze ingestion notebooks.
# MAGIC 4. Review Silver transformations and validation.
# MAGIC 5. Explore Gold dimensions, facts and aggregates.
# MAGIC 6. Review the Gold quality gate.
# MAGIC 7. Explore curated SQL views and their validation.
# MAGIC 8. Review the Operational Runbook and future roadmap.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **End of Project Overview**
# MAGIC
# MAGIC *LoanGuard — Lending Portfolio Risk & Delinquency Monitoring Platform*
# MAGIC
# MAGIC *Databricks | PySpark | Spark SQL | Unity Catalog*
# MAGIC

# COMMAND ----------

