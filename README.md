# LoanGuard --- Lending Portfolio Risk & Delinquency Analytics

An end-to-end Data Engineering project built with **Databricks, PySpark,
Spark SQL, Delta Lake and Unity Catalog** to transform synthetic lending
data into analytics-ready datasets for portfolio monitoring, repayment
performance and delinquency analysis.

**Medallion Architecture · Data Quality · Pipeline Orchestration ·
Lending Analytics**

------------------------------------------------------------------------

## 1. Project Overview

LoanGuard is an end-to-end lending data engineering and analytics
platform designed around a retail lending use case.

It processes six interconnected datasets --- customers, loan
applications, loan accounts, EMI schedules, repayments and collections
--- through a Medallion Architecture consisting of Bronze, Silver and
Gold layers.

The project demonstrates how raw lending data can be ingested,
validated, transformed, modelled and presented for business analysis
using a production-style Databricks pipeline.

> **Important:** All datasets are synthetic and created for
> demonstration purposes. This project is not deployed in a real banking
> production environment and does not contain real customer information.

## 2. Business Problem

Lending institutions need reliable and consistent data to understand:

-   Portfolio composition and loan performance.
-   Repayment success and failure patterns.
-   EMI delinquency and days past due (DPD).
-   Outstanding repayment exposure.
-   Collection activity and recovery prioritisation.
-   Customer-level and loan-level risk indicators.

LoanGuard demonstrates a data engineering foundation for these
analytical requirements by integrating lending entities into a unified
analytics platform.

## 3. Architecture

The solution follows the Medallion Architecture.

``` mermaid
flowchart TD
    A["Synthetic Lending Data<br/>6 Source Datasets"] --> B["Unity Catalog Volume<br/>Landing Zone"]
    B --> C["BRONZE<br/>Raw Delta Tables"]
    C --> D["SILVER<br/>Cleaned and Validated Tables"]
    D --> E["GOLD<br/>Dimensions, Facts and Aggregates"]
    E --> F["Curated SQL Views"]
    F --> G["AI/BI Dashboard"]

    H["Databricks Job<br/>LoanGuard_Pipeline"] -.-> C
    H -.-> D
    H -.-> E
    H -.-> I["Gold Validation"]
    I --> J["Fail-Closed Finalizer"]

    K["Shared Data Quality Framework"] -.-> D
    K -.-> I
    J -.-> L["Audit Tables"]
```

The diagram represents the logical architecture. The dashboard and
curated SQL views are separate from the six-task orchestration Job.

## 4. Technology Stack

  Technology                    Purpose
  ----------------------------- -------------------------------------------
  Databricks                    Data engineering platform
  Apache Spark                  Distributed data processing
  PySpark                       Data transformation and validation
  Spark SQL                     Analytical queries and curated views
  Delta Lake                    Persistent Bronze, Silver and Gold tables
  Unity Catalog                 Data organisation and governance
  Databricks Workflows / Jobs   Pipeline orchestration
  Python                        Pipeline logic and reusable functions
  Mermaid / SVG                 Architecture documentation
  GitHub                        Source control and project presentation

## 5. Source Datasets

The pipeline integrates six synthetic lending datasets.

  Dataset                 Records
  ------------------- -----------
  Customers                   200
  Loan Applications           260
  Loan Accounts               180
  EMI Schedule              1,080
  Loan Repayments           1,244
  Collections                 258
  **Total**             **3,222**

The source snapshot uses batch ID `20261104_055641` and reporting date
`2026-11-02`.

## 6. Medallion Architecture Implementation

### Bronze Layer --- Raw Ingestion

-   Ingests six source datasets into Delta tables.
-   Maintains batch-level ingestion tracking.
-   Records ingestion outcomes and row counts.
-   Supports batch-scoped audit replacement during re-ingestion.

### Silver Layer --- Transformation and Validation

-   Cleans and standardises source records.
-   Applies business and structural validation rules.
-   Validates relationships between lending entities.
-   Persists six Silver Delta tables.
-   Executes 44 data quality checks.

### Gold Layer --- Analytics and Data Modelling

Builds 12 analytics-ready tables:

**Dimensions** - `dim_customer` - `dim_loan` - `dim_date`

**Facts** - `fact_repayment` - `fact_emi_delinquency` -
`fact_collection_activity` - `fact_loan_performance`

**Aggregates** - `gold_portfolio_summary` - `gold_delinquency_summary` -
`gold_monthly_repayment_summary` - `gold_collection_activity_summary` -
`gold_collection_risk_summary`

Gold validation executes 41 persisted quality checks.

## 7. Curated Analytics and Reporting

Five curated SQL views are available in `workspace.gold`:

-   `vw_customer_360`
-   `vw_portfolio_kpis`
-   `vw_collection_priority`
-   `vw_loan_risk_profile`
-   `vw_repayment_performance`

These views support customer-level analysis, portfolio KPIs, loan risk
profiling and collection prioritisation.

A separate Databricks AI/BI Dashboard, **LoanGuard -- Portfolio Risk &
Collections Dashboard**, provides portfolio and collections reporting.

The dashboard is not a task in the orchestrated pipeline. Automated
dashboard refresh integration has not been verified.

## 8. Data Quality and Audit Framework

LoanGuard implements a reusable shared data quality framework.

**Validation coverage** - 44 Silver checks. - 41 Gold checks. - 85
checks expected for a fully successful orchestrated run.

The framework records individual check results in
`workspace.audit.pipeline_quality_audit`.

Operational audit tables:

  -----------------------------------------------------------------------
  Table                               Purpose
  ----------------------------------- -----------------------------------
  `bronze_ingestion_audit`            Batch-level ingestion outcomes

  `pipeline_run_audit`                Parent pipeline run lifecycle

  `pipeline_step_audit`               Step-level lifecycle schema;
                                      currently unused by the Job

  `pipeline_quality_audit`            Persisted quality-check results
  -----------------------------------------------------------------------

The pipeline uses layer-scoped duplicate guards and a fail-closed
finalizer to prevent incomplete executions from being reported as
successful.

## 9. Pipeline Orchestration

The Databricks Job is named `LoanGuard_Pipeline`.

**Job ID:** `963327273507276`

It consists of six tasks:

1.  `pipeline_setup` --- validates parameters, generates a unique
    pipeline run ID and creates the parent STARTED record.
2.  `bronze_ingestion` --- ingests the six frozen source datasets.
3.  `silver_transformation` --- transforms, validates and persists
    Silver tables.
4.  `gold_analytics` --- builds Gold dimensions, facts and aggregate
    tables.
5.  `gold_validation` --- executes Gold data quality checks.
6.  `pipeline_finalize` --- verifies upstream task states and quality
    gates before finalising the parent run.

The finalizer uses `ALL_DONE` so it can inspect upstream task outcomes
even when an earlier task fails.

A run is marked SUCCESS only when all five upstream tasks terminate
successfully and the expected 44 Silver and 41 Gold quality records
exist with PASSED status and matching batch information.

**Current execution configuration** - Manual triggering only. -
Serverless compute. - `FULL_REFRESH` mode. - Maximum concurrent
runs: 1. - Automatic retries disabled. - Incremental processing is not
implemented.

## 10. Verified Execution Results

The latest verified successful orchestrated run:

  Metric                 Result
  ---------------------- -----------------------------
  Job run ID             `1049578913548316`
  Pipeline run ID        `LG_20261202_093843_396713`
  Batch ID               `20261104_055641`
  Reporting date         `2026-11-02`
  Job task results       6/6 SUCCESS
  Silver checks          44/44 PASSED
  Gold checks            41/41 PASSED
  Total quality checks   85/85 PASSED
  Parent run duration    Approximately 473.3 seconds
  Overall result         SUCCESS

The three manual execution attempts are preserved in the run audit
history, including two failed runs and the subsequent successful run.
This demonstrates failure detection, controlled correction and recovery.

## 11. Project Limitations

The current implementation has several deliberate limitations:

-   Synthetic demonstration data rather than real banking data.
-   One frozen source batch and reporting snapshot.
-   No incremental ingestion mode.
-   Manual Job triggering; no scheduled execution configured.
-   Step-level audit table exists but is not yet integrated into the
    Job.
-   Automated dashboard refresh integration is not verified.
-   DPD buckets and collection prioritisation are project-defined
    demonstration logic, not official banking policy.

## 12. Future Enhancements

Potential future improvements include:

-   Incremental ingestion and change data capture.
-   Automated scheduling and event-driven execution.
-   Step-level operational observability.
-   Historical snapshot management.
-   Advanced Spark performance optimisation.
-   Expanded dashboard reporting and automated refresh.
-   CI/CD and deployment automation.
-   Additional lending risk and collections analytics.

## 13. Project Structure

The project is organised into the following functional areas:

``` text
LoanGuard/
│
├── 00_Project_Documentation/
├── 01_Data_Generation/
├── 02_Bronze_Ingestion/
├── 03_Silver_Transformation/
├── 04_Gold_Analytics/
├── 05_Data_Quality/
├── 06_SQL_Analytics/
├── 07_Dashboard_and_Reporting/
├── 08_Project_Delivery/
│   ├── 01_LoanGuard_End_to_End_Architecture
│   └── 02_LoanGuard_GitHub_README
├── 09_Production_Hardening/
└── 10_Orchestration/
```

This represents the Databricks workspace organisation. The GitHub
repository will contain the reviewed and exported project artifacts.

## 14. Execution Parameters

The orchestrated Job uses the following parameters:

  Parameter      Current default     Description
  -------------- ------------------- --------------------------
  `BATCH_ID`     `20261104_055641`   Frozen source batch
  `AS_OF_DATE`   `2026-11-02`        Reporting snapshot date
  `RUN_MODE`     `FULL_REFRESH`      Full target rebuild mode

Execution is performed through the Databricks Job interface. Setup
validates the parameters and generates the unique `PIPELINE_RUN_ID` for
each run.

The current pipeline is Job-only; individual notebook execution is not
the supported production recovery procedure.

## 15. Author

GitHub: [@Sinon1310](https://github.com/Sinon1310)

------------------------------------------------------------------------

*LoanGuard is an educational and portfolio project demonstrating data
engineering concepts and production-style pipeline practices using
synthetic lending data.*
