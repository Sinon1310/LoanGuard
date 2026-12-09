# Databricks notebook source
# DBTITLE 1,Runbook — Purpose, Scope, Architecture
# MAGIC %md
# MAGIC # LoanGuard — Operational Runbook
# MAGIC
# MAGIC **Project:** LoanGuard — Lending Portfolio Risk & Delinquency Monitoring Platform  
# MAGIC **Platform:** Databricks — Unity Catalog, PySpark, Spark SQL, Delta Lake  
# MAGIC **Data classification:** Synthetic / demonstration dataset — **not** a deployed real-banking production environment  
# MAGIC **Orchestrated pipeline:** Databricks Job `LoanGuard_Pipeline`, Job ID `963327273507276`  
# MAGIC **Authoritative batch:** `20261104_055641` · **Reporting date:** `2026-11-02`  
# MAGIC **Last verified successful execution:** Job run `1049578913548316` / PIPELINE_RUN_ID `LG_20261202_093843_396713` (2026-12-02)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 1. Purpose and Scope
# MAGIC
# MAGIC ### 1.1 What LoanGuard is
# MAGIC
# MAGIC LoanGuard transforms six interconnected lending datasets (customers, loan applications, loan accounts, EMI schedules, repayments, collections) into an analytics-ready medallion platform — Bronze (raw), Silver (cleaned and validated), Gold (dimensional model and aggregates) — with batch-stamped ingestion, in-line data-quality checks, run-level auditing, financial reconciliation and a fail-closed orchestration layer.
# MAGIC
# MAGIC All records are synthetic and do not represent a real financial institution's portfolio.
# MAGIC
# MAGIC ### 1.2 What the orchestrated pipeline covers
# MAGIC
# MAGIC The Databricks Job `LoanGuard_Pipeline` (ID `963327273507276`) executes, in strict dependency order:
# MAGIC
# MAGIC | # | Task | Notebook | Role |
# MAGIC |---|---|---|---|
# MAGIC | 1 | `pipeline_setup` | `10_Orchestration/01_Pipeline_Setup` | Validate parameters, generate `PIPELINE_RUN_ID`, create parent run record, publish task values |
# MAGIC | 2 | `bronze_ingestion` | `02_Bronze_Ingestion/01_Bronze_Data_Ingestion` | Ingest the six frozen CSV sources into Bronze tables |
# MAGIC | 3 | `silver_transformation` | `03_Silver_Transformation/01_Silver_Data_Transformation` | Clean, standardise, validate and persist the six Silver tables (44 quality checks) |
# MAGIC | 4 | `gold_analytics` | `04_Gold_Analytics/1_Gold_Analytics` | Build the 12 Gold dimension, fact and aggregate tables |
# MAGIC | 5 | `gold_validation` | `05_Data_Quality/01_Gold_Layer_Validation` | Run the 41 Gold quality checks |
# MAGIC | 6 | `pipeline_finalize` | `10_Orchestration/02_Pipeline_Finalize` | Verify every upstream task and quality gate, then close the parent run (SUCCESS or FAILED) |
# MAGIC
# MAGIC ### 1.3 What the Job does NOT cover — separate, manual workflows
# MAGIC
# MAGIC The following workflows exist in the workspace but are **not** tasks of the Job and must not be assumed to run with it:
# MAGIC
# MAGIC | Workflow | Status |
# MAGIC |---|---|
# MAGIC | Source-data generation (`01_Data_Generation` notebook) | Manual, run only when a new controlled batch is intended — the current batch must not be regenerated |
# MAGIC | Exploratory SQL analytics (`01_LoanGuard_Business_Analytics`) | Manual / ad-hoc |
# MAGIC | Curated SQL views + their validation (`02_LoanGuard_Curated_Analytics`, `01_Curated_Analytics_Validation`; 5 views, 26 checks) | Manual / ad-hoc — outside the Job |
# MAGIC | LoanGuard AI/BI Dashboard | A dashboard asset exists separately from the Job — it is **not** one of the six tasks, and automated dashboard refresh or downstream integration has not been verified |
# MAGIC | `01_Production_Run_Configuration` (09_Production_Hardening) | Reference / hardening notebook that created the audit framework (2026-11-30); not a Job task |
# MAGIC | Legacy archives (`01_Bronze_Legacy_Archive`, `01_Silver_Legacy_Archive`) | Read-only provenance of superseded code; never execute |
# MAGIC
# MAGIC ### 1.4 Audience
# MAGIC
# MAGIC This runbook is written for a data engineer taking over operation of the pipeline. Everything documented here has been verified against the actual Job definition, notebooks, audit tables and executions.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 2. Architecture and Components
# MAGIC
# MAGIC ### 2.1 Data layers
# MAGIC
# MAGIC | Layer | Schema | Tables | Content |
# MAGIC |---|---|---|---|
# MAGIC | Bronze | `workspace.bronze` | 6 | Raw ingested CSV records, batch-stamped (`_batch_id`), one table per source entity |
# MAGIC | Silver | `workspace.silver` | 6 | Cleaned, typed, standardised, validated business entities; every check recorded to the quality audit |
# MAGIC | Gold | `workspace.gold` | 12 tables + 5 views | 3 dimensions (`dim_customer`, `dim_loan`, `dim_date`), 4 facts (`fact_repayment`, `fact_emi_delinquency`, `fact_collection_activity`, `fact_loan_performance`), 5 aggregates (`gold_portfolio_summary`, `gold_delinquency_summary`, `gold_monthly_repayment_summary`, `gold_collection_activity_summary`, `gold_collection_risk_summary`); 5 curated views (`vw_customer_360`, `vw_portfolio_kpis`, `vw_collection_priority`, `vw_loan_risk_profile`, `vw_repayment_performance`) |
# MAGIC | Audit | `workspace.audit` | 4 | Run, step, quality and Bronze ingestion audit tables (see §6) |
# MAGIC
# MAGIC ### 2.2 Shared components
# MAGIC
# MAGIC | Component | Location | Purpose |
# MAGIC |---|---|---|
# MAGIC | **Shared DQ Framework** | `09_Production_Hardening/02_Shared_DQ_Framework` (3 cells) | Defines `record_check_result()`: appends one row per executed check to `pipeline_quality_audit` and raises on write failure. Consumed via `%run` by Silver and Gold validation |
# MAGIC | **Pipeline Lifecycle Functions** | `09_Production_Hardening/03_Pipeline_Lifecycle_Functions` (3 cells) | Defines `start_pipeline_run()` / `finish_pipeline_run()` / `start_pipeline_step()` / `finish_pipeline_step()`. Consumed via `%run` by Setup and Finalize |
# MAGIC | **Pipeline Setup** | `10_Orchestration/01_Pipeline_Setup` (6 cells) | Job-only entry task — validates parameters, gates manual execution, generates the run ID, opens the parent record, publishes task values |
# MAGIC | **Pipeline Finalize** | `10_Orchestration/02_Pipeline_Finalize` (6 cells) | Fail-closed closer — inspects upstream task states from the Jobs API, enforces quality gates, finalises the parent run |
# MAGIC
# MAGIC ### 2.3 Design principles (verified in production runs)
# MAGIC
# MAGIC * **Fail-closed everywhere:** the finalizer accepts a task only on `TERMINATED`/`SUCCESS`; anything else (FAILED, SKIPPED, UPSTREAM_*, missing, unknown) fails the run. Success is never inferred from termination or audit alone.
# MAGIC * **Exactly-once run accounting:** one parent record per execution; setup refuses a duplicate `PIPELINE_RUN_ID`; the finalizer refuses to finalise a non-`STARTED` record.
# MAGIC * **Idempotent data writes:** Bronze overwrites per table and DELETE-by-batch + appends its audit; Silver and Gold rebuild their target tables from the configured frozen batch with `mode("overwrite")` — re-runs of the same batch produce identical row counts.
# MAGIC * **Truthful audit history:** audit write semantics differ per table — `bronze_ingestion_audit` uses batch-scoped DELETE followed by append; `pipeline_run_audit` inserts a `STARTED` record that the finalizer updates to `SUCCESS` or `FAILED`; `pipeline_step_audit` lifecycle updates use MERGE; `pipeline_quality_audit` is append-only. Historical failed records are never modified, so failed runs remain as truthful history.

# COMMAND ----------

# DBTITLE 1,Runbook — Environment, Configuration, Execution
# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 3. Environment and Configuration
# MAGIC
# MAGIC ### 3.1 Catalog and schemas
# MAGIC
# MAGIC **Catalog:** `workspace`
# MAGIC
# MAGIC | Schema | Purpose |
# MAGIC |---|---|
# MAGIC | `workspace.default` | Source volume `loanguard_source` and source-related objects |
# MAGIC | `workspace.bronze` | Raw ingested data (6 Delta tables) |
# MAGIC | `workspace.silver` | Cleaned and validated business entities (6 Delta tables) |
# MAGIC | `workspace.gold` | Dimensions, facts, aggregates (12 tables) and 5 curated views |
# MAGIC | `workspace.audit` | 4 audit tables (see §6) |
# MAGIC
# MAGIC ### 3.2 Source data (frozen snapshot)
# MAGIC
# MAGIC **Volume:** `workspace.default.loanguard_source`  
# MAGIC **Landing directory:** `/Volumes/workspace/default/loanguard_source/landing/`
# MAGIC
# MAGIC | Entity | File | Expected records |
# MAGIC |---|---|---:|
# MAGIC | Customers | `customers.csv` | 200 |
# MAGIC | Loan applications | `loan_applications.csv` | 260 |
# MAGIC | Loan accounts | `loan_accounts.csv` | 180 |
# MAGIC | EMI schedule | `emi_schedule.csv` | 1,080 |
# MAGIC | Loan repayments | `loan_repayments.csv` | 1,244 |
# MAGIC | Collections | `collections.csv` | 258 |
# MAGIC | **Total** | | **3,222** |
# MAGIC
# MAGIC **Source rules (unchanged from the original handover):** generate all six entities in a single controlled run; never mix files from different generation runs; never regenerate the authoritative snapshot unless a new batch is deliberately intended; validate PK/FK relationships before ingestion.
# MAGIC
# MAGIC ### 3.3 The Job
# MAGIC
# MAGIC * **Job name:** `LoanGuard_Pipeline` · **Job ID:** `963327273507276`
# MAGIC * **Compute:** serverless for all six tasks (no cluster configuration or management)
# MAGIC * **Execution:** manual trigger only — no schedule, no trigger, no continuous mode
# MAGIC
# MAGIC ### 3.4 Job parameters and defaults
# MAGIC
# MAGIC | Parameter | Default | Meaning |
# MAGIC |---|---|---|
# MAGIC | `BATCH_ID` | `20261104_055641` | Authoritative source batch; stamps Bronze/Silver records, audits and lineage. Format `YYYYMMDD_HHMMSS` |
# MAGIC | `AS_OF_DATE` | `2026-11-02` | Reporting / as-of date for Gold analytics and reporting-date checks |
# MAGIC | `RUN_MODE` | `FULL_REFRESH` | Only supported mode; the pipeline rebuilds all layers from the frozen batch on every run |
# MAGIC
# MAGIC These defaults are frozen: every verified execution used exactly these values.
# MAGIC
# MAGIC ### 3.5 Parameter propagation (as wired in the Job definition)
# MAGIC
# MAGIC | Task | Receives |
# MAGIC |---|---|
# MAGIC | `pipeline_setup` | `BATCH_ID`, `AS_OF_DATE`, `RUN_MODE` from job parameters, plus `JOB_RUN_ID={{job.run_id}}` |
# MAGIC | `bronze_ingestion` | `BATCH_ID` (from setup task values) |
# MAGIC | `silver_transformation` | `PIPELINE_RUN_ID`, `BATCH_ID`, `AS_OF_DATE` |
# MAGIC | `gold_analytics` | `BATCH_ID`, `AS_OF_DATE` |
# MAGIC | `gold_validation` | `PIPELINE_RUN_ID`, `BATCH_ID`, `AS_OF_DATE` |
# MAGIC | `pipeline_finalize` | `PIPELINE_RUN_ID`, `BATCH_ID`, `AS_OF_DATE`, `RUN_MODE`, plus `JOB_RUN_ID={{job.run_id}}` |
# MAGIC
# MAGIC Setup publishes four task values (`PIPELINE_RUN_ID`, `BATCH_ID`, `AS_OF_DATE`, `RUN_MODE`); downstream tasks read them through their widgets. Nothing is passed by hand between tasks — every run starts from a clean, setup-generated parameter set.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 4. Pipeline Execution
# MAGIC
# MAGIC ### 4.1 Task sequence and dependencies
# MAGIC
# MAGIC ```text
# MAGIC pipeline_setup -> bronze_ingestion -> silver_transformation -> gold_analytics -> gold_validation
# MAGIC                      (each depends on the previous, ALL_SUCCESS chaining)
# MAGIC
# MAGIC pipeline_finalize  depends on ALL FIVE upstream tasks, run_if: ALL_DONE
# MAGIC ```
# MAGIC
# MAGIC The finalizer's `ALL_DONE` dependency means it executes **even when an upstream task failed or was skipped**, so every run is closed with a truthful SUCCESS/FAILED parent record. This was observed in practice: in both failed runs of 2026-12-02, the finalizer ran after upstream failures and recorded FAILURE.
# MAGIC
# MAGIC ### 4.2 How a run starts — `pipeline_setup`
# MAGIC
# MAGIC 1. **Job-only gate:** requires a numeric `JOB_RUN_ID` supplied by the Job (`{{job.run_id}}`); it rejects unresolved placeholders and refuses manual/standalone execution with a clear error.
# MAGIC 2. **Parameter validation:** `BATCH_ID` must match `YYYYMMDD_HHMMSS`; `AS_OF_DATE` must parse as a date; `RUN_MODE` must be `FULL_REFRESH`. Validation happens before any write.
# MAGIC 3. **Run ID generation:** a fresh `PIPELINE_RUN_ID` of the form `LG_YYYYMMDD_HHMMSS_<microseconds>` (UTC), collision-checked against `pipeline_run_audit`.
# MAGIC 4. **Parent run record:** `start_pipeline_run()` writes exactly one `STARTED` row to `pipeline_run_audit`.
# MAGIC 5. **Task values:** publishes `PIPELINE_RUN_ID`, `BATCH_ID`, `AS_OF_DATE`, `RUN_MODE` for downstream tasks.
# MAGIC
# MAGIC ### 4.3 How a run finishes — `pipeline_finalize`
# MAGIC
# MAGIC 1. Retrieves the Databricks run through the Jobs API (`jobs.get_run` on `JOB_RUN_ID`).
# MAGIC 2. Inspects the **five upstream task keys** on both `life_cycle_state` and `result_state`. Only `TERMINATED` + `SUCCESS` pairs are accepted; FAILED, SKIPPED, `UPSTREAM_*`, missing or unknown states fail the run.
# MAGIC 3. Enforces the quality gates (see §5.4).
# MAGIC 4. Finalises the parent record to `SUCCESS` or `FAILED` (with an enumerated `error_message`), then raises a `RuntimeError` on failure so the finalizer task itself shows FAILED in the Jobs UI.
# MAGIC
# MAGIC ### 4.4 Triggering a manual run (the only supported method)
# MAGIC
# MAGIC 1. In the Databricks workspace, open **Jobs** and select `LoanGuard_Pipeline` (ID `963327273507276`).
# MAGIC 2. Click **Run now** — this uses the frozen defaults. (Parameters can be reviewed via *Run with different parameters*; the frozen values are the verified ones.)
# MAGIC 3. Open the run page from the **Runs** list to watch task states in real time.
# MAGIC 4. The equivalent programmatic trigger used during productionization was `POST /api/2.1/jobs/run-now` with `{"job_id": 963327273507276}`.
# MAGIC
# MAGIC **Trigger discipline:** start exactly one run at a time, wait for it to finish, and never use a second run as a "retry" — each run creates its own parent record and `PIPELINE_RUN_ID`.

# COMMAND ----------

# DBTITLE 1,Runbook — Data Quality and Validation
# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 5. Data Quality and Validation
# MAGIC
# MAGIC ### 5.1 The shared check-recording framework
# MAGIC
# MAGIC Both validation layers call a single shared function, `record_check_result()`, defined in `09_Production_Hardening/02_Shared_DQ_Framework` and loaded via `%run`. For every executed check it appends one row to `workspace.audit.pipeline_quality_audit` — capturing pipeline run ID, batch ID, layer, step, table, check name, category, expected vs actual value, failed-record count, status, severity and execution timestamp — and **raises an exception if the audit write itself fails**, so no check can silently go unrecorded.
# MAGIC
# MAGIC ### 5.2 Silver — 44 checks
# MAGIC
# MAGIC `01_Silver_Data_Transformation` validates each of the six entities before persisting it: data types and null handling, primary-key uniqueness, foreign-key relationships across entities, business and chronology rules, and a final cross-layer reconciliation. Each executed check is recorded with `layer = 'SILVER'`. A fully successful Silver pass writes exactly **44 PASSED records**.
# MAGIC
# MAGIC ### 5.3 Gold — 41 checks
# MAGIC
# MAGIC `01_Gold_Layer_Validation` runs **41 checks** covering: table inventory (all 12 Gold tables exist), primary-key uniqueness, foreign-key integrity between facts and dimensions, financial reconciliation (aggregates vs underlying facts), reporting-date consistency, and batch lineage. Each is recorded with `layer = 'GOLD'`. A fully successful Gold pass writes exactly **41 PASSED records**.
# MAGIC
# MAGIC ### 5.4 Layer-scoped duplicate-record guards
# MAGIC
# MAGIC At the top of each validation flow (Silver cell 4, Gold validation cell 3) a guard counts existing `pipeline_quality_audit` records for the current `PIPELINE_RUN_ID` **and its own layer**. If records already exist, the task raises with a message stating the run ID and the record count, and writes nothing. This prevents partial re-execution from double-recording checks for a run. The guards are deliberately scoped to `layer = 'SILVER'` / `layer = 'GOLD'`: Silver's 44 records do not trip Gold's guard, so both layers can record under one parent run — exactly what happens in a normal full run.
# MAGIC
# MAGIC ### 5.5 The finalizer's exact quality-gate requirements
# MAGIC
# MAGIC `pipeline_finalize` marks a run SUCCESS only if **all** of the following hold; any violation finalises the parent as FAILED with an enumerated error message:
# MAGIC
# MAGIC 1. Every one of the five upstream tasks is `TERMINATED` **and** `SUCCESS` (both states checked, fail-closed for anything else).
# MAGIC 2. A parent run record exists for the `PIPELINE_RUN_ID` with matching `batch_id` and `as_of_date`, and is still `STARTED` (double-finalisation refused).
# MAGIC 3. **Exactly 44** quality records exist for the run with `layer = 'SILVER'` — no more, no fewer — and **exactly 41** with `layer = 'GOLD'`.
# MAGIC 4. All 85 quality records are `PASSED` (any FAILED/other status fails the run).
# MAGIC 5. All quality records' `batch_id` values equal the run's `BATCH_ID`.
# MAGIC
# MAGIC Because the counts must be exact, a run that skips validation, re-runs a layer under the same run ID, or mixes batches cannot accidentally pass. Success is confirmed by explicit verification, never inferred.

# COMMAND ----------

# DBTITLE 1,Runbook — Audit and Monitoring
# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 6. Audit and Monitoring
# MAGIC
# MAGIC All audit tables live in `workspace.audit`. Their write semantics differ per table:
# MAGIC
# MAGIC * `bronze_ingestion_audit` — batch-scoped `DELETE` followed by append: re-ingesting a batch replaces that batch's rows rather than accumulating new ones.
# MAGIC * `pipeline_run_audit` — setup inserts one `STARTED` record; the finalizer updates it to `SUCCESS` or `FAILED`.
# MAGIC * `pipeline_step_audit` — lifecycle updates use `MERGE` (currently unused by the Job — see §9).
# MAGIC * `pipeline_quality_audit` — append-only: one row per executed check, never updated or deleted.
# MAGIC
# MAGIC Historical records are never modified or removed outside a pipeline run — the only rewrite is `bronze_ingestion_audit`'s batch-scoped replacement when a later run re-ingests the same batch.
# MAGIC
# MAGIC ### 6.1 Audit tables
# MAGIC
# MAGIC | Table | One row per… | Key columns | Current content (verified 2026-12-03) |
# MAGIC |---|---|---|---|
# MAGIC | `bronze_ingestion_audit` | Dataset ingested per batch (batch-scoped DELETE + append) | `batch_id`, `dataset_name`, `target_table`, `row_count`, `status`, `execution_timestamp` | 18 rows — 3 batches x 6 datasets, all SUCCESS |
# MAGIC | `pipeline_run_audit` | Complete pipeline execution (inserted `STARTED`, updated to a final status by the finalizer) | `pipeline_run_id`, `batch_id`, `as_of_date`, `run_mode`, `overall_status`, `started_at`, `completed_at`, `duration_seconds`, `triggered_by`, `error_message` | 5 rows — 2 SUCCESS standalone, 2 FAILED, 1 SUCCESS orchestrated |
# MAGIC | `pipeline_step_audit` | (unused) Individual step (MERGE-based lifecycle updates) | `step_name`, `layer`, `source_table`, `target_table`, `input_rows`, `output_rows`, `rejected_rows`, `status`, `error_class`… | 0 rows — the Job does not write step records (see §9) |
# MAGIC | `pipeline_quality_audit` | Executed DQ check | `pipeline_run_id`, `batch_id`, `layer`, `step_name`, `table_name`, `check_name`, `check_category`, `expected_value`, `actual_value`, `failed_records`, `status`, `severity`, `executed_at` | 214 rows — 85 historical, 44 run-2 Silver, 85 run-3 (44 SILVER + 41 GOLD, all PASSED) |
# MAGIC
# MAGIC ### 6.2 Standard investigation sequence for a run
# MAGIC
# MAGIC **Step 1 — Parent run status.** Start from the newest parent record:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT pipeline_run_id, batch_id, as_of_date, run_mode, overall_status,
# MAGIC        duration_seconds, triggered_by, error_message
# MAGIC FROM workspace.audit.pipeline_run_audit
# MAGIC ORDER BY created_at DESC;
# MAGIC ```
# MAGIC
# MAGIC If `overall_status = 'FAILED'`, `error_message` enumerates the exact problems (failing task, quality-count mismatches, batch mismatches) — read it before anything else.
# MAGIC
# MAGIC **Step 2 — Quality summary for the run.**
# MAGIC
# MAGIC ```sql
# MAGIC SELECT layer, status, COUNT(*) AS records
# MAGIC FROM workspace.audit.pipeline_quality_audit
# MAGIC WHERE pipeline_run_id = '<PIPELINE_RUN_ID>'
# MAGIC GROUP BY layer, status
# MAGIC ORDER BY layer;
# MAGIC ```
# MAGIC
# MAGIC Expected for a healthy run: SILVER 44 PASSED, GOLD 41 PASSED.
# MAGIC
# MAGIC **Step 3 — Drill into non-PASSED checks.**
# MAGIC
# MAGIC ```sql
# MAGIC SELECT layer, table_name, check_name, check_category,
# MAGIC        expected_value, actual_value, failed_records, status, severity, error_message
# MAGIC FROM workspace.audit.pipeline_quality_audit
# MAGIC WHERE pipeline_run_id = '<PIPELINE_RUN_ID>'
# MAGIC   AND status <> 'PASSED'
# MAGIC ORDER BY executed_at;
# MAGIC ```
# MAGIC
# MAGIC **Step 4 — Bronze ingestion for the batch.**
# MAGIC
# MAGIC ```sql
# MAGIC SELECT dataset_name, target_table, row_count, status, execution_timestamp
# MAGIC FROM workspace.audit.bronze_ingestion_audit
# MAGIC WHERE batch_id = '<BATCH_ID>'
# MAGIC ORDER BY dataset_name;
# MAGIC ```
# MAGIC
# MAGIC Expected for the frozen batch: six datasets, counts 200 / 260 / 180 / 1,080 / 1,244 / 258, all SUCCESS.
# MAGIC
# MAGIC **Step 5 — Cross-check the Job UI.** Audit tables tell you what the pipeline recorded; the Jobs run page shows what Databricks observed (task states, durations, logs). Both should agree — a mismatch is itself a finding.
# MAGIC
# MAGIC ### 6.3 Monitoring notes
# MAGIC
# MAGIC * There is no automated alerting; monitoring is manual (§9).
# MAGIC * Expected audit growth from a fully successful orchestrated run: **one parent run record and 85 quality records** (44 SILVER + 41 GOLD). Bronze audit rows change only when a batch is (re-)ingested — because of DELETE-by-batch + append, re-ingesting the same batch replaces that batch's six rows rather than adding six more.
# MAGIC * Failed runs may add fewer quality records, depending on which validation tasks completed before the failure.
# MAGIC * The `pipeline_step_audit` table intentionally remains empty (§9).

# COMMAND ----------

# DBTITLE 1,Runbook — Failure Handling and Recovery
# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 7. Failure Handling and Recovery
# MAGIC
# MAGIC The procedure below is not theoretical — it was executed and proven on the two failed runs of 2026-12-02.
# MAGIC
# MAGIC ### 7.1 Investigate — in this order
# MAGIC
# MAGIC 1. **Jobs run page.** Open Jobs -> `LoanGuard_Pipeline` -> Runs -> the failed run. The task list shows which task failed and which were skipped (downstream tasks skip automatically on an upstream failure; the finalizer still runs because of `ALL_DONE`).
# MAGIC 2. **Task output and traceback.** Click the failed task to open its output — the exception and traceback are shown in the task log. Programmatically, the Jobs API `runs/get` gives task states, and the run-output endpoint returns the error/traceback for the failed task. This is how both real root causes were found: a Python `SyntaxError` (Bronze, cell 8) and a guard error naming run ID and record count (Gold validation).
# MAGIC 3. **Parent-run error message.** The finalizer writes an enumerated diagnosis into `pipeline_run_audit.error_message` (failing task name, quality-count expectations, batch mismatches). Query it per §6.2 Step 1.
# MAGIC 4. **Quality audit.** Check §6.2 Steps 2-3 to see which checks (if any) recorded before the failure and whether any are non-PASSED.
# MAGIC
# MAGIC **Troubleshooting principle (preserved from the original runbook):** always investigate the earliest layer where the discrepancy appears — a Gold mismatch is checked against Silver before touching Gold logic; never change validated upstream data to fix a downstream symptom.
# MAGIC
# MAGIC ### 7.2 Correct safely
# MAGIC
# MAGIC 1. Fix **only** the defective cell(s) in the affected notebook — no collateral edits, no parameter changes, no Job changes.
# MAGIC 2. Read the cell back and diff against the intended minimal change.
# MAGIC 3. Compile-check **every** Python cell of that notebook (e.g. `compile(cell_source, '<cell>', 'exec')`) without executing anything.
# MAGIC 4. Re-check that nothing else changed: same batch, same tables, same audit state.
# MAGIC
# MAGIC ### 7.3 Recover with a fresh run
# MAGIC
# MAGIC Trigger **exactly one** new manual Job run (§4.4). Setup generates a **new `PIPELINE_RUN_ID`**, which is what makes recovery safe:
# MAGIC
# MAGIC * The layer-scoped guards allow both layers to record under the new run ID (they only refuse re-recording under an existing one).
# MAGIC * Bronze re-ingestion is idempotent: tables are rebuilt for the frozen batch and the Bronze audit is DELETE-by-batch + append, so the batch ends with exactly six fresh audit rows.
# MAGIC * Silver and Gold rebuild the same tables with `mode("overwrite")`; table row counts after a re-run are identical to the previous run (verified across all three production runs).
# MAGIC * The finalizer independently re-verifies task states and all 85 checks before declaring SUCCESS.
# MAGIC
# MAGIC ### 7.4 Never delete or edit failed audit history
# MAGIC
# MAGIC Never delete or modify historical failed records. The primary reason is **audit integrity and traceability**: failed parent records and their error messages are the truthful operational history of the system — deleting or rewriting them would falsify that history and hide root causes. Note that deleting an old failed parent record would not, by itself, break a future run's finalizer: the finalizer's requirement is that **its own current run's** parent record exists and is still in `STARTED` status before finalisation. Both FAILED records from 2026-12-02 are deliberately preserved for their traceability value.
# MAGIC
# MAGIC ### 7.5 Never recover by manually running notebooks
# MAGIC
# MAGIC Manual execution is **not** a recovery path:
# MAGIC
# MAGIC * `pipeline_setup` refuses standalone execution — it requires a Job-supplied `JOB_RUN_ID`, so a manual run cannot even start a valid parent record.
# MAGIC * Task-value propagation (`PIPELINE_RUN_ID`, batch, as-of date) only exists inside a Job run; manual cells would run with unverified widget values.
# MAGIC * Guards and audits are keyed to `PIPELINE_RUN_ID` — manual writes would either be refused or land outside any parent run's accounting.
# MAGIC * Some notebooks are attached to a SQL warehouse in the editor context, where their Python cells cannot execute at all (observed with the Gold validation notebook).
# MAGIC
# MAGIC The only supported execution and recovery path is a fresh manual **Job** run.

# COMMAND ----------

# DBTITLE 1,Runbook — Safeguards, Limitations, Latest Verified Execution
# MAGIC %md
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 8. Operational Safeguards
# MAGIC
# MAGIC These properties are configured in the Job and enforced by the notebooks — do not change them casually:
# MAGIC
# MAGIC | Safeguard | Value / behaviour | Why it matters |
# MAGIC |---|---|---|
# MAGIC | **Zero retries** | `max_retries = 0`, `retry_on_timeout = false`, serverless auto-optimization disabled | No hidden second attempt can silently duplicate writes or mask a real failure; a failure is surfaced immediately |
# MAGIC | **Single concurrent run** | `max_concurrent_runs = 1` | Two pipelines writing the same frozen batch concurrently could interleave writes and audits |
# MAGIC | **Manual trigger only** | No schedule, no trigger | Every execution is a deliberate operator action, fully auditable; no unattended runs |
# MAGIC | **FULL_REFRESH semantics** | Every run rebuilds Bronze, Silver and Gold from the frozen batch; Silver/Gold use overwrite writes | Deterministic, idempotent output — a re-run of the same batch produces identical tables |
# MAGIC | **Frozen batch / reporting date** | `BATCH_ID = 20261104_055641`, `AS_OF_DATE = 2026-11-02`, `RUN_MODE = FULL_REFRESH` | Single authoritative snapshot; changing these is a deliberate configuration decision, not a routine option |
# MAGIC | **No incremental mode** | Not implemented | Every run is a full rebuild; there is no partial processing of changed records |
# MAGIC | **Job-only entry** | Setup rejects standalone/manual execution | The pipeline cannot run outside its audited, parameterised context |
# MAGIC | **Layer-scoped guards** | Silver/Gold refuse to re-record under an existing run ID | Prevents double-counted quality records; forces a clean run for re-recording |
# MAGIC | **Truthful audit trail** | Per-table semantics: `pipeline_run_audit` inserts `STARTED`, then the finalizer updates it to a final status; `pipeline_quality_audit` is append-only; `bronze_ingestion_audit` is batch-scoped DELETE + append | Run outcomes and quality history stay verifiable; run and quality history is never modified after a run completes |
# MAGIC | **Fail-closed finalizer** | `ALL_DONE` + dual-state task inspection + exact quality counts | A run is SUCCESS only when every check explicitly verifies; everything else fails |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 9. Known Limitations and Future Improvements
# MAGIC
# MAGIC The following are **verified current limitations** — none of the listed improvements exist yet:
# MAGIC
# MAGIC * **Step-level audit is unused.** `pipeline_step_audit` exists (created with the audit framework) and the lifecycle functions include step-level functions, but the Job's notebooks do not call them; the table has 0 rows. Per-step observability comes only from the Jobs UI and the quality audit.
# MAGIC * **Manual scheduling.** There is no schedule — someone must trigger every run by hand. No alerting or monitoring exists either.
# MAGIC * **Single frozen snapshot.** One batch, one reporting date, FULL_REFRESH only. No historical snapshots are retained; re-running replaces the previous build of the same batch. There is no incremental mode.
# MAGIC * **Curated views are outside the Job.** The five `vw_*` views and their validation (26 checks) are a separate, manual workflow; the orchestrated pipeline's quality gates do not cover them.
# MAGIC * **Source generation is separate.** New batches require a controlled manual generation run plus deliberate changes to the frozen parameters — there is no automated end-to-end path from source generation to reporting.
# MAGIC * **Dashboard exists but is separate from the Job.** A LoanGuard AI/BI Dashboard asset exists in the workspace; it is **not** one of the six Job tasks, and automated dashboard refresh or downstream integration has not been verified. Reporting from the pipeline's perspective is via SQL views/queries only.
# MAGIC * **Transient failures require a fresh manual run.** With retries disabled, even an intermittent serverless hiccup fails the run deliberately; recovery is a new run with a new `PIPELINE_RUN_ID`.
# MAGIC * **Synthetic data only.** This is a demonstration project on a synthetic lending dataset — it is not deployed against a real banking production environment.
# MAGIC
# MAGIC **Candidate future improvements** (not implemented — do not assume they exist): schedule-based execution, alerting on run status, enabling step-level audit, incremental ingestion, multi-batch lineage, historical snapshot management, dashboard integration, and expanding quality coverage to the curated views.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 10. Latest Verified Execution
# MAGIC
# MAGIC ### 10.1 Successful full pipeline run (2026-12-02)
# MAGIC
# MAGIC | Item | Value |
# MAGIC |---|---|
# MAGIC | Job run ID | `1049578913548316` |
# MAGIC | PIPELINE_RUN_ID | `LG_20261202_093843_396713` |
# MAGIC | Batch | `20261104_055641` |
# MAGIC | Reporting date | `2026-11-02` |
# MAGIC | Run mode | `FULL_REFRESH` (manual trigger) |
# MAGIC | Result | **SUCCESS** — 6 of 6 tasks `TERMINATED/SUCCESS` |
# MAGIC | Quality checks | 44 Silver + 41 Gold = 85, all `PASSED` |
# MAGIC | Duration | ~473.3 seconds |
# MAGIC
# MAGIC Verification evidence for this run (reproduce with §6.2 queries): parent record SUCCESS with no error message; 44 SILVER + 41 GOLD records for `LG_20261202_093843_396713`, all PASSED, batch IDs matching; 6 bronze audit rows for the batch; all 24 Bronze/Silver/Gold table row counts at their expected frozen values.
# MAGIC
# MAGIC ### 10.2 Parent-run history (as of 2026-12-03)
# MAGIC
# MAGIC | PIPELINE_RUN_ID | Status | Note |
# MAGIC |---|---|---|
# MAGIC | `LG_20261127_141223_899932` | SUCCESS | Standalone Gold validation run (pre-Job, ad hoc) |
# MAGIC | `LG_20261130_074947_578133` | SUCCESS | Standalone Silver validation run (pre-Job, ad hoc) |
# MAGIC | `LG_20261202_085537_706390` | FAILED | First orchestrated run — Bronze syntax error (fixed, history preserved) |
# MAGIC | `LG_20261202_092011_495385` | FAILED | Second orchestrated run — Gold duplicate-guard not layer-scoped (fixed, history preserved) |
# MAGIC | `LG_20261202_093843_396713` | SUCCESS | Third orchestrated run — full pipeline, all gates passed |
# MAGIC
# MAGIC Total quality records: 214 (85 historical + 44 run-2 Silver + 85 run-3).
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC *Runbook updated 2026-12-03 to reflect the productionized orchestrated pipeline. It supersedes the pre-orchestration version of this document; the source-management rules, layer responsibilities and troubleshooting principles from that version are preserved in §3.2 and §7.*

# COMMAND ----------

