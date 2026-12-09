# Databricks notebook source
# DBTITLE 1,End-to-End Architecture — Title and Reading Guide
# MAGIC %md
# MAGIC # LoanGuard — End-to-End Architecture
# MAGIC
# MAGIC **Deliverable 1 of 8 — Final Project Delivery** (`LoanGuard/08_Project_Delivery/`)  
# MAGIC
# MAGIC **Project:** LoanGuard — Lending Portfolio Risk & Delinquency Monitoring Platform  
# MAGIC **Platform:** Databricks — Unity Catalog, PySpark, Spark SQL, Delta Lake, Jobs orchestration  
# MAGIC **Data classification:** Synthetic / demonstration dataset — **not** a deployed real-banking production environment  
# MAGIC **Authoritative batch:** `20261104_055641` · **Reporting date:** `2026-11-02`  
# MAGIC **Architecture status:** implemented and verified — reflects the productionized system as validated by orchestrated Job run `1049578913548316` (PIPELINE_RUN_ID `LG_20261202_093843_396713`, 2026-12-02: six of six tasks SUCCESS, 44 Silver + 41 Gold quality checks all PASSED)
# MAGIC
# MAGIC ### How to read the diagram
# MAGIC
# MAGIC * **Solid arrows** — data flow: source files through the medallion layers to curated analytics and reporting.
# MAGIC * **Thick arrows** — orchestration: the six-task sequence of the Databricks Job `LoanGuard_Pipeline`; the finalizer runs `run_if: ALL_DONE` and depends on all five upstream tasks.
# MAGIC * **Dotted arrows** — data-quality and audit relationships: which components write, use or enforce the audit tables in `workspace.audit`.
# MAGIC
# MAGIC Every element in the diagram is implemented in the workspace — no planned or hypothetical components are shown.

# COMMAND ----------

# DBTITLE 1,Canonical Architecture Definition — Mermaid Source
# MAGIC %md
# MAGIC ## Canonical Architecture Definition — Mermaid Source
# MAGIC
# MAGIC Databricks notebook Markdown cells render basic Markdown, images, equations and links, but **do not render Mermaid code blocks** — the block below therefore displays as source. It is preserved unchanged as the **canonical, machine-readable definition** of the architecture. The visually rendered equivalent is provided in the next cell as inline SVG (`displayHTML`) — run that cell to display the diagram.
# MAGIC
# MAGIC ```mermaid
# MAGIC flowchart TB
# MAGIC
# MAGIC     %% ==================== 1. ORCHESTRATION ====================
# MAGIC     subgraph ORCH["ORCHESTRATION — Databricks Job: LoanGuard_Pipeline · ID 963327273507276<br/>serverless compute · manual trigger only · zero retries · single concurrent run"]
# MAGIC         direction LR
# MAGIC         T1["Task 1 · pipeline_setup<br/>validate parameters · generate PIPELINE_RUN_ID<br/>insert STARTED parent run record"]
# MAGIC         T2["Task 2 · bronze_ingestion<br/>ingest the frozen batch into Bronze"]
# MAGIC         T3["Task 3 · silver_transformation<br/>clean · standardise · validate<br/>44 SILVER quality checks"]
# MAGIC         T4["Task 4 · gold_analytics<br/>build the 12 Gold tables"]
# MAGIC         T5["Task 5 · gold_validation<br/>41 GOLD quality checks"]
# MAGIC         T6["Task 6 · pipeline_finalize<br/>fail-closed: verifies all five task states<br/>and the 44 + 41 quality gates<br/>closes the parent run SUCCESS or FAILED"]
# MAGIC         T1 ==> T2
# MAGIC         T2 ==> T3
# MAGIC         T3 ==> T4
# MAGIC         T4 ==> T5
# MAGIC         T1 ==>|ALL_DONE| T6
# MAGIC         T2 ==>|ALL_DONE| T6
# MAGIC         T3 ==>|ALL_DONE| T6
# MAGIC         T4 ==>|ALL_DONE| T6
# MAGIC         T5 ==>|ALL_DONE| T6
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== 2. SOURCE LAYER ====================
# MAGIC     subgraph SRC["SOURCE LAYER — synthetic demonstration data · frozen batch 20261104_055641"]
# MAGIC         SRC1["Six synthetic lending CSV datasets<br/>customers (200) · loan_applications (260) · loan_accounts (180)<br/>emi_schedule (1080) · loan_repayments (1244) · collections (258)<br/>3222 records in total · not real banking data"]
# MAGIC         SRC2["Unity Catalog landing volume<br/>workspace.default.loanguard_source<br/>/Volumes/workspace/default/loanguard_source/landing/"]
# MAGIC         SRC1 --> SRC2
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== 3. BRONZE LAYER ====================
# MAGIC     subgraph BRZ["BRONZE LAYER — Unity Catalog schema workspace.bronze"]
# MAGIC         B1["Six raw Delta tables · one per source entity<br/>batch-stamped with _batch_id<br/>rebuilt from the frozen batch on every run"]
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== 4. SILVER LAYER ====================
# MAGIC     subgraph SLV["SILVER LAYER — Unity Catalog schema workspace.silver"]
# MAGIC         S1["Six cleaned, typed and standardised Delta tables<br/>validated before persisting · 44 quality checks per run"]
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== 5. GOLD LAYER ====================
# MAGIC     subgraph GLD["GOLD LAYER — Unity Catalog schema workspace.gold · 12 tables"]
# MAGIC         G1["3 dimensions<br/>dim_customer · dim_loan · dim_date"]
# MAGIC         G2["4 facts<br/>fact_repayment · fact_emi_delinquency<br/>fact_collection_activity · fact_loan_performance"]
# MAGIC         G3["5 aggregates<br/>gold_portfolio_summary · gold_delinquency_summary<br/>gold_monthly_repayment_summary<br/>gold_collection_activity_summary<br/>gold_collection_risk_summary"]
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== 6. CURATED ANALYTICS ====================
# MAGIC     subgraph CUR["CURATED ANALYTICS — workspace.gold · manual workflow · NOT part of the orchestrated Job"]
# MAGIC         C1["Five curated SQL views<br/>vw_customer_360 · vw_portfolio_kpis · vw_collection_priority<br/>vw_loan_risk_profile · vw_repayment_performance"]
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== 7. DATA QUALITY AND AUDIT ====================
# MAGIC     subgraph AUD["DATA QUALITY AND AUDIT — Unity Catalog schema workspace.audit"]
# MAGIC         DQ["Shared DQ framework<br/>record_check_result() · one audit row per executed check<br/>raises if the audit write itself fails"]
# MAGIC         A1["bronze_ingestion_audit<br/>batch-scoped DELETE + append"]
# MAGIC         A2["pipeline_run_audit<br/>STARTED record · finalizer updates<br/>to SUCCESS or FAILED"]
# MAGIC         A3["pipeline_step_audit<br/>MERGE lifecycle updates<br/>currently unused by the Job"]
# MAGIC         A4["pipeline_quality_audit<br/>append-only · 44 SILVER + 41 GOLD<br/>quality records per run"]
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== 8. REPORTING ====================
# MAGIC     subgraph RPT["REPORTING — separate from the orchestrated Job"]
# MAGIC         R1["LoanGuard – Portfolio Risk & Collections Dashboard<br/>existing AI/BI dashboard asset · manual viewing<br/>no automated refresh or downstream integration verified"]
# MAGIC         R2["SQL analytics notebooks<br/>exploratory analysis · curated-view validation"]
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== DATA FLOW ====================
# MAGIC     SRC2 --> B1
# MAGIC     B1 --> S1
# MAGIC     S1 --> G1
# MAGIC     S1 --> G2
# MAGIC     G2 --> G3
# MAGIC     G2 --> C1
# MAGIC     G3 --> C1
# MAGIC     C1 --> R1
# MAGIC     G3 --> R1
# MAGIC     C1 --> R2
# MAGIC     G3 --> R2
# MAGIC
# MAGIC     %% ==================== AUDIT AND DATA QUALITY ====================
# MAGIC     B1 -.->|"per-batch ingestion records"| A1
# MAGIC     T3 -.->|"runs checks via"| DQ
# MAGIC     T5 -.->|"runs checks via"| DQ
# MAGIC     DQ -.->|"appends each executed check"| A4
# MAGIC     T1 -.->|"inserts STARTED"| A2
# MAGIC     T6 -.->|"updates final status"| A2
# MAGIC     T6 -.->|"enforces exact 44 / 41 counts · all PASSED"| A4
# MAGIC
# MAGIC     %% ==================== LEGEND ====================
# MAGIC     subgraph LEGEND["How to read this diagram"]
# MAGIC         direction LR
# MAGIC         LG1["data flow"] --> LG2["target"]
# MAGIC         LG3["orchestration"] ==> LG4["task"]
# MAGIC         LG5["audit / data quality"] -.-> LG6["record"]
# MAGIC     end
# MAGIC
# MAGIC     %% ==================== STYLING ====================
# MAGIC     classDef orchTask fill:#f3e5f5,stroke:#9c27b0,stroke-width:1.5px
# MAGIC     classDef srcNode fill:#e3f2fd,stroke:#1976d2
# MAGIC     classDef layerNode fill:#e8f5e9,stroke:#388e3c
# MAGIC     classDef curatedNode fill:#e0f2f1,stroke:#00796b
# MAGIC     classDef auditNode fill:#fff8e1,stroke:#f57c00
# MAGIC     classDef rptNode fill:#fce4ec,stroke:#c2185b
# MAGIC     classDef legendNode fill:#fafafa,stroke:#9e9e9e
# MAGIC
# MAGIC     class T1,T2,T3,T4,T5,T6 orchTask
# MAGIC     class SRC1,SRC2 srcNode
# MAGIC     class B1,S1,G1,G2,G3 layerNode
# MAGIC     class C1 curatedNode
# MAGIC     class DQ,A1,A2,A3,A4 auditNode
# MAGIC     class R1,R2 rptNode
# MAGIC     class LG1,LG2,LG3,LG4,LG5,LG6 legendNode
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Rendered Architecture Diagram (SVG)
# Rendered architecture diagram (inline SVG) — visual rendering of the canonical Mermaid source above.
# Databricks notebook Markdown does not render Mermaid blocks; displayHTML is the documented way to
# render HTML/SVG in a notebook. This cell performs no data access and touches no pipeline or audit state:
# it only draws the already-verified architecture. Re-run this cell to display the diagram.

import xml.etree.ElementTree as ET  # well-formedness guard: raises here if the SVG were ever malformed

svg = '''<svg viewBox="0 0 1500 1560" width="1500" style="max-width:100%;height:auto;background:#ffffff" xmlns="http://www.w3.org/2000/svg" font-family="Helvetica,Arial,sans-serif">
<defs>
<marker id="aData" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#1565c0"/></marker>
<marker id="aOrch" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#6a1b9a"/></marker>
<marker id="aAudit" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#ef6c00"/></marker>
</defs>
<g fill="#333333">

<!-- ==================== 1. ORCHESTRATION ==================== -->
<rect x="40" y="20" width="1420" height="270" rx="10" fill="#faf5ff" stroke="#9c27b0" stroke-width="1.8"/>
<text x="56" y="46" font-size="13" font-weight="bold" fill="#4a148c">ORCHESTRATION — Databricks Job: LoanGuard_Pipeline · ID 963327273507276</text>
<text x="56" y="66" font-size="11" fill="#6a1b9a">serverless compute · manual trigger only · zero retries · single concurrent run</text>
<rect x="60" y="90" width="190" height="130" rx="8" fill="#ffffff" stroke="#9c27b0"/>
<text x="155" y="112" text-anchor="middle" font-size="12" font-weight="bold" fill="#4a148c">1 · pipeline_setup</text>
<text x="155" y="132" text-anchor="middle" font-size="10.5">validate parameters</text>
<text x="155" y="148" text-anchor="middle" font-size="10.5">generate PIPELINE_RUN_ID</text>
<text x="155" y="164" text-anchor="middle" font-size="10.5">insert STARTED</text>
<text x="155" y="180" text-anchor="middle" font-size="10.5">parent run record</text>
<rect x="302" y="90" width="190" height="130" rx="8" fill="#ffffff" stroke="#9c27b0"/>
<text x="397" y="112" text-anchor="middle" font-size="12" font-weight="bold" fill="#4a148c">2 · bronze_ingestion</text>
<text x="397" y="132" text-anchor="middle" font-size="10.5">ingest the frozen batch</text>
<text x="397" y="148" text-anchor="middle" font-size="10.5">into Bronze tables</text>
<rect x="544" y="90" width="190" height="130" rx="8" fill="#ffffff" stroke="#9c27b0"/>
<text x="639" y="112" text-anchor="middle" font-size="12" font-weight="bold" fill="#4a148c">3 · silver_transformation</text>
<text x="639" y="132" text-anchor="middle" font-size="10.5">clean · standardise · validate</text>
<text x="639" y="148" text-anchor="middle" font-size="10.5">44 SILVER quality checks</text>
<rect x="786" y="90" width="190" height="130" rx="8" fill="#ffffff" stroke="#9c27b0"/>
<text x="881" y="112" text-anchor="middle" font-size="12" font-weight="bold" fill="#4a148c">4 · gold_analytics</text>
<text x="881" y="132" text-anchor="middle" font-size="10.5">build the 12 Gold tables</text>
<rect x="1028" y="90" width="190" height="130" rx="8" fill="#ffffff" stroke="#9c27b0"/>
<text x="1123" y="112" text-anchor="middle" font-size="12" font-weight="bold" fill="#4a148c">5 · gold_validation</text>
<text x="1123" y="132" text-anchor="middle" font-size="10.5">41 GOLD quality checks</text>
<rect x="1270" y="90" width="190" height="130" rx="8" fill="#ffffff" stroke="#9c27b0"/>
<text x="1365" y="112" text-anchor="middle" font-size="12" font-weight="bold" fill="#4a148c">6 · pipeline_finalize</text>
<text x="1365" y="132" text-anchor="middle" font-size="10.5">fail-closed: verifies all</text>
<text x="1365" y="148" text-anchor="middle" font-size="10.5">five task states and</text>
<text x="1365" y="164" text-anchor="middle" font-size="10.5">44 + 41 quality gates;</text>
<text x="1365" y="180" text-anchor="middle" font-size="10.5">closes run SUCCESS/FAILED</text>
<path d="M 250 155 H 292" stroke="#6a1b9a" stroke-width="3.5" fill="none" marker-end="url(#aOrch)"/>
<path d="M 492 155 H 534" stroke="#6a1b9a" stroke-width="3.5" fill="none" marker-end="url(#aOrch)"/>
<path d="M 734 155 H 776" stroke="#6a1b9a" stroke-width="3.5" fill="none" marker-end="url(#aOrch)"/>
<path d="M 976 155 H 1018" stroke="#6a1b9a" stroke-width="3.5" fill="none" marker-end="url(#aOrch)"/>
<path d="M 155 220 V 262" stroke="#6a1b9a" stroke-width="3.5" fill="none"/>
<path d="M 397 220 V 262" stroke="#6a1b9a" stroke-width="3.5" fill="none"/>
<path d="M 639 220 V 262" stroke="#6a1b9a" stroke-width="3.5" fill="none"/>
<path d="M 881 220 V 262" stroke="#6a1b9a" stroke-width="3.5" fill="none"/>
<path d="M 1123 220 V 262" stroke="#6a1b9a" stroke-width="3.5" fill="none"/>
<path d="M 155 262 H 1365" stroke="#6a1b9a" stroke-width="3.5" fill="none"/>
<path d="M 1365 262 V 228" stroke="#6a1b9a" stroke-width="3.5" fill="none" marker-end="url(#aOrch)"/>
<text x="574" y="282" font-size="10.5" fill="#6a1b9a">run_if: ALL_DONE — pipeline_finalize depends on all five upstream tasks</text>

<!-- ==================== 2. SOURCE LAYER ==================== -->
<rect x="40" y="320" width="520" height="300" rx="10" fill="#e3f2fd" stroke="#1976d2" stroke-width="1.6"/>
<text x="56" y="346" font-size="13" font-weight="bold" fill="#0d47a1">SOURCE LAYER — synthetic demonstration data</text>
<text x="56" y="362" font-size="10.5" fill="#1565c0">frozen batch 20261104_055641 · reporting date 2026-11-02</text>
<rect x="60" y="378" width="500" height="118" rx="8" fill="#ffffff" stroke="#1976d2"/>
<text x="76" y="400" font-size="11" font-weight="bold" fill="#0d47a1">Six synthetic lending CSV datasets (not real banking data)</text>
<text x="76" y="420" font-size="10.5">customers (200) · loan_applications (260) · loan_accounts (180)</text>
<text x="76" y="438" font-size="10.5">emi_schedule (1080) · loan_repayments (1244) · collections (258)</text>
<text x="76" y="456" font-size="10.5">3,222 records in total</text>
<path d="M 310 496 V 520" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>
<rect x="60" y="526" width="500" height="70" rx="8" fill="#ffffff" stroke="#1976d2"/>
<text x="76" y="552" font-size="11" font-weight="bold" fill="#0d47a1">Unity Catalog landing volume — workspace.default.loanguard_source</text>
<text x="76" y="572" font-size="10.5">/Volumes/workspace/default/loanguard_source/landing/</text>

<!-- ==================== 3. BRONZE LAYER ==================== -->
<rect x="40" y="660" width="520" height="110" rx="10" fill="#e8f5e9" stroke="#388e3c" stroke-width="1.6"/>
<text x="56" y="686" font-size="13" font-weight="bold" fill="#1b5e20">BRONZE LAYER — workspace.bronze</text>
<text x="56" y="710" font-size="10.5">Six raw Delta tables · one per source entity · batch-stamped _batch_id</text>
<text x="56" y="728" font-size="10.5">rebuilt from the frozen batch on every run</text>

<!-- ==================== 4. SILVER LAYER ==================== -->
<rect x="40" y="810" width="520" height="110" rx="10" fill="#e8f5e9" stroke="#388e3c" stroke-width="1.6"/>
<text x="56" y="836" font-size="13" font-weight="bold" fill="#1b5e20">SILVER LAYER — workspace.silver</text>
<text x="56" y="860" font-size="10.5">Six cleaned · typed · standardised Delta tables</text>
<text x="56" y="878" font-size="10.5">validated before persisting · 44 quality checks per run</text>

<!-- ==================== 5. GOLD LAYER ==================== -->
<rect x="40" y="960" width="980" height="220" rx="10" fill="#e8f5e9" stroke="#388e3c" stroke-width="1.6"/>
<text x="56" y="986" font-size="13" font-weight="bold" fill="#1b5e20">GOLD LAYER — workspace.gold · 12 tables</text>
<rect x="60" y="1010" width="300" height="150" rx="8" fill="#ffffff" stroke="#388e3c"/>
<text x="76" y="1034" font-size="12" font-weight="bold" fill="#1b5e20">3 dimensions</text>
<text x="76" y="1056" font-size="10.5">dim_customer</text>
<text x="76" y="1074" font-size="10.5">dim_loan</text>
<text x="76" y="1092" font-size="10.5">dim_date</text>
<rect x="380" y="1010" width="290" height="150" rx="8" fill="#ffffff" stroke="#388e3c"/>
<text x="396" y="1034" font-size="12" font-weight="bold" fill="#1b5e20">4 facts</text>
<text x="396" y="1056" font-size="10.5">fact_repayment</text>
<text x="396" y="1074" font-size="10.5">fact_emi_delinquency</text>
<text x="396" y="1092" font-size="10.5">fact_collection_activity</text>
<text x="396" y="1110" font-size="10.5">fact_loan_performance</text>
<rect x="690" y="1010" width="320" height="150" rx="8" fill="#ffffff" stroke="#388e3c"/>
<text x="706" y="1034" font-size="12" font-weight="bold" fill="#1b5e20">5 aggregates</text>
<text x="706" y="1054" font-size="10.5">gold_portfolio_summary</text>
<text x="706" y="1070" font-size="10.5">gold_delinquency_summary</text>
<text x="706" y="1086" font-size="10.5">gold_monthly_repayment_summary</text>
<text x="706" y="1102" font-size="10.5">gold_collection_activity_summary</text>
<text x="706" y="1118" font-size="10.5">gold_collection_risk_summary</text>
<path d="M 360 1085 H 372" stroke="#1565c0" stroke-width="2" fill="none" marker-end="url(#aData)"/>
<path d="M 670 1085 H 682" stroke="#1565c0" stroke-width="2" fill="none" marker-end="url(#aData)"/>

<!-- ==================== 6. CURATED ANALYTICS ==================== -->
<rect x="40" y="1220" width="520" height="150" rx="10" fill="#e0f2f1" stroke="#00796b" stroke-width="1.6"/>
<text x="56" y="1246" font-size="13" font-weight="bold" fill="#004d40">CURATED ANALYTICS — workspace.gold</text>
<text x="56" y="1264" font-size="10.5" font-weight="bold" fill="#00796b">manual workflow · NOT part of the orchestrated Job</text>
<text x="56" y="1288" font-size="10.5">Five curated SQL views:</text>
<text x="56" y="1308" font-size="10.5">vw_customer_360 · vw_portfolio_kpis · vw_collection_priority</text>
<text x="56" y="1326" font-size="10.5">vw_loan_risk_profile · vw_repayment_performance</text>

<!-- ==================== 7. DATA QUALITY AND AUDIT ==================== -->
<rect x="1060" y="320" width="420" height="730" rx="10" fill="#fff8e1" stroke="#f57c00" stroke-width="1.6"/>
<text x="1076" y="348" font-size="13" font-weight="bold" fill="#e65100">DATA QUALITY &amp; AUDIT — workspace.audit</text>
<rect x="1080" y="370" width="380" height="110" rx="8" fill="#ffffff" stroke="#f57c00"/>
<text x="1096" y="394" font-size="11.5" font-weight="bold" fill="#e65100">Shared DQ framework — record_check_result()</text>
<text x="1096" y="414" font-size="10.5">one audit row per executed check</text>
<text x="1096" y="432" font-size="10.5">raises if the audit write itself fails</text>
<rect x="1080" y="510" width="380" height="110" rx="8" fill="#ffffff" stroke="#f57c00"/>
<text x="1096" y="534" font-size="11.5" font-weight="bold" fill="#e65100">pipeline_quality_audit</text>
<text x="1096" y="554" font-size="10.5">append-only · 44 SILVER + 41 GOLD</text>
<text x="1096" y="572" font-size="10.5">quality records per run</text>
<rect x="1080" y="650" width="380" height="120" rx="8" fill="#ffffff" stroke="#f57c00"/>
<text x="1096" y="674" font-size="11.5" font-weight="bold" fill="#e65100">pipeline_run_audit</text>
<text x="1096" y="694" font-size="10.5">setup inserts STARTED record</text>
<text x="1096" y="712" font-size="10.5">finalizer updates it to</text>
<text x="1096" y="730" font-size="10.5">SUCCESS or FAILED</text>
<rect x="1080" y="800" width="380" height="100" rx="8" fill="#ffffff" stroke="#f57c00"/>
<text x="1096" y="824" font-size="11.5" font-weight="bold" fill="#e65100">bronze_ingestion_audit</text>
<text x="1096" y="844" font-size="10.5">batch-scoped DELETE + append</text>
<text x="1096" y="862" font-size="10.5">one row per dataset per batch</text>
<rect x="1080" y="930" width="380" height="100" rx="8" fill="#f5f5f5" stroke="#bdbdbd" stroke-dasharray="5 4"/>
<text x="1096" y="954" font-size="11.5" font-weight="bold" fill="#757575">pipeline_step_audit</text>
<text x="1096" y="974" font-size="10.5" fill="#757575">MERGE lifecycle updates</text>
<text x="1096" y="992" font-size="10.5" fill="#757575">currently unused by the Job (0 rows)</text>

<!-- ==================== 8. REPORTING ==================== -->
<rect x="600" y="1220" width="440" height="290" rx="10" fill="#fce4ec" stroke="#c2185b" stroke-width="1.6"/>
<text x="616" y="1246" font-size="13" font-weight="bold" fill="#880e4f">REPORTING — separate from the orchestrated Job</text>
<rect x="620" y="1280" width="400" height="120" rx="8" fill="#ffffff" stroke="#c2185b"/>
<text x="636" y="1304" font-size="11.5" font-weight="bold" fill="#880e4f">LoanGuard – Portfolio Risk &amp; Collections Dashboard</text>
<text x="636" y="1324" font-size="10.5">existing AI/BI dashboard asset (workspace root)</text>
<text x="636" y="1342" font-size="10.5">manual viewing · no automated refresh or</text>
<text x="636" y="1360" font-size="10.5">downstream integration verified</text>
<rect x="620" y="1420" width="400" height="70" rx="8" fill="#ffffff" stroke="#c2185b"/>
<text x="636" y="1444" font-size="11" font-weight="bold" fill="#880e4f">SQL analytics notebooks</text>
<text x="636" y="1464" font-size="10.5">exploratory analysis · curated-view validation</text>

<!-- ==================== DATA FLOW (solid blue) ==================== -->
<path d="M 300 620 V 652" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>
<path d="M 300 770 V 804" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>
<path d="M 300 920 V 954" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>
<path d="M 300 1180 V 1216" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>
<path d="M 560 1290 H 612" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>
<path d="M 520 1370 V 1455 H 612" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>
<path d="M 850 1180 V 1276" stroke="#1565c0" stroke-width="2.2" fill="none" marker-end="url(#aData)"/>

<!-- ==================== AUDIT / DQ RELATIONSHIPS (dotted orange) ==================== -->
<path d="M 560 735 C 700 735, 900 850, 1072 850" stroke="#ef6c00" stroke-width="2" stroke-dasharray="7 5" fill="none" marker-end="url(#aAudit)"/>
<path d="M 940 290 V 425 H 1072" stroke="#ef6c00" stroke-width="2" stroke-dasharray="7 5" fill="none" marker-end="url(#aAudit)"/>
<path d="M 820 290 V 565 H 1072" stroke="#ef6c00" stroke-width="2" stroke-dasharray="7 5" fill="none" marker-end="url(#aAudit)"/>
<path d="M 700 290 V 715 H 1072" stroke="#ef6c00" stroke-width="2" stroke-dasharray="7 5" fill="none" marker-end="url(#aAudit)"/>
<path d="M 1270 480 V 502" stroke="#ef6c00" stroke-width="2" stroke-dasharray="7 5" fill="none" marker-end="url(#aAudit)"/>
<text x="952" y="417" font-size="10.5" fill="#ef6c00">runs checks via</text>
<text x="832" y="557" font-size="10.5" fill="#ef6c00">enforces 44/41</text>
<text x="712" y="707" font-size="10.5" fill="#ef6c00">STARTED / final status</text>
<text x="760" y="790" font-size="10.5" fill="#ef6c00">per-batch records</text>
<text x="1284" y="497" font-size="10.5" fill="#ef6c00">appends checks</text>

<!-- ==================== LEGEND ==================== -->
<rect x="1060" y="1080" width="420" height="330" rx="10" fill="#fafafa" stroke="#9e9e9e" stroke-width="1.4"/>
<text x="1076" y="1108" font-size="12" font-weight="bold" fill="#424242">How to read this diagram</text>
<line x1="1076" y1="1136" x2="1190" y2="1136" stroke="#1565c0" stroke-width="2.2" marker-end="url(#aData)"/>
<text x="1202" y="1140" font-size="10.5">data flow — medallion layers to reporting</text>
<line x1="1076" y1="1176" x2="1190" y2="1176" stroke="#6a1b9a" stroke-width="3.5" marker-end="url(#aOrch)"/>
<text x="1202" y="1180" font-size="10.5">orchestration — six-task Job sequence</text>
<line x1="1076" y1="1216" x2="1190" y2="1216" stroke="#ef6c00" stroke-width="2" stroke-dasharray="7 5" marker-end="url(#aAudit)"/>
<text x="1202" y="1220" font-size="10.5">audit / data-quality relationships</text>
<text x="1076" y="1252" font-size="10.5" font-weight="bold" fill="#424242">Audit arrows in detail:</text>
<text x="1076" y="1270" font-size="10" fill="#616161">· tasks 3 &amp; 5 run checks via the shared DQ framework,</text>
<text x="1076" y="1286" font-size="10" fill="#616161">&#160;&#160;which appends each check to pipeline_quality_audit</text>
<text x="1076" y="1302" font-size="10" fill="#616161">· task 1 inserts the STARTED record into pipeline_run_audit;</text>
<text x="1076" y="1318" font-size="10" fill="#616161">&#160;&#160;task 6 updates it and enforces exact 44/41 PASSED counts</text>
<text x="1076" y="1334" font-size="10" fill="#616161">· bronze ingestion writes per-batch records to bronze_ingestion_audit</text>
<text x="1076" y="1364" font-size="10.5" fill="#616161">All components shown are implemented and verified.</text>
<text x="1076" y="1382" font-size="10.5" fill="#616161">All data is synthetic (demonstration dataset).</text>

<text x="750" y="1546" text-anchor="middle" font-size="11" font-style="italic" fill="#616161">LoanGuard — End-to-End Architecture (logical view · rendered SVG · canonical Mermaid source in the cell above)</text>
</g>
</svg>'''

ET.fromstring(svg)  # raises if malformed
print(f"SVG well-formed: {len(svg):,} characters, root tag OK")
displayHTML(svg)

# COMMAND ----------

# DBTITLE 1,Component Mapping and Accuracy Notes
# MAGIC %md
# MAGIC ## Component Mapping and Accuracy Notes
# MAGIC
# MAGIC ### Diagram-to-implementation mapping
# MAGIC
# MAGIC | Diagram element | Implemented counterpart |
# MAGIC |---|---|
# MAGIC | Six source CSVs | Synthetic datasets in the landing volume — frozen batch `20261104_055641`, 3,222 records, reporting date `2026-11-02` |
# MAGIC | Landing volume | `workspace.default.loanguard_source` (`/Volumes/workspace/default/loanguard_source/landing/`) |
# MAGIC | Bronze layer | `workspace.bronze` — 6 raw Delta tables, batch-stamped `_batch_id` |
# MAGIC | Silver layer | `workspace.silver` — 6 cleaned and validated Delta tables |
# MAGIC | Gold layer | `workspace.gold` — 3 dimensions, 4 facts, 5 aggregates (12 tables) |
# MAGIC | Curated views | `workspace.gold` — 5 `vw_*` views (manual workflow, outside the Job) |
# MAGIC | Shared DQ framework | `09_Production_Hardening/02_Shared_DQ_Framework` — `record_check_result()` |
# MAGIC | Audit tables | `workspace.audit` — `bronze_ingestion_audit`, `pipeline_run_audit`, `pipeline_step_audit`, `pipeline_quality_audit` |
# MAGIC | Orchestration | Databricks Job `LoanGuard_Pipeline` (ID `963327273507276`) — serverless, manual trigger only |
# MAGIC | Dashboard | **LoanGuard – Portfolio Risk & Collections Dashboard** — existing AI/BI dashboard asset (located at the workspace root) |
# MAGIC
# MAGIC ### Orchestration sequence (verified Job definition)
# MAGIC
# MAGIC | # | Task key | Notebook |
# MAGIC |---|---|---|
# MAGIC | 1 | `pipeline_setup` | `10_Orchestration/01_Pipeline_Setup` |
# MAGIC | 2 | `bronze_ingestion` | `02_Bronze_Ingestion/01_Bronze_Data_Ingestion` |
# MAGIC | 3 | `silver_transformation` | `03_Silver_Transformation/01_Silver_Data_Transformation` |
# MAGIC | 4 | `gold_analytics` | `04_Gold_Analytics/1_Gold_Analytics` |
# MAGIC | 5 | `gold_validation` | `05_Data_Quality/01_Gold_Layer_Validation` |
# MAGIC | 6 | `pipeline_finalize` | `10_Orchestration/02_Pipeline_Finalize` (run_if `ALL_DONE`, depends on all five upstream tasks) |
# MAGIC
# MAGIC ### Accuracy statements
# MAGIC
# MAGIC * The AI/BI dashboard **exists separately from the orchestrated Job** — it is **not** one of the six Job tasks, and **no automated dashboard refresh or downstream integration has been verified**. It reads curated views and Gold aggregate tables as its data sources.
# MAGIC * Curated views and their validation are a separate manual workflow — the Job's quality gates do not cover them.
# MAGIC * The finalizer is fail-closed: a task is accepted only on `TERMINATED` + `SUCCESS`, and it enforces exactly 44 `SILVER` + 41 `GOLD` quality records, all `PASSED`, before declaring run SUCCESS.
# MAGIC * `pipeline_step_audit` exists with MERGE-based lifecycle functions but is **currently unused by the Job** (0 rows).
# MAGIC * All source data is synthetic — a demonstration dataset, not a real banking environment.
# MAGIC
# MAGIC ### Diagram limitations
# MAGIC
# MAGIC * The layout is schematic (Mermaid auto-layout): it shows logical architecture and relationships, not physical topology or infrastructure.
# MAGIC * Individual widgets of the dashboard are not itemised — the dashboard asset itself is the authoritative reference.
# MAGIC * Write semantics are summarised per component (e.g. bronze audit's batch-scoped DELETE + append); per-cell implementation detail lives in the Operational Runbook (§2, §6).
# MAGIC
# MAGIC *Verified against the Job definition, the Operational Runbook (updated 2026-12-03) and successful Job run `1049578913548316`. Documentation date: 2026-12-07.*

# COMMAND ----------

