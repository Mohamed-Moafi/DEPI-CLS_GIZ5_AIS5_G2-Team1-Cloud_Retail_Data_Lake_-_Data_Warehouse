# Cloud Retail Data Lake & Data Warehouse

> **Version:** v1 · **Owner:** Maged Gamal Ahmed (Project Lead) · **Last updated:** 2026-10-19
> **Timeline:** 12 Oct – 2 Dec 2026 · **Team:** 6 members (see [5.1 Team Roster](#51-team-roster))

## Contents

1. [Project Overview](#1-project-overview)
2. [Requirements Gathering](#2-requirements-gathering)
3. [Literature Review](#3-literature-review)
4. [Project Plan](#4-project-plan)
5. [Team, Roles and Tasks](#5-team-roles-and-tasks)
6. [Risk Management](#6-risk-management)
7. [KPIs](#7-kpis)

---

## 1. Project Overview

### 1.1 Problem Statement

A retail organization has multiple operational datasets but needs a scalable cloud architecture for storing raw data, processing it, and providing structured analytical data to business users.

### 1.2 Project Objective

Build a small-scale Azure data platform using a **data lake → processing → warehouse** architecture. Raw files land in Azure Data Lake Storage Gen2 (ADLS), are cleaned and transformed with Synapse Spark (PySpark), and are served to business users through a dimensional model (Fact Sales + Dim Product, Dim Customer, Dim Store, Dim Date).

Azure's architecture guidance describes Data Lake Storage and Synapse as components that can work together for storing, processing, and querying data at scale. *(Microsoft Learn)*

### 1.3 Key Features / Scope

- Upload raw CSV / JSON / Parquet data to Azure Data Lake Storage Gen2
- Organize data into `raw` / `processed` / `curated` zones
- Query lake files using Synapse serverless SQL
- Transform data using Synapse Spark / PySpark
- Convert appropriate datasets to Parquet
- Create a dimensional model: Fact Sales, Dim Product, Dim Customer, Dim Store, Dim Date
- Create Synapse external tables / views
- Load curated data into a warehouse
- Implement basic data-quality checks
- Apply appropriate access controls
- Document the architecture
- Monitor pipeline execution

### 1.4 Expected Deliverables

1. Azure architecture diagram
2. ADLS folder structure
3. PySpark notebooks
4. Synapse SQL scripts
5. Dimensional model
6. Data-quality validation
7. Sample analytical queries
8. Pipeline screenshots
9. Technical README

### 1.5 Optional Extension

Add **Delta Lake** for transactional / ACID processing and optimize selected datasets using partitioning / Z-ordering. This stretch goal starts only after feature freeze (MS5).

---

## 2. Requirements Gathering

### 2.1 At a Glance

| | |
|---|---|
| **Problem** | CyberLife's operational ERP exports normalized tables in mixed formats (CSV, JSON, Excel) with unannounced data defects, and lacks a governed path to clean analytical reporting. |
| **Solution** | An automated lakehouse-to-warehouse pipeline (**CyberLife**): operational API mimic → `landing` → `raw` → `processed` → `curated` → Azure Synapse Dedicated SQL Pool (`dw`), orchestrated by Prefect + Papermill and runnable locally (`localfs`) or on Azure (`adls`). |
| **Users get** | A verified star schema (`fact_sales` + `dim_product`, `dim_customer`, `dim_store`, `dim_date`), generated T-SQL DDL/load scripts, a live-catalog warehouse ERD, and a self-contained business insights report. |
| **Must-haves** | 12 functional requirements, 7 quality requirements |
| **Out of scope** | Real-time streaming, machine learning, Synapse serverless SQL external tables, Delta Lake / Z-ordering, Power BI dashboards (see [2.5](#25-out-of-scope)) |

```mermaid
flowchart LR
    S[CyberLife ERP Mimic<br/>CSV / JSON / XLSX + _control] --> L[(landing/)]
    L -->|SHA-256 verify| R[(raw/<br/>byte-identical)]
    R -->|PySpark in-memory profile| P[(processed/ Parquet<br/>+ quarantine/)]
    P -->|Gate G1| C[(curated/ Parquet<br/>Star Schema + _key_map)]
    C -->|Gate G2 + COPY INTO| DW[Synapse Dedicated SQL Pool<br/>schema: dw]
    DW -->|Gate G3 + 18 T-SQL queries| REP[report.html &<br/>warehouse_erd.html]
```

### 2.2 Stakeholders and Their Needs

> The CyberLife retail business users are **simulated** around an android retail scenario (7 product categories across 48 contiguous US states).

| Stakeholder | What they care about | What we do about it |
|---|---|---|
| **Business analysts** (main users) | Trustworthy data, unambiguous grain, simple star joins | `fact_sales` at order-line grain + 4 dimensions (`-1` Unknown members, persisted SKs), 3 blocking DQ gates (G1–G3) |
| **Business managers** | Revenue trends, category/channel mix, customer segments, discount impact | `07_business_insights_and_erd.ipynb` runs 18 T-SQL queries and generates `reports/report.html` + `warehouse_erd.html` |
| **Future readers / reviewers** | Reproducing the pipeline without an Azure subscription first | Dual storage backend (`localfs` + `adls`), Docker Compose setup, `00_connection_check.ipynb`, and `pytest` coverage suite |

### 2.3 Functional Requirements (what the system does)

Priority: **M** = Must

| ID | Requirement | Pri. | Deliverable |
|---|---|---|---|
| FR1 | Simulate an operational ERP source delivering normalized tables (`customers`, `customer_addresses`, `product_categories`, `products`, `stores`, `orders`, `order_items`) in CSV, JSON, and XLSX with `_control` manifests and randomized defects | M | `source_system/` |
| FR2 | Organize the lake into `landing`, `raw`, `processed`, `quarantine`, `curated`, `warehouse`, `reports`, and `docs` zones (supporting both `adls` and `localfs`) | M | `cyberlife_common.py`, lake layout |
| FR3 | Verify batch integrity (byte size + SHA-256) from `landing/` to `raw/` and profile `raw/` in memory with PySpark across 31 quality rules (no `raw_parquet` copy) | M | `00b_step_ingest_profile.ipynb`, `cyberlife_ingest.py`, `cyberlife_profile.py` |
| FR4 | Validate grain, date bounds, and partitioning rules against the batch and persist design artifacts (`model_spec.json`, `model_design.md`) | M | `01_dimensional_model_design.ipynb` |
| FR5 | Clean, type, and flag operational data in PySpark (joining primary addresses, category mappings, and order headers; resolving 2-digit birth years) while routing hard-rule failures to `quarantine/` with full row reconciliation | M | `02_raw_to_processed_cleaning.ipynb` |
| FR6 | Convert `processed/` and `curated/` datasets to Parquet, partitioning `sales` / `fact_sales` by `order_year` | M | `02_raw_to_processed_cleaning.ipynb`, `05_processed_to_curated.ipynb` |
| FR7 | Build the star schema: generated `dim_date` (with US federal holidays), conformed `dim_customer` (with offline `reverse_geocoder`), `dim_product`, `dim_store`, persisted `_key_map` surrogate keys, `-1` Unknown members, and `fact_sales` | M | `04_dim_date.ipynb`, `05_processed_to_curated.ipynb` |
| FR8 | Enforce automated, blocking Data Quality Gates at `processed` (**G1**), `curated` (**G2**), and `warehouse` (**G3**) | M | `03_data_quality_checks.ipynb` |
| FR9 | Generate T-SQL DDL from the curated schema, load Synapse Dedicated SQL Pool (`dw.*`) via `COPY INTO`, update statistics, and record `dw.model_relationships` and `dw.load_audit` | M | `06_warehouse_ddl_and_load.ipynb` + saved DDL scripts |
| FR10 | Run analytical T-SQL queries on `dw.*` to produce a self-contained HTML/SVG insights report and live-catalog ERD, then pause the pool | M | `07_business_insights_and_erd.ipynb` |
| FR11 | Apply access controls (no secrets in Git, `.env`-driven auth modes, secret-redacted SQL scripts) and prove connectivity before execution | M | `.env.example`, `00_connection_check.ipynb` |
| FR12 | Orchestrate notebooks `00`–`07` sequentially with execution tracking and automated defect-detection tests | M | `pipeline.py` (Prefect + Papermill), `docker-compose.yml`, `tests/test_problem_coverage.py` |

### 2.4 Quality Requirements (how well it works)

Targets are tracked in [section 7](#7-kpis).

| Area | Requirement | Target | KPI |
|---|---|---|---|
| ⚡ **Reliability** | End-to-end pipeline runs cleanly and fails fast on gate breaches | ≥ 95% of runs succeed cleanly; 100% of injected defect types caught in `00b` | REL-1, REL-2 |
| ✅ **Data quality** | Strict row accounting and referential integrity | `processed + quarantine = raw` (100%); ≤ 1% quarantine & unknown-FK block threshold; 0 orphan fact rows in `dw` | DQ-1, DQ-2, DQ-3, DQ-4 |
| ⚡ **Performance** | Partitioning and pool distribution fit data scale | `fact_sales` partitioned by `order_year` (`coalesce(1)` avoiding small files); `REPLICATE` dims + `HASH(sales_sk)` fact; ≥ 50% CSV → Parquet reduction | PERF-1, PERF-2, PERF-3 |
| 🔒 **Security** | Least-privilege credentials; zero secrets exposed | 0 secrets in Git (`.env` gitignored); `COPY INTO` credentials redacted in saved `warehouse/ddl/` scripts | SEC-1, SEC-2 |
| 🙂 **Usability** | Easy to reproduce locally or in Azure | Runs end-to-end in `localfs` mode via `pipeline.py --once --generate-source` or Docker; `00_connection_check` verifies environment first | USE-1, USE-2, USE-3 |
| 💰 **Cost** | Minimal Azure spend | Dedicated SQL pool auto-resumed only for `06`/`03-G3`/`07` and auto-paused via `PoolManager` at the end of `07` | COST-1, COST-2 |
| 📈 **Portability** | Same notebooks work locally and on Azure | Storage abstraction (`LocalLake` / `AdlsLake`) + environment-driven config in `cyberlife_common.py` | — |

### 2.5 Out of Scope

- Real-time streaming and machine-learning models.
- Power BI dashboard (replaced by the self-contained HTML/SVG `report.html` and `warehouse_erd.html` generated by notebook `07`).
- Synapse serverless SQL exploration and external tables/views (raw profiling runs in memory via PySpark in `00b`, and `06` loads curated Parquet directly into the dedicated SQL pool via `COPY INTO`).
- Delta Lake / Z-ordering and full SCD Type 2 history (Type 2 tracking columns `valid_from`, `valid_to`, `is_current`, `row_hash` are reserved on `dim_customer` and `dim_product`, while Type 1 overwrite is active).
- Azure Key Vault integration (environment variables / `.env` and Entra/MSI/SAS auth are used instead).

### 2.6 Constraints and Assumptions

- **Time and people:** ~7.5 weeks (12 Oct – 2 Dec 2026), 6 members, ~7 h/week each.
- **Environment parity:** Local development and CI/testing run in `localfs` mode (Java 17+ and local PySpark, or Docker Compose), while warehouse steps (`06`, `03-G3`, `07`) require an Azure Synapse Dedicated SQL Pool and ADLS Gen2 (`adls` mode).
- **Data:** Synthetic operational dataset generated by `source_system/` (default 20,000 customers, 150,000 orders / ~220k order lines, 200 products, 730 history days), with quarantine-grade defects capped at 0.8% per entity so Gate G1's 1% block limit allows healthy runs to proceed.
- **Budget:** Limited Azure credits, requiring `PoolManager` auto-pause and local dry runs before cloud execution.

### 2.7 Definition of Success

The project is accepted when:

1. All **FR1–FR12** are implemented and demonstrated.
2. `pytest tests/test_problem_coverage.py` passes (proving 100% of injectable source defects are caught with zero false alarms on clean extracts).
3. The Prefect/Papermill pipeline executes cleanly from `00` through `03-G2` locally (`localfs`) and `00` through `07` against Azure (`adls`), with all quality targets green.
4. A teammate can reproduce the run from a fresh clone using the README and `.env.example`.

---

## 3. Literature Review

> **Sources accessed:** 2026-10-16 · Citation keys in square brackets, e.g. **[M1]**, point to the reference list in [3.8](#38-references).

### 3.1 Purpose, Scope and Method

**Purpose.** Place our CyberLife project (an operational ERP simulator → zoned data lake → PySpark transformation & quality-gated star schema → dedicated SQL pool warehouse) in the context of existing solutions, learn from their strengths and weaknesses, and show how our implementation differs.

**Our project in one paragraph.** An operational ERP API mimic (`source_system/`) exports normalized retail tables (CSV, JSON, XLSX) with randomized data defects into a `landing/` zone. Notebook `00b` verifies SHA-256 checksums against a control file, copies bytes to `raw/`, and profiles the data in memory with PySpark across 31 rules without creating an intermediate Parquet raw copy. Notebooks `01`–`05` validate design assumptions, clean and quarantine bad rows into Parquet (`processed/` and `quarantine/`), build a star schema (`fact_sales` + `dim_date`, `dim_customer`, `dim_product`, `dim_store`) with persisted surrogate keys and `-1` Unknown members (`curated/`), and enforce blocking data-quality gates (`03`). Notebook `06` generates T-SQL DDL from the curated Parquet schema and loads a Synapse dedicated SQL pool via `COPY INTO`, while `07` executes 18 analytical T-SQL queries to produce self-contained HTML/SVG reports and auto-pauses the pool—all orchestrated by Prefect and Papermill (`pipeline.py`).

**How sources were found** and **Source tiers** follow the same method as our baseline review: Tier 1 ([M1]–[M9], [A1]–[A3], [B1]), Tier 2 ([P1]–[P3]), and Tier 3 ([C1], [C2]).

### 3.2 Background Concepts

**Data lakes and zones.** A data lake stores data in varied formats; weak governance turns it into a "data swamp" [A3]. Microsoft's cloud-scale analytics guidance recommends an immutable raw layer, an enriched/standardized layer, and a curated star-schema layer consolidated in one storage account at small scale [M3].

**Medallion naming.** Bronze (raw), silver (validated/enriched), and gold (curated) map directly to our `raw`, `processed`, and `curated` zones, complemented by `landing`, `quarantine`, `reports`, `docs`, and `warehouse` [M8].

**Lakehouse and open formats.** Open columnar formats like Parquet lower storage cost and avoid lock-in [A2], while Delta Lake extends Parquet with ACID logs [A1]. Our core pipeline uses partitioned Parquet across `processed` and `curated`.

**Dimensional modeling.** Kimball and Ross's star-schema methodology defines explicit grain statements, surrogate keys, Unknown members, and a conformed date dimension—the foundation of our `fact_sales` and four dimensions [B1].

**Azure Synapse.** Microsoft's reference architecture pairs ADLS Gen2 with Spark processing and dedicated SQL pool serving [M1].

### 3.3 Similar Solutions Reviewed

- **[M1], [M2], [M4] Microsoft reference architectures:** Official Azure Architecture Center patterns showing ADLS + Synapse Spark + SQL pools, realistic sizing, and managed-identity access, though generic rather than a worked retail model with measurable quality gates.
- **[P1] Sales Analytics Dashboard – Azure:** Synapse + ADLS + Data Factory + Power BI with a 6-dimension snowflake schema; omits a date dimension, data-quality checks, access control details, and monitoring.
- **[P2] DataFusion:** AdventureWorksLT via ADF + Databricks (Delta) + Synapse serverless SQL + Power BI; strong security documentation (RBAC, Key Vault) but stacks multiple separately billed services and reports no quantitative test/DQ metrics.
- **[P3] SuperStore Sales Data Engineering:** PostgreSQL → Python ETL (local Airflow) → Blob Storage → Synapse dedicated SQL pool; clean star schema and orchestration visibility, but uses storage only as a hand-off without lake zones, Spark processing, or messy multi-format data.
- **[A1], [A2], [M5]–[M9], [C1], [C2] Lakehouse and Fabric trajectory:** Synapse Spark 3.4 is end-of-support [M6] in favor of 3.5 [M5] and longer-term Microsoft Fabric migration [M9][C1][C2], motivating portable PySpark/SQL logic and local dry-run parity.

### 3.4 Comparison With Our Project

| Criterion | **Our project (CyberLife)** | Microsoft reference [M1][M4] | Sales Analytics Dashboard [P1] | DataFusion [P2] | SuperStore [P3] |
|---|---|---|---|---|---|
| Source data | Operational ERP mimic: CSV / JSON / XLSX + randomized defects | Relational and semi-structured | Multiple sources (unspecified) | SQL Server sample DB | PostgreSQL (clean CSV-derived) |
| Lake storage & zones | ADLS Gen2 (or `localfs`): `landing`, `raw`, `processed`, `quarantine`, `curated` | ADLS Gen2 layered zones | Bronze / silver / gold | Bronze / silver / gold | Blob Storage (hand-off only) |
| Profiling | In-memory PySpark (31 rules, HTML/CSV reports) | Not specified | Not documented | Validation in notebooks | None |
| Processing | PySpark (`02`, `04`, `05`) | Spark pools & pipelines | T-SQL / PySpark | Databricks (Spark) | Python ETL |
| Warehouse / serving | Synapse Dedicated SQL Pool (`COPY INTO`, `dw.*`) | SQL pool or lake | Gold via Synapse SQL | Serverless over Delta | Dedicated SQL pool |
| Model | Star: `fact_sales` (order-line grain) + 4 dims **incl. `dim_date`** & `-1` Unknowns | Not applicable | Snowflake: 1 fact + 6 dims, no date dim | Fact and dims (unspecified) | Star (ERD shown) |
| File format | Parquet (`order_year` partitioned fact) | Guidance on formats | Not documented | Delta (silver / gold) | Not documented |
| Orchestration | **Prefect + Papermill** (`pipeline.py`) + Docker Compose | Synapse pipelines | Data Factory | Data Factory | Airflow (local WSL) |
| Data quality | **3 blocking gates (G1–G3)** + `pytest` defect-coverage suite | Guidance only | Textual claim only | Notebook rules | Basic dedup |
| Security & cost control | `.env` gitignored, redacted DDL scripts, `PoolManager` auto-resume/pause | Managed identity / Purview | Not documented | **RBAC, Key Vault, encryption** | Role assignment shown |
| Analytical output | **18 T-SQL queries → `report.html` + live-catalog `warehouse_erd.html`** | Power BI | Power BI | Power BI | Power BI |

### 3.5 Synthesis

Across reviewed projects, layered storage and star schemas are standard [M3][M8][P1][P2], yet recurring weaknesses appear:
1. **Unverified data quality**: None of [P1]–[P3] implement automated blocking gates or adversarial defect-injection tests.
2. **Thin operational realism**: Clean static CSV/DB exports hide messy real-world issues (mixed birth-date formats, schema drift, duplicate keys, corrupt deliveries).
3. **Cost and vendor lock-in**: Cloud-only stacks slow down iteration and risk credit exhaustion when pools stay running [M4].

### 3.6 How Our Project Differs

1. **Adversarial operational source simulation.** `source_system/` models a normalized 7-table ERP exporting CSV, JSON, and XLSX with SHA-256 `_control` manifests and randomized defects on every run.
2. **In-memory profiling without `raw_parquet` bloat.** `00b` profiles `raw/` directly in Spark memory across 31 rules, keeping `raw/` byte-identical to `landing/`.
3. **Three blocking quality gates (G1–G3) + automated `pytest` proof.** `03_data_quality_checks.ipynb` reconciles schemas, row counts (`processed + quarantine = raw`), uniqueness, and `SUM(sales_amount)` across layers, while `tests/test_problem_coverage.py` proves every injectable defect is detected.
4. **Dual local/cloud execution.** `cyberlife_common.py` abstracts `LocalLake` and `AdlsLake`, allowing full pipeline execution (`00`–`03-G2`) on a laptop or in Docker without spending Azure credits, while `06`/`03-G3`/`07` target Azure Synapse with automated pool pause/resume.
5. **Metadata-driven warehouse DDL & self-contained HTML deliverables.** `06` derives T-SQL types and string lengths from curated Parquet schemas, and `07` renders `report.html` and `warehouse_erd.html` directly from the live `dw` catalog.

### 3.7 Insights That Will Be Applied to Our Design

| # | Insight | Source | Decision in CyberLife |
|---|---|---|---|
| 1 | Raw data should be immutable; small deployments share one container/account | [M3] | `landing` → byte-identical `raw` (verified by SHA-256); zones separated by configurable root folders (`CYBERLIFE_*_ROOT`) |
| 2 | Avoid data swamps with explicit contracts and metadata | [A3] | `docs/model_spec.json`, `docs/model_design.md`, `ingest`/`clean`/`curated`/`load` JSON manifests, and schema contracts in `03` |
| 3 | Dimensional modeling best practices (grain, `dim_date`, Unknowns) | [B1] | Explicit order-line grain (`01`), generated `dim_date` (`04`), persisted `_key_map` SKs and `-1` Unknown members (`05`) |
| 4 | Columnar storage and right-sized partitioning | [A2] | Parquet from `processed` onward; `fact_sales` partitioned by `order_year` only (avoiding monthly small-file overhead) |
| 5 | Compute services consume student credits rapidly | [M4] | `localfs` mode + Docker for development; `PoolManager` auto-resumes for `06`/`07` and auto-pauses immediately after `07` |
| 6 | No secrets in Git; reproducible runs | [P2] | `.env.example` template with `.env` gitignored; `COPY INTO` credentials redacted in saved `warehouse/ddl/` scripts |
| 7 | Quantitative evidence over qualitative claims | [P2] | All counts, defect rates, runtimes, and financial totals logged in `reports/` JSON/CSV/HTML artifacts and verified by `pytest` |

### 3.8 References

*(Unchanged IEEE reference list `[M1]`–`[M9]`, `[A1]`–`[A3]`, `[B1]`, `[P1]`–`[P3]`, `[C1]`–`[C2]`, accessed 2026-10-16.)*

- **[M1]** Microsoft, "Analytics end-to-end with Azure Synapse," *Azure Architecture Center*, Microsoft Learn. https://learn.microsoft.com/azure/architecture/example-scenario/dataplate2e/data-platform-end-to-end
- **[M2]** Microsoft, "Data warehouse" scenario, *Azure Architecture Center*, Microsoft Learn. https://learn.microsoft.com/en-us/azure/architecture/example-scenario/data/data-warehouse
- **[M3]** Microsoft, "Data lake zones and containers," *Cloud Adoption Framework*, Microsoft Learn. https://learn.microsoft.com/azure/cloud-adoption-framework/scenarios/cloud-scale-analytics/best-practices/data-lake-zones
- **[M4]** Microsoft Azure, "Azure Analytics End to End with Azure Synapse – Deployment Accelerator," GitHub. https://github.com/Azure/azure-synapse-analytics-end2end
- **[M5]** Microsoft, "Azure Synapse Runtime for Apache Spark 3.5," Microsoft Learn. https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-35-runtime
- **[M6]** Microsoft, "Azure Synapse Runtime for Apache Spark 3.4," Microsoft Learn. https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-34-runtime
- **[M7]** Microsoft, "Synapse runtime for Apache Spark lifecycle and supportability," Microsoft Learn. https://learn.microsoft.com/azure/synapse-analytics/spark/runtime-for-apache-spark-lifecycle-and-supportability
- **[M8]** Microsoft, "Understand medallion lakehouse architecture for Microsoft Fabric with OneLake," Microsoft Learn. https://learn.microsoft.com/fabric/onelake/onelake-medallion-lakehouse-architecture
- **[M9]** Microsoft, "Migrate from legacy, on-premises, or PaaS platforms," Microsoft Learn. https://learn.microsoft.com/fabric/fundamentals/migration
- **[A1]** M. Armbrust *et al.*, "Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores," *Proc. VLDB Endowment*, vol. 13, no. 12, pp. 3411–3424, 2020. https://vldb.org/pvldb/vol13/p3411-armbrust.pdf
- **[A2]** M. Armbrust, A. Ghodsi, R. Xin, and M. Zaharia, "Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics," *CIDR '21*, 2021. https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf
- **[A3]** P. Sawadogo and J. Darmont, "On data lake architectures and metadata management," *J. Intell. Inf. Syst.*, vol. 56, no. 1, pp. 97–120, 2021. https://doi.org/10.1007/s10844-020-00608-7
- **[B1]** R. Kimball and M. Ross, *The Data Warehouse Toolkit*, 3rd ed. Wiley, 2013. ISBN 978-1-118-53080-1.
- **[P1]** Dayyak, "Sales-Analytics-Dashboard-Azure," GitHub. https://github.com/Dayyak/Sales-Analytics-Dashboard-Azure
- **[P2]** mehtavandit, "DataFusion," GitHub. https://github.com/mehtavandit/DataFusion
- **[P3]** ShawonSimon, "SuperStore-Sales-Data-Engineering," GitHub. https://github.com/ShawonSimon/SuperStore-Sales-Data-Engineering
- **[C1]** Directions on Microsoft, "Synapse Analytics Roadmap," Oct. 16, 2025. https://www.directionsonmicrosoft.com/roadmaps/ref/synapse-analytics-roadmap/
- **[C2]** B. Smart, "Azure Synapse Analytics vs Microsoft Fabric: side-by-side comparison," *endjin*. https://endjin.com/blog/azure-synapse-analytics-versus-microsoft-fabric-a-side-by-side-comparison

---

## 4. Project Plan

### 4.1 Planning Assumptions

| Assumption | Value |
|---|---|
| Team size | 6 members |
| Effort per member | ~7 h/week |
| Duration | ~7.5 weeks (Mon 12 Oct → Wed 2 Dec 2026) |
| Total capacity | ~312 person-hours (6 × ~52 h) |
| Planned task effort | ~228 h; remaining capacity (~27%) reserved for reviews, debugging, Azure setup, and rework |
| Execution modes | `localfs` (native/Docker) for daily dev & testing; `adls` + Synapse Dedicated SQL Pool for cloud warehouse runs |

### 4.2 Timeline (Gantt)

```mermaid
gantt
    title CyberLife Retail Data Lake and Warehouse - Project Timeline
    dateFormat YYYY-MM-DD
    axisFormat %d %b
    todayMarker off

    section 1 Foundation and Connectivity
    Scope, repo, .env contract, cyberlife_common :p1a, 2026-10-12, 2026-10-16
    Notebook 00 connection check and probes      :p1b, 2026-10-15, 2026-10-18
    Azure ADLS, Synapse workspace, RBAC, alerts  :p1c, 2026-10-14, 2026-10-18
    MS1 Foundation approved (Maged)              :milestone, ms1, 2026-10-18, 0d

    section 2 Source Mimic and Ingestion
    Source ERP generator, schema, API, defects   :p2a, 2026-10-19, 2026-10-26
    Landing to raw ingest and SHA-256 verify     :p2b, 2026-10-25, 2026-10-29
    In-memory PySpark profiler (31 rules)        :p2c, 2026-10-27, 2026-11-01
    MS2 Raw ingest and profile ready (Mohamed)   :milestone, ms2, 2026-11-01, 0d

    section 3 Cleaning and Star Schema
    Notebook 01 dimensional model spec and ERD   :p3a, 2026-11-02, 2026-11-05
    Notebook 02 raw to processed + quarantine    :p3b, 2026-11-03, 2026-11-10
    Notebook 04 dim_date calendar builder        :p3c, 2026-11-09, 2026-11-12
    Notebook 05 processed to curated star schema :p3d, 2026-11-10, 2026-11-16
    MS3 Curated star schema ready (Abdelrahman)  :milestone, ms3, 2026-11-16, 0d

    section 4 Quality Gates and Testing
    Notebook 03 DQ gates (G1, G2, G3)            :p4a, 2026-11-12, 2026-11-20
    Pytest defect-coverage test suite            :p4b, 2026-11-16, 2026-11-22
    Prefect + Papermill pipeline and Docker      :p4c, 2026-11-16, 2026-11-23
    MS4 Quality and orchestration ready (Esraa)  :milestone, ms4, 2026-11-23, 0d

    section 5 Warehouse and Insights
    Notebook 06 DDL generation and COPY INTO     :p5a, 2026-11-18, 2026-11-26
    Notebook 07 18 queries, report & ERD HTML    :p5b, 2026-11-23, 2026-11-29
    ADLS and Synapse end-to-end validation       :p5c, 2026-11-26, 2026-11-30
    MS5 Feature freeze (Maged)                   :milestone, ms5, 2026-11-30, 0d

    section 6 Documentation and Delivery
    Final README, screenshots, fresh-clone test  :p6a, 2026-11-28, 2026-12-02
    MS6 Final submission (Maged)                 :milestone, ms6, 2026-12-02, 0d
```

### 4.3 Phases

| # | Phase | Dates | Goal | Exit criteria |
|---|---|---|---|---|
| 1 | Foundation & Connectivity | 12 – 18 Oct | Shared config, dual storage backend (`localfs`/`adls`), and probe verification | `00_connection_check.ipynb` passes write/read/delete probes; Azure resources & RBAC configured |
| 2 | Source Mimic & Ingestion | 19 Oct – 1 Nov | Realistic multi-format source + verified `raw/` + PySpark profiling | `source_system.api now` delivers valid batches; `00b` generates HTML/CSV/JSON profile reports |
| 3 | Cleaning & Star Schema | 2 – 16 Nov | Clean Parquet `processed/` + `quarantine/` and dimensional `curated/` | `01`, `02`, `04`, `05` run cleanly; `processed + quarantine == raw`; SK maps & Unknowns built |
| 4 | Quality Gates & Orchestration | 12 – 23 Nov | Automated gates G1–G3, defect-coverage tests, and single-command orchestration | `pytest tests/test_problem_coverage.py` passes; `pipeline.py --once` runs `00` → `03-G2` |
| 5 | Warehouse & Insights | 18 – 30 Nov | Synapse Dedicated SQL Pool loaded, G3 passed, HTML insights & ERD generated | `06`, `03-G3`, `07` run against Synapse pool; `report.html` & `warehouse_erd.html` written; pool paused |
| 6 | Documentation & Delivery | 28 Nov – 2 Dec | Everything reproducible and presentable | Fresh-clone verification passes; screenshots & deliverables packaged |

### 4.4 Milestones

| ID | Date | Milestone | Acceptance criteria | Owner |
|---|---|---|---|---|
| MS1 | 18 Oct | Foundation approved | `cyberlife_common.py`, `.env.example`, and `00_connection_check.ipynb` verified | Maged |
| MS2 | 1 Nov | Raw ingest & profile ready | `source_system/` delivers CSV/JSON/XLSX batches; `00b` verifies SHA-256 and profiles 31 rules | Mohamed |
| MS3 | 16 Nov | Curated star schema ready | `01`, `02`, `04`, `05` produce `processed/`, `quarantine/`, and `curated/` Parquet tables | Abdelrahman |
| MS4 | 23 Nov | Quality & orchestration ready | `03` (G1/G2), `pytest` suite, and `pipeline.py` (Prefect + Papermill) pass locally | Esraa |
| MS5 | 30 Nov | Feature freeze | `06`, `03-G3`, and `07` validated on Synapse Dedicated SQL Pool; `report.html` & `warehouse_erd.html` generated | Maged |
| MS6 | 2 Dec | Final submission | All deliverables complete; fresh-clone run and demo rehearsed | Maged |

### 4.5 Deliverables

| # | Deliverable | Accountable | Due | Status |
|---|---|---|---|---|
| 1 | Shared foundation & Azure/local connectivity (`cyberlife_common.py`, `00`) | Asmaa | MS1 | 🟩 |
| 2 | Source system mimic & ingestion/profiler (`source_system/`, `00b`, `cyberlife_ingest.py`, `cyberlife_profile.py`) | Mohamed | MS2 | 🟩 |
| 3 | Dimensional model design (`01_dimensional_model_design.ipynb`, `model_spec.json`, `model_design.md`) | Alaa | MS3 | 🟩 |
| 4 | PySpark cleaning, calendar & curated star schema (`02`, `04`, `05`) | Abdelrahman | MS3 | 🟩 |
| 5 | Data-quality gates (`03`) & automated defect-coverage tests (`tests/test_problem_coverage.py`) | Esraa | MS4 | 🟩 |
| 6 | Prefect/Papermill orchestration & Docker setup (`pipeline.py`, `docker-compose.yml`) | Asmaa | MS4 | 🟨 *(Docker build untested)* |
| 7 | Warehouse DDL/load (`06`), G3 check, and HTML insights/ERD (`07`) | Alaa / Esraa | MS5 | 🟨 *(written; Azure run pending)* |
| 8 | Pipeline execution logs, `runs/` outputs & screenshots | Maged | MS6 | 🟨 |
| 9 | Technical README & documentation | Maged | MS6 | 🟩 |

Status key: ⬜ not started · 🟨 in progress / written pending target verification · 🟩 done

### 4.6 Resource Allocation

#### People

| Member | Role | Reports to | Owned task hours | Capacity (~7.5 wks) | Utilization |
|---|---|---|---|---|---|
| Maged | Project Lead & Documentation | — | 32 h | 52 h | 62% |
| Asmaa | Cloud Infrastructure, Security & Orchestration Ops | Maged | 38 h | 52 h | 73% |
| Mohamed | Source Simulation & Lake Ingestion Engineer | Maged | 40 h | 52 h | 77% |
| Abdelrahman | Transformation & Profiling Engineer (PySpark) | Maged | 44 h | 52 h | 85% |
| Alaa | Dimensional Modeling & Warehouse Engineer | Maged | 36 h | 52 h | 69% |
| Esraa | Data Quality, Testing & Analytics Engineer | Maged | 38 h | 52 h | 73% |

> Abdelrahman's PySpark modules (`cyberlife_profile.py`, `02`, `04`, `05`) sit on the critical path; Maged and Esraa review and pair on schema/quality boundaries so no single bottleneck blocks MS3–MS4.

#### Azure & Compute Resources

| Resource | Purpose | Sizing / cost control | Owner |
|---|---|---|---|
| Resource group + budget alerts | Container for Azure deployment | Alerts at 50 / 80 / 100% of credits | Asmaa |
| ADLS Gen2 storage account | Hosts `landing` and lake zones (`raw`..`docs`) | Hierarchical namespace on; LRS redundancy | Asmaa / Mohamed |
| Synapse Dedicated SQL Pool | Serves `dw.*` star schema (`06`, `03-G3`, `07`) | Lowest DWU; auto-resumed/paused by `PoolManager` | Alaa / Asmaa |
| Local Spark / Docker Compose | Primary dev & testing runtime (`localfs` mode) | `SPARK_DRIVER_MEMORY=4g`, zero Azure compute burn | Maged / Asmaa |

#### Tools

GitHub (PR reviews, Issues) · Jupyter / Papermill · Prefect · PySpark · PyArrow / Pandas / OpenPyXL / `reverse_geocoder` · `pytest` · Docker Compose · Azure Synapse Studio & ODBC/JDBC.

### 4.7 Cadence and Communication

| Event | When | Length | Purpose |
|---|---|---|---|
| Weekly planning | Monday | 30 min | Review backlog, confirm week's tasks, check Azure spend & blockers |
| Mid-week sync | Wednesday | 15 min | Hand-offs between ingestion, cleaning, quality gates, and warehouse |
| Friday demo & retro | Friday | 30 min | Run `pipeline.py --once --generate-source`, review reports, update KPI scorecard |
| PR review SLA | Always | — | Reviewed within 24 h by buddy |

### 4.8 Scope and Change Control

1. Any scope change is logged as a GitHub issue labeled `scope-change`.
2. Maged plus at least two other members approve or reject within 48 h.
3. Optional extensions (such as Delta Lake or Type 2 SCD history activation) stay deferred unless all MS1–MS5 deliverables pass end-to-end.

---

## 5. Team, Roles and Tasks

### 5.1 Team Roster

| Name | GitHub handle | Role | Backup (buddy) |
|---|---|---|---|
| Maged Gamal Ahmed | @Migo9000 | Project Lead & Documentation | Abdelrahman |
| Asmaa Mohamed Omar | @asmaaomar2135-afk | Cloud Infrastructure, Security & Orchestration Ops | Esraa |
| Mohamed Elsaid Abdelrahman Moafi | @Mohamed-Moafi | Source Simulation & Lake Ingestion Engineer | Alaa |
| Abdelrahman Adel Mohamed | @Drrahman | Transformation & Profiling Engineer (PySpark) | Maged |
| Alaa' Ahmed Kamal | _@handle (to add)_ | Dimensional Modeling & Warehouse Engineer | Mohamed |
| Esraa Mohamed Khalef | @e106sraamohameed-svg | Data Quality, Testing & Analytics Engineer | Asmaa |

### 5.2 Role Descriptions

#### Maged — Project Lead & Documentation

- **Mission:** keep the project on schedule, cohesive across notebooks, and reproducible.
- **Responsibilities:** run planning/demos, maintain risk register and KPI scorecard, verify fresh-clone reproducibility, collect run outputs (`runs/`), own final presentation and documentation.
- **Owns:** Technical README, documentation consolidation, demo & review sign-off.

#### Asmaa — Cloud Infrastructure, Security & Orchestration Ops

- **Mission:** provide reliable dual-mode connectivity (`localfs` + `adls`), secret hygiene, and automated orchestration.
- **Responsibilities:** Azure provisioning and RBAC, `cyberlife_common.py` (`connect()`, `LocalLake`/`AdlsLake`, `SqlClient`, `PoolManager`), `00_connection_check.ipynb`, `pipeline.py` (Prefect + Papermill), `docker-compose.yml`, `prefetch_jars.py`, cost controls.
- **Owns:** `cyberlife_common.py`, `00_connection_check.ipynb`, `pipeline.py`, Docker & `.env.example` setup.

#### Mohamed — Source Simulation & Lake Ingestion Engineer

- **Mission:** generate realistic operational data with unannounced defects and land/verify it cleanly into `raw/`.
- **Responsibilities:** operational ERP schema and state evolution (`source_system/`), randomized defect injection (`problems.py`), HTTP/CLI delivery (`api.py`, `sink.py`), SHA-256 verification and `landing` → `raw` ingestion (`cyberlife_ingest.py`, `00b` ingestion steps).
- **Owns:** `source_system/`, `cyberlife_ingest.py`, lake zone folder conventions.

#### Abdelrahman — Transformation & Profiling Engineer (PySpark)

- **Mission:** profile raw deliveries in memory and transform normalized source tables into clean Parquet and star-schema datasets.
- **Responsibilities:** 31-rule PySpark profiler (`cyberlife_profile.py`), `00b` profiling outputs, non-destructive cleaning and quarantine routing (`02`), calendar dimension (`04`), conformed dimensions with `reverse_geocoder`, persisted `_key_map`, `-1` Unknowns, and `fact_sales` (`05`).
- **Owns:** `cyberlife_profile.py`, `00b_step_ingest_profile.ipynb`, `02_raw_to_processed_cleaning.ipynb`, `04_dim_date.ipynb`, `05_processed_to_curated.ipynb`.

#### Alaa — Dimensional Modeling & Warehouse Engineer

- **Mission:** define the star schema design and load it efficiently into Azure Synapse Dedicated SQL Pool.
- **Responsibilities:** grain verification, date bounds, and `order_year` partitioning analysis (`01`), writing `docs/model_spec.json` and `docs/model_design.md`, dynamic T-SQL DDL generation (`REPLICATE` dims, `HASH(sales_sk)` fact), `COPY INTO` loading, statistics, and `dw.load_audit` / `dw.model_relationships` (`06`).
- **Owns:** `01_dimensional_model_design.ipynb`, `06_warehouse_ddl_and_load.ipynb`, generated `warehouse/ddl/` scripts.

#### Esraa — Data Quality, Testing & Analytics Engineer

- **Mission:** prove data trustworthiness at every layer boundary and turn warehouse tables into business insights.
- **Responsibilities:** unified blocking quality gates G1/G2/G3 (`03`), automated defect-coverage `pytest` suite (`tests/test_problem_coverage.py`), 18 T-SQL analytical queries, HTML/SVG insights report (`report.html`), and live-catalog SVG ERD (`warehouse_erd.html`) (`07`).
- **Owns:** `03_data_quality_checks.ipynb`, `tests/test_problem_coverage.py`, `07_business_insights_and_erd.ipynb`.

### 5.3 RACI Matrix

**R** = does the work · **A** = accountable / signs off · **C** = consulted · **I** = informed

| Activity | Maged | Asmaa | Mohamed | Abdelrahman | Alaa | Esraa |
|---|---|---|---|---|---|---|
| Architecture, `.env` contract & `cyberlife_common.py` | A | R | C | C | C | I |
| Azure provisioning, RBAC & `PoolManager` cost control | A | R | C | I | I | I |
| Source system mimic (`source_system/`) & defect injection | A | I | R | C | C | C |
| Landing → raw ingestion & SHA-256 verification | A | C | R | C | I | C |
| In-memory PySpark profiling (`00b` / `cyberlife_profile.py`) | A | I | C | R | I | C |
| Dimensional model design (`01` / `model_spec.json`) | A | I | C | C | R | C |
| PySpark cleaning, `dim_date` & curated star schema (`02`,`04`,`05`) | A | I | C | R | C | C |
| Quality gates G1–G3 (`03`) & `pytest` defect coverage | A | I | C | C | C | R |
| Synapse DDL generation & `COPY INTO` load (`06`) | A | C | I | C | R | C |
| Business insights (`report.html`) & live ERD (`07`) | A | I | I | I | C | R |
| Prefect/Papermill orchestration & Docker (`pipeline.py`) | A | R | C | C | C | C |
| Technical README, KPIs, fresh-clone test & demo | A / R | C | C | C | C | C |

### 5.4 Task Backlog

| ID | Task | Owner | Support | Est. | Depends on | Status |
|---|---|---|---|---|---|---|
| T01 | Scope, `.env.example`, and `.gitignore` (no secrets/local data in Git) | Maged | All | 4 | — | 🟩 |
| T02 | `cyberlife_common.py`: `LocalLake`/`AdlsLake`, Spark config, `SqlClient`, `PoolManager` | Asmaa | Abdelrahman | 12 | T01 | 🟩 |
| T03 | `00_connection_check.ipynb`: config, storage & Spark probes, pool check/pause | Asmaa | Maged | 4 | T02 | 🟩 |
| T04 | Azure resource group, ADLS Gen2, Synapse workspace & dedicated pool RBAC | Asmaa | Alaa | 6 | T01 | 🟨 |
| T05 | `source_system/schema.py` & `generator.py`: 7-table operational ERP state | Mohamed | Alaa | 12 | T01 | 🟩 |
| T06 | `source_system/problems.py`: randomized defect injectors + 0.8% quarantine budget | Mohamed | Esraa | 10 | T05 | 🟩 |
| T07 | `source_system/sink.py` & `api.py`: CSV/JSON/XLSX writer, `_control` SHA-256, CLI/HTTP | Mohamed | Asmaa | 8 | T05 | 🟩 |
| T08 | `cyberlife_ingest.py` & `00b` ingest: batch discovery, SHA-256 verify, `landing` → `raw` | Mohamed | Abdelrahman | 8 | T02, T07 | 🟩 |
| T09 | `cyberlife_profile.py` & `00b` profile: 31-rule in-memory Spark profiler & HTML/CSV reports | Abdelrahman | Esraa | 16 | T08 | 🟩 |
| T10 | `01_dimensional_model_design.ipynb`: grain, date bounds, `order_year` partition spec | Alaa | Abdelrahman | 8 | T08 | 🟩 |
| T11 | `02_raw_to_processed_cleaning.ipynb`: joins, birth-year & type rules, `quarantine/` | Abdelrahman | Esraa | 18 | T09, T10 | 🟩 |
| T12 | `04_dim_date.ipynb`: generated calendar, US federal holidays, `-1` Unknown | Abdelrahman | Alaa | 6 | T10 | 🟩 |
| T13 | `05_processed_to_curated.ipynb`: `_key_map` SKs, `reverse_geocoder`, `-1` Unknowns, `fact_sales` | Abdelrahman | Alaa | 18 | T11, T12 | 🟩 |
| T14 | `03_data_quality_checks.ipynb`: blocking Gates **G1** (`processed`), **G2** (`curated`), **G3** (`warehouse`) | Esraa | Abdelrahman, Alaa | 16 | T11, T13 | 🟩 |
| T15 | `tests/test_problem_coverage.py`: pytest proof for `all`, `random`, `none`, and contract match | Esraa | Mohamed | 8 | T06, T09 | 🟩 |
| T16 | `pipeline.py` & `docker-compose.yml` (+ `prefetch_jars.py`): Prefect/Papermill orchestration | Asmaa | Maged | 12 | T03, T14 | 🟨 |
| T17 | `06_warehouse_ddl_and_load.ipynb`: schema-driven T-SQL DDL, `COPY INTO`, stats, audit | Alaa | Asmaa | 16 | T13, T14 | 🟨 |
| T18 | `07_business_insights_and_erd.ipynb`: 18 T-SQL queries, `report.html`, `warehouse_erd.html`, pool pause | Esraa | Alaa | 14 | T17 | 🟨 |
| T19 | End-to-end Azure Synapse run (`adls` mode: `00` → `07` + G3) | Asmaa | Alaa, Esraa | 8 | T04, T17, T18 | ⬜ |
| T20 | Technical README, fresh-clone test, `runs/` screenshots & demo rehearsal | Maged | All | 12 | T16, T19 | 🟨 |

**Total planned effort:** ~228 h.

### 5.5 Working Agreements

#### Git workflow

- `main` is protected: changes arrive via pull requests with at least 1 reviewer (buddy).
- Branch names: `feature/<task-id>-<short-name>`, e.g. `feature/T11-processed-cleaning`.
- **Never commit secrets or local lake state** (`.env`, `lake_local/`, `source_state/`, `runs/` stay in `.gitignore`).

#### Notebooks

- Numbered sequentially to match `pipeline.py`: `00_`, `00b_`, `01_`, `02_`, `03_`, `04_`, `05_`, `06_`, `07_`.
- Executed copies with outputs are archived under `runs/<UTC_timestamp>/` by Papermill; source notebooks stay clean.

#### Repository layout

```
.
├── README.md
├── .env.example
├── requirements.txt
├── docker-compose.yml
├── prefetch_jars.py
├── pipeline.py
├── cyberlife_common.py
├── cyberlife_ingest.py
├── cyberlife_profile.py
├── 00_connection_check.ipynb
├── 00b_step_ingest_profile.ipynb
├── 01_dimensional_model_design.ipynb
├── 02_raw_to_processed_cleaning.ipynb
├── 03_data_quality_checks.ipynb
├── 04_dim_date.ipynb
├── 05_processed_to_curated.ipynb
├── 06_warehouse_ddl_and_load.ipynb
├── 07_business_insights_and_erd.ipynb
├── source_system/
│   ├── __init__.py
│   ├── schema.py
│   ├── generator.py
│   ├── problems.py
│   ├── sink.py
│   └── api.py
└── tests/
    └── test_problem_coverage.py
```

#### Definition of Done

- [ ] Code/notebook runs cleanly from start to finish without manual cell edits
- [ ] Passed relevant quality gate(s) (`03`) and `pytest tests/test_problem_coverage.py`
- [ ] No secrets, `.env`, or generated `lake_local/` / `runs/` data committed to Git

---

## 6. Risk Management

### 6.1 Method

**Score = Likelihood × Impact** (each 1–5). **15–25 🔴 High** · **8–14 🟠 Medium** · **1–7 🟢 Low**.

### 6.2 Risk Register

| ID | Risk | Category | L | I | Score | Level | Mitigation | Contingency | Owner |
|---|---|---|---|---|---|---|---|---|---|
| R01 | Azure Synapse dedicated SQL pool left Online, exhausting student credits | Cost | 4 | 4 | 16 | 🔴 | Budget alerts; `localfs` mode for all dev/tests; `PoolManager.pause()` at end of `07` + manual pause cell in `00` | Pause immediately via Synapse Studio / CLI; run remaining demos in `localfs` mode | Asmaa |
| R02 | `06` / `03-G3` / `07` untested against live Synapse Dedicated Pool & ADLS (`adls` mode) | Technical | 4 | 4 | 16 | 🔴 | Run `00_connection_check` with `CHECK_DW=True` early; test `COPY INTO` credential modes (`storage_key` / `sas` / `passthrough`) | Fix T-SQL/credential mismatches in dedicated test sprint; fall back to `localfs` curated validation if quota blocks | Asmaa / Alaa |
| R08 | Credentials (storage keys, SAS, SP secrets) committed in `.env` or notebooks | Security | 3 | 5 | 15 | 🔴 | `.env` gitignored; `.env.example` uses placeholders; `06` redacts `SECRET` before saving `02_load_copy_into.sql` | Rotate exposed keys/SP secret immediately and scrub Git history | Asmaa |
| R09 | Randomized defects exceed Gate G1 1% quarantine threshold or go undetected | Data | 3 | 4 | 12 | 🟠 | `problems.py` enforces 0.8% quarantine budget; `tests/test_problem_coverage.py` tests 100% rule detection | Inspect `reports/ingest_profile_*.html` and `quarantine/`, adjust cleaning rule in `02` | Esraa / Mohamed |
| R10 | ADLS / Synapse pool firewall or database permission errors (`db_owner` / Storage Blob Data Contributor) | Technical | 4 | 3 | 12 | 🟠 | `00_connection_check` fails fast with checklist; `connect()` probes storage WRITE + Spark WRITE | Grant RBAC / `CREATE USER ... FROM EXTERNAL PROVIDER` as workspace admin | Asmaa |
| R11 | Subtle schema/SCD drift between `05` and `03` (e.g., `valid_to` on `dim_product` `-1` Unknown member or stale observation text in `07`) | Technical | 3 | 3 | 9 | 🟠 | Cross-check `03` assertions against `05` edge cases (`-1` rows); align `07` notes with `01` grain verification | Patch notebook `05`/`07` and re-run `03-G2` | Alaa / Abdelrahman |
| R12 | Docker image / Windows Hadoop (`winutils.exe`) / Maven JAR download issues | Environment | 3 | 3 | 9 | 🟠 | `00` checks `winutils.exe` on Windows; `prefetch_jars.py` caches `hadoop-azure` in Docker image; `docker compose build` verified before delivery | Run natively with local Python + Java 17+ (`localfs` mode) | Maged / Asmaa |
| R13 | `reverse_geocoder` or 2-digit birth-year edge cases slow down or misclassify customers | Data | 2 | 3 | 6 | 🟢 | Single-process `mode=1` for cross-OS safety; explicit `age 18–79` rule + `ambiguous_day_month` NULLing | Keep raw columns (`*_raw`) and quality flags (`birth_date_quality`, `geo_in_us`) | Abdelrahman |
| R14 | Documentation or fresh-clone reproducibility lags behind code changes | Delivery | 3 | 4 | 12 | 🟠 | Fresh-clone test (`python -m source_system.api now` + `python pipeline.py --once`) in week 7 | Freeze features at MS5; dedicate final days to testing & docs | Maged |

### 6.3 Top Risks to Watch

1. **R02 Live Azure / Synapse validation:** `localfs` steps (`00`–`03-G2`) are tested natively, so validating `adls` mode and `06`/`03-G3`/`07` against a live dedicated pool is top priority before MS5.
2. **R01 Credit burn:** Always verify `PoolManager` pauses the dedicated pool after `07`.
3. **R08 Secret hygiene:** Never commit `.env` or unredacted `COPY INTO` secrets.

---

## 7. KPIs

> **Owner:** Maged (Project Lead), measured with Esraa

### 7.1 How Standard KPIs Map to CyberLife

| Common KPI | What it means for CyberLife |
|---|---|
| Response / runtime | End-to-end Prefect pipeline duration (`00` → `03-G2` locally, `00` → `07` on Azure) and `06` `COPY INTO` / `07` T-SQL query latency |
| System reliability | Pipeline pass rate across runs and 100% defect-detection recall in `00b` / `pytest` |
| Usability & trust | Reproducibility via `localfs` / Docker, automated gate coverage (G1–G3), and analytical insights delivered |

### 7.2 KPI Catalog

#### Delivery & Reproducibility

| ID | KPI | Definition | Target | Source | Owner |
|---|---|---|---|---|---|
| DEL-1 | Deliverable completion | Required deliverables marked done ÷ 9 | 100% by MS6 | Deliverables table | Maged |
| USE-1 | Analytical queries & visuals | Working insight queries in `07` + live-catalog ERD | 18 queries + `report.html` + `warehouse_erd.html` | `07_business_insights_and_erd.ipynb` | Esraa |
| USE-2 | Fresh-clone reproducibility | Reviewers outside owner running `pipeline.py --once --generate-source` cleanly | ≥ 2 reviewers | Fresh-clone log | Maged |

#### Pipeline Reliability & Performance

| ID | KPI | Definition | Target | Source | Owner |
|---|---|---|---|---|---|
| REL-1 | Pipeline run success rate | Successful Prefect runs ÷ total non-intentional-fail runs | ≥ 95% | `runs/` + Prefect logs | Asmaa |
| REL-2 | Defect-coverage recall | Injectable source defect rules caught by `00b` profiler | 100% (0 false alarms on clean extracts) | `pytest tests/test_problem_coverage.py` | Esraa |
| PERF-1 | End-to-end runtime | Full Prefect run (`00` → `03-G2` local / `00` → `07` Azure) | ≤ 30 min | Prefect flow logs | Asmaa |
| PERF-2 | Storage reduction | Curated/processed Parquet size vs. raw CSV/JSON/XLSX | ≥ 50% smaller | Lake file sizes (`01`, `00`) | Mohamed |
| PERF-3 | Warehouse `COPY INTO` time | Parallel load duration per table in `06` | Logged per run (baseline) | `06` step logs | Alaa |

#### Data Quality

| ID | KPI | Definition | Target | Source | Owner |
|---|---|---|---|---|---|
| DQ-1 | Blocking gate pass rate | Runs passing `03` across G1 (`processed`), G2 (`curated`), G3 (`warehouse`) | 100% of `block` checks | `reports/dq_<layer>_*.json` | Esraa |
| DQ-2 | Row-count reconciliation | Entities where `processed + quarantine == raw` and `dw == curated` | 100% | `02` manifest & `03` reports | Esraa |
| DQ-3 | Quarantine & Unknown FK rates | Quarantined rows per entity and `-1` Unknown FK rate in `fact_sales` | ≤ 1% (blocking threshold) | `03` G1 & G2 reports | Abdelrahman |
| DQ-4 | Key integrity & measure parity | Null/duplicate PKs & SKs; `SUM(sales_amount)` & `SUM(quantity)` match across layers | 0 key violations; exact sum match | `03` G1, G2, G3 reports | Alaa |

#### Security & Cost

| ID | KPI | Definition | Target | Source | Owner |
|---|---|---|---|---|---|
| SEC-1 | Secrets in repository | Credentials committed in Git history or `warehouse/ddl/` scripts | 0 | Git diff + `06` redaction check | Asmaa |
| COST-1 | Idle dedicated pool | Pool left `Online` outside active `06`/`03-G3`/`07` runs | 0 occurrences (`Paused` verified) | `PoolManager.state()` / Azure portal | Asmaa |

### 7.3 Definition of Project Success

The project is successful at MS6 when:
1. All 9 deliverables are complete (DEL-1).
2. `tests/test_problem_coverage.py` passes with 100% defect detection and zero false alarms (REL-2).
3. Gates G1, G2, and G3 pass end-to-end with exact row and financial reconciliation (DQ-1–DQ-4).
4. `report.html` and `warehouse_erd.html` render all 18 T-SQL insights and the live `dw` catalog schema (USE-1).
5. Zero secrets are leaked, the dedicated SQL pool auto-pauses after `07` (SEC-1, COST-1), and teammates can reproduce the pipeline from the README (USE-2).