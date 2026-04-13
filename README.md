# Multi-Source Data Lakehouse for Healthcare Claims

## Project Overview

An end-to-end data engineering project built on Databricks (free edition) that ingests healthcare data from 3 different source formats, enforces data quality, tracks historical changes, and serves analytics through a star schema and interactive dashboard.

The project follows the Medallion Architecture (Bronze - Silver - Gold) pattern using Delta Lake for ACID transactions, time travel, and schema evolution.

---

## Problem Statement

Healthcare organizations deal with data scattered across multiple systems and formats - structured claims from billing systems, semi-structured provider data from APIs, and unstructured clinical notes from EHR systems. This fragmented data makes it difficult to answer critical business questions like:

- Which insurance payers have the highest denial rates?
- How do in-network vs out-of-network costs compare?
- Which patients are high-risk based on claim history and clinical vitals?
- How have provider specialties and network statuses changed over time?
- Are there data quality issues in incoming feeds that need attention?

This project builds a unified lakehouse that brings all these sources together, cleans and validates the data, tracks historical changes, and serves it through a dimensional model optimized for analytics.

---

## Architecture

```
Source Layer          Bronze Layer          Silver Layer              Gold Layer           Analytics
(3 formats)          (Raw Delta)           (Cleaned + Validated)     (Star Schema)        (Dashboard)
                                                                   
CSV Claims ---------> bronze_claims ------> silver_claims ---------> gold_fact_claims ---> 12 Visualizations
                      (as-is + metadata)    (dedup, type cast, DQ)   (measures + keys)    
                                                                                          - Monthly Trends
JSON Providers -----> bronze_providers ---> silver_providers -------> gold_dim_provider    - Denial Analysis
                      (as-is + metadata)    (flatten JSON, DQ)       (current snapshot)   - Cost by Specialty
                                            |                                              - Risk Patients
                                            v                        gold_dim_patient      - Network Compare
                                            dim_provider_scd2        (aggregated stats)    - Diagnosis View
                                            (SCD Type 2)                                   - Quarterly Trends
                                                                     gold_dim_date         - Provider Perf
PDF Clinical Notes -> bronze_notes -------> silver_clinical_notes    (calendar + fiscal)   - Payer Mix
                      (as-is + metadata)    (regex NLP extraction)                         - Risk Distribution
                                                                     gold_dim_diagnosis    - DQ Scorecard
                                            data_quality_log         (ICD-10 codes)        - KPI Counters
                                            (DQ metrics tracking)    
                                                                     gold_dim_payer
                                                                     (insurance companies)
```

---

## Tech Stack

- **Platform:** Databricks (free edition with Unity Catalog)
- **Compute:** Serverless SQL Warehouse
- **Storage:** Managed Delta Tables under Unity Catalog
- **Language:** PySpark, Spark SQL
- **Key Features Used:** Delta Lake, Unity Catalog, Medallion Architecture, Databricks Dashboards

---

## Project Structure

```
healthcare-lakehouse/
|
|-- 00_setup_and_data_generation.py    # Phase 1: Synthetic data generation (16 cells)
|-- 01_bronze_ingestion.py             # Phase 2: Raw ingestion with metadata (11 cells)
|-- 02_silver_transformations.py       # Phase 3: Cleaning, DQ, SCD2, NLP (27 cells)
|-- 03_gold_star_schema.py             # Phase 4: Star schema construction (14 cells)
|-- 04_analytics_queries.py            # Phase 5: Analytical queries (14 cells)
|-- dashboard/                         # Screenshots of the analytics dashboard
|-- README.md                          # This file
```

---

## Phase Details

### Phase 1 - Data Generation

Generated realistic synthetic healthcare data to simulate a multi-source ingestion scenario. Intentionally injected data quality issues for testing downstream cleaning logic.

**Data sources created:**
- Claims records as structured data with diagnosis codes, procedure codes, amounts, and dates
- Provider records as nested JSON with address structs and certification arrays
- Provider update records with changed specialties and network statuses for SCD Type 2 testing
- Clinical notes simulating parsed PDF text with embedded vitals, diagnoses, and medications

**Dirty data injected:** null amounts, negative values, future dates, empty NPIs, duplicate rows

**Output:** 4 managed Delta tables in the landing zone - landing_claims, landing_providers, landing_providers_update, landing_clinical_notes

---

### Phase 2 - Bronze Layer (Raw Ingestion)

Ingested all landing zone data into Delta tables as-is with no transformations. Added metadata columns for lineage tracking so that any downstream issue can be traced back to exactly what arrived and when.

**Metadata columns added to every bronze table:**
- _ingestion_timestamp - when the row was ingested
- _source_format - original file format (CSV, JSON, PDF_PARSED)
- _source_table - which landing table it came from

**Output:** 4 managed Delta tables - bronze_claims, bronze_providers, bronze_providers_update, bronze_clinical_notes

---

### Phase 3 - Silver Layer (Cleaned + Quality Enforced)

Transformed raw bronze data into clean, validated, analytics-ready tables. This is where data quality enforcement, business logic, and historical tracking happen.

**Key transformations:**

**Claims:**
- Type casting (string to double, string to date)
- Deduplication on claim_id
- Derived column: processing_days (days between service and submission)
- DQ checks: drop null/negative amounts, future dates, empty NPIs

**Providers:**
- Flattened nested JSON address struct into 4 columns (street, city, state, zip)
- Converted certifications array into comma-separated list + count
- DQ checks: fail if NPI is null, warn on missing specialty

**Clinical Notes:**
- Regex-based entity extraction from unstructured text:
  - Blood pressure (systolic and diastolic)
  - Heart rate
  - Diagnosis
  - Medication
  - Follow-up weeks
- Derived columns: note_length, word_count
- DQ checks: drop rows with null patient_id

**SCD Type 2 on Providers:**
- Tracked columns: specialty, network_status, practice_name, city, state, phone, accepts_medicaid
- When a provider record changes: close the old record (set valid_to and is_current = false), insert a new record (new valid_from, is_current = true, incremented record_version)
- Enables point-in-time queries like "what was this provider's specialty 6 months ago"

**Custom Data Quality Framework:**
Built a reusable DataQualityChecker class that simulates Delta Live Tables expectations since DLT is not available on the free edition:
- expect() - warn on violation, keep the row
- expect_or_drop() - drop violating rows
- expect_or_fail() - raise exception if any violation
- All results logged to a data_quality_log Delta table for monitoring

**Output:** 5 managed Delta tables - silver_claims, silver_providers, silver_clinical_notes, dim_provider_scd2, data_quality_log

---

### Phase 4 - Gold Layer (Star Schema)

Transformed cleaned silver tables into a dimensional model optimized for analytics. The star schema design makes it easy for analysts and dashboards to query healthcare cost data with straightforward joins.

**Star Schema Design:**

```
                         dim_date
                    (calendar + fiscal)
                           |
  dim_patient       fact_claims        dim_provider
  (stats + risk)   (claim measures)    (current from SCD2)
                           |
                    dim_diagnosis       dim_payer
                    (ICD-10 codes)     (insurers + type)
```

**Dimension tables:**
- gold_dim_date - date hierarchy with year, quarter, month, fiscal year, fiscal quarter, weekend flag
- gold_dim_patient - aggregated stats from claims and notes, risk tier classification (HIGH/MEDIUM/LOW)
- gold_dim_provider - current-state snapshot from SCD2 table
- gold_dim_diagnosis - ICD-10 code descriptions and clinical categories
- gold_dim_payer - insurance company names with commercial vs government classification

**Fact table:**
- gold_fact_claims - claim-level grain with measures: claim_amount, approved_amount, out_of_pocket, denial_flag, approval_ratio, processing_days

**Referential integrity validated** across all fact-to-dimension joins to ensure no orphan records.

**Output:** 6 managed Delta tables - gold_dim_date, gold_dim_patient, gold_dim_provider, gold_dim_diagnosis, gold_dim_payer, gold_fact_claims

---

### Phase 5 - Analytics and Dashboard

Ran 12 analytical queries against the gold star schema and built an interactive dashboard in Databricks.

**Queries and visualizations:**

| # | Analysis | Chart Type | Business Question |
|---|----------|-----------|-------------------|
| 1 | Monthly Trends | Line/Combo | How are claim volumes and costs trending over time? |
| 2 | Denial By Payer | Horizontal Bar | Which insurers reject the most claims? |
| 3 | Cost By Specialty | Vertical Bar | Where is the most money being spent? |
| 4 | High Risk Patients | Table | Who are the most expensive patients? |
| 5 | Network Comparison | Grouped Bar | How do in-network vs out-of-network costs differ? |
| 6 | Diagnosis Breakdown | Bar | Which diagnoses drive the most cost and denials? |
| 7 | Quarterly Trends | Combo (bar+line) | Are denial rates correlated with billing volume? |
| 8 | Provider Performance | Scatter | Which providers have high volume, cost, and denials? |
| 9 | Payer Mix | Donut | What is the commercial vs government split? |
| 10 | Risk Distribution | Pie | How are patients distributed across risk tiers? |
| 11 | DQ Scorecard | Table | Are there data quality issues in the pipeline? |
| 12 | KPI Counters | Counter | What are the headline metrics? |

---

## Key Design Decisions

**Why Medallion Architecture?**
Separates concerns cleanly. Bronze preserves raw data for auditability, Silver handles cleaning and validation, Gold serves analytics. If a DQ rule changes, you re-run Silver without touching Bronze. If a dashboard needs a new metric, you adjust Gold without re-ingesting.

**Why SCD Type 2?**
Healthcare provider data changes over time - doctors switch specialties, change network affiliations, move practices. SCD Type 2 preserves the full history so you can answer questions like "how many claims were filed when this provider was in-network vs out-of-network."

**Why a Custom DQ Framework?**
Delta Live Tables (DLT) is not available on the free edition. The DataQualityChecker class replicates the three DLT expectation levels (warn, drop, fail) and logs all results for monitoring. This pattern is transferable to production DLT when upgrading.

**Why Star Schema?**
Healthcare analysts think in dimensions - "show me costs by payer by quarter" or "compare denial rates across specialties." A star schema with a fact table surrounded by dimensions makes these queries simple joins instead of complex multi-hop transformations.

**Why Managed Tables Instead of DBFS Paths?**
The workspace has DBFS disabled (common in newer Databricks editions). Managed tables under Unity Catalog are the modern best practice anyway - they provide governance, lineage tracking, and access control out of the box.

---

## Skills Demonstrated

- Delta Lake (ACID transactions, time travel, schema evolution, DESCRIBE HISTORY)
- Medallion Architecture (Bronze, Silver, Gold layers)
- Data Quality enforcement (custom framework simulating DLT expectations)
- SCD Type 2 implementation (historical tracking with surrogate keys and versioning)
- Star Schema design (fact and dimension tables with referential integrity checks)
- PySpark transformations (type casting, dedup, joins, window functions, regex extraction)
- Semi-structured data handling (JSON flattening, nested struct/array processing)
- Unstructured data processing (regex-based NLP entity extraction from clinical text)
- Unity Catalog (catalog, schema, managed tables)
- Databricks Dashboards (12 visualizations with multiple chart types)
- Spark SQL analytics (aggregations, joins across star schema)

---

## How to Run

1. Sign up for Databricks free edition at https://community.cloud.databricks.com/
2. Create a new workspace and navigate to your user folder
3. Create 5 notebooks and paste the code from each phase
4. Run notebooks in order: Phase 1 -> Phase 2 -> Phase 3 -> Phase 4 -> Phase 5
5. Build the dashboard using the 12 SQL datasets from Phase 5

**Prerequisites:**
- Databricks workspace with Unity Catalog enabled
- Serverless compute or single-user cluster with runtime 14.3 LTS or later
- No external dependencies - all data is generated synthetically

**Estimated time:** 3-5 hours for the full run-through with dashboard setup

---

## Dashboard Screenshots

(Add your dashboard screenshots here)

---

## Future Enhancements

- Add streaming ingestion using Structured Streaming with Auto Loader
- Build a claim denial prediction model using MLflow
- Implement Unity Catalog row-level and column-level security
- Add data lineage visualization
- Schedule the pipeline using Databricks Workflows
- Add more DQ rules and track pass rate trends over time
- Write unit tests for transformations using pytest

