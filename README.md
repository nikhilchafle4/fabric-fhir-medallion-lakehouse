# FHIR API Incremental Ingestion & Medallion Lakehouse

This repository contains an end-to-end Medallion Lakehouse pipeline (`Raw -> Bronze -> Silver -> Gold`) built on **Microsoft Fabric** using **PySpark**, **Delta Lake**, and **Fabric Data Pipelines**. It incrementally pulls paginated clinical data from the public **HAPI FHIR R4 API** (`https://hapi.fhir.org/baseR4`) and processes four core resources in strict dependency order:

$$
\text{Patient} \rightarrow \text{Encounter} \rightarrow \text{Observation} \rightarrow \text{Condition}
$$

---

## Architecture Overview

```text
[HAPI FHIR R4 API]
        │  Incremental _lastUpdated window + Bundle next-link pagination
        ▼
[1. RAW LAYER]    ──► OneLake Files: Files/raw/{resource}/load_date=YYYY-MM-DD/page_NNN.json
        │
        ▼
[2. BRONZE LAYER] ──► Append-only Delta Tables (bronze_*) + ingestion audit metadata
        │
        ▼
[3. SILVER LAYER] ──► Cleaned, deduplicated Delta Tables (silver_*) with SCD Type 2 history
        │
        ▼
[4. GOLD LAYER]   ──► Analytical SQL Views (gold_*) filtered to active records (is_current = TRUE)
```

### How Each Layer Works

1. **Raw Layer (`OneLake Files`)**
   Saves the unmodified FHIR `Bundle` JSON payloads exactly as returned by the API, partitioned by resource name and load date (`Files/raw/{resource}/load_date={YYYY-MM-DD}/page_{NNN}.json`).

2. **Bronze Layer (`Delta Tables`)**
   Parses out individual resource entries from each page and appends them to `bronze_patient`, `bronze_encounter`, `bronze_observation`, and `bronze_condition`. Every record carries ingestion lineage columns:
   * `extraction_timestamp`: UTC timestamp when the API call ran
   * `saved_timestamp`: UTC timestamp when the batch landed in Bronze
   * `api_url_or_params`: Exact paginated endpoint URL called
   * `load_date`: Incremental partition date

3. **Silver Layer (`Delta Tables + SCD Type 2`)**
   Flattens nested FHIR JSON fields into typed columns, removes duplicate `resource_id` entries within each load, and tracks historical changes using **Slowly Changing Dimension Type 2 (SCD Type 2)**:
   * `row_hash`: SHA-256 hash of tracked business fields used to detect updates across daily runs
   * `effective_from`: Timestamp when that version of the record became active
   * `effective_to`: Timestamp when the version was replaced (`NULL` while active)
   * `is_current`: Boolean flag (`TRUE` for the latest version, `FALSE` for historical rows)

4. **Gold Layer (`SQL Views`)**
   Exposes clean, reporting-ready views (`gold_patient`, `gold_encounter`, `gold_observation`, `gold_condition`) in the Lakehouse SQL Analytics Endpoint. These views filter to `WHERE is_current = TRUE` and strip FHIR reference prefixes (such as `"Patient/"` and `"Encounter/"`) so downstream queries and Power BI models can join tables directly.

---

## Data Model & Table Relationships

### Core Objects

| Layer | Table / View | Primary Key | Foreign Keys | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Gold** | `gold_patient` | `patient_id` | — | Current patient demographics (`gender`, `birth_date`). |
| **Gold** | `gold_encounter` | `encounter_id` | `patient_id` | Current patient visits and clinical encounters. |
| **Gold** | `gold_observation` | `observation_id` | `patient_id`, `encounter_id` | Current vital signs, lab results, and clinical observations. |
| **Gold** | `gold_condition` | `condition_id` | `patient_id`, `encounter_id` | Current patient diagnoses and clinical conditions. |
| **Audit** | `pipeline_audit_log` | `run_id`, `resource_name` | — | Tracks pipeline run times, pages fetched, row counts, and status. |

### Relationships

* **`gold_patient` (1) $\rightarrow$ `gold_encounter` (Many):** Linked on `gold_patient.patient_id = gold_encounter.patient_id`.
* **`gold_patient` (1) $\rightarrow$ `gold_observation` (Many):** Linked on `gold_patient.patient_id = gold_observation.patient_id`.
* **`gold_patient` (1) $\rightarrow$ `gold_condition` (Many):** Linked on `gold_patient.patient_id = gold_condition.patient_id`.
* **`gold_encounter` (1) $\rightarrow$ `gold_observation` / `gold_condition` (Many):** Linked on `encounter_id` whenever an encounter reference is present on the FHIR record.

---

## Project Structure

```text
fhir-lakehouse-assignment/
├── README.md                          # Project overview, setup steps, and data model
├── notebooks/
│   ├── 00_config_and_helpers.ipynb    # Shared config dictionary, HTTP retry client, and SCD2 helpers
│   ├── 01_ingest_fhir_medallion.ipynb # Parameterized Raw -> Bronze -> Silver ingestion notebook
│   └── 02_create_gold_views.sql       # SQL definitions for Gold reporting views
├── pipeline/
│   └── fhir_medallion_pipeline.json   # Fabric Data Pipeline definition for sequential runs
└── docs/
    └── data_model_and_scd2.md         # Field-level FHIR mappings and SCD Type 2 test notes
```

---

## Running the Project

### Prerequisites

* A **Microsoft Fabric** workspace (works on the 60-day Free Trial) with a Lakehouse named `fhir_medallion_lh`.
* Standard Fabric Spark runtime packages (`requests`, `pyspark`, `delta-spark` are pre-installed).

### Deployment Steps

1. **Create the Lakehouse:** Create a Lakehouse named `fhir_medallion_lh` in your Fabric workspace.
2. **Import Notebooks:** Upload `notebooks/00_config_and_helpers.ipynb` and `notebooks/01_ingest_fhir_medallion.ipynb` into the workspace and attach both to `fhir_medallion_lh`.
3. **Review Configuration:** Open `00_config_and_helpers.ipynb` to adjust run parameters if needed. All environment settings live in config or pipeline parameters rather than inside transformation code:
   * `base_url`: `https://hapi.fhir.org/baseR4`
   * `start_date` / `end_date`: 2–3 day `_lastUpdated` window (for example, `2026-12-10` to `2026-12-13`)
   * `page_size`: `100` (`_count`)
   * `max_pages`: `25` (page cap per resource/day to avoid public server throttling)
4. **Run the Pipeline:**
   * Import `pipeline/fhir_medallion_pipeline.json` (or wire four sequential **Notebook** activities in a Fabric Data Pipeline):
     `Ingest_Patient` $\rightarrow$ `Ingest_Encounter` $\rightarrow$ `Ingest_Observation` $\rightarrow$ `Ingest_Condition`
   * Each step passes its `resource_name` parameter into `01_ingest_fhir_medallion.ipynb` and writes a summary entry to `pipeline_audit_log`.
5. **Create Gold Views:** Open the Lakehouse **SQL Analytics Endpoint** and run `notebooks/02_create_gold_views.sql` to publish all `gold_*` views.

---

## Design Decisions

* **Pagination & Rate-Limit Handling:** Queries use FHIR `_lastUpdated` bounds (`ge` and `lt`) and follow `Bundle.link[relation="next"]` URLs until exhausted or `max_pages` is reached, with short backoff retries for transient HTTP errors.
* **Safe Re-Runs (Idempotency):** Re-running the pipeline for an already ingested date window compares incoming `row_hash` values against active Silver rows. Unchanged records are skipped; changed records expire the old row (`is_current = FALSE`, `effective_to = current_timestamp()`) and insert a new active version.
* **No Hardcoded Parameters:** Base URLs, date ranges, tracked columns, and target table names are passed via configuration dictionaries and pipeline activity parameters.