# Data model, pagination, and SCD Type 2 design

This document covers the table structure, join keys, pagination loop, and SCD Type 2 logic used in the FHIR Medallion Lakehouse pipeline.

## Medallion layers

| Layer | Format | Path or table name | Role |
| :--- | :--- | :--- | :--- |
| Raw | JSON (`application/fhir+json`) | `Files/raw/<resource>/load_date=YYYY-MM-DD/page_NNN.json` | Saves FHIR Bundle responses by resource and date before parsing. |
| Bronze | Delta table | `bronze_patient`, `bronze_encounter`, `bronze_observation`, `bronze_condition` | Appends resource JSON rows with ingestion timestamps and request URLs. |
| Silver | Delta table | `silver_patient`, `silver_encounter`, `silver_observation`, `silver_condition` | Holds typed columns, deduplicated rows, and SCD Type 2 version history. |
| Gold | SQL view | `gold_patient`, `gold_encounter`, `gold_observation`, `gold_condition`, `gold_patient_clinical_summary` | Exposes active rows (`is_current = true`) for queries and reports. |

## Gold entity relationships

In FHIR R4, `Encounter`, `Observation`, and `Condition` point to `Patient` through `subject.reference` (`Patient/<id>`). `Observation` and `Condition` can also link to `Encounter` through `encounter.reference` (`Encounter/<id>`). Silver strips the `Patient/` and `Encounter/` prefixes so joins match on plain IDs.

```mermaid
erDiagram
    GOLD_PATIENT ||--o{ GOLD_ENCOUNTER : "has"
    GOLD_PATIENT ||--o{ GOLD_OBSERVATION : "subject of"
    GOLD_PATIENT ||--o{ GOLD_CONDITION : "diagnosed with"
    GOLD_ENCOUNTER ||--o{ GOLD_OBSERVATION : "recorded during"
    GOLD_ENCOUNTER ||--o{ GOLD_CONDITION : "diagnosed during"

    GOLD_PATIENT {
        string patient_id PK
        string family_name
        string given_name
        string gender
        date birth_date
        boolean active
        timestamp last_updated
        timestamp version_valid_from
        timestamp extraction_timestamp
    }

    GOLD_ENCOUNTER {
        string encounter_id PK
        string patient_id FK
        string status
        string encounter_class
        timestamp period_start
        timestamp period_end
        timestamp last_updated
        timestamp version_valid_from
        timestamp extraction_timestamp
    }

    GOLD_OBSERVATION {
        string observation_id PK
        string patient_id FK
        string encounter_id FK
        string status
        string code_system
        string code_value
        string code_display
        double value_quantity
        string value_unit
        timestamp effective_datetime
        timestamp last_updated
        timestamp version_valid_from
        timestamp extraction_timestamp
    }

    GOLD_CONDITION {
        string condition_id PK
        string patient_id FK
        string encounter_id FK
        string clinical_status
        string verification_status
        string code_system
        string code_value
        string code_display
        timestamp onset_datetime
        timestamp last_updated
        timestamp version_valid_from
        timestamp extraction_timestamp
    }
```

### Table join keys

| Parent | Child | Join key | Cardinality | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `gold_patient` | `gold_encounter` | `patient_id` | 1 : many | Matches visits to a patient. |
| `gold_patient` | `gold_observation` | `patient_id` | 1 : many | Matches observations to a patient. |
| `gold_patient` | `gold_condition` | `patient_id` | 1 : many | Matches conditions to a patient. |
| `gold_encounter` | `gold_observation` | `encounter_id` | 1 : many | Nullable when an observation is not tied to an encounter. |
| `gold_encounter` | `gold_condition` | `encounter_id` | 1 : many | Nullable when a condition has no encounter link. |

## Incremental fetch and pagination

1. `get_date_slices` splits `start_date` and `num_days` (3 days by default) into daily windows `[YYYY-MM-DD, YYYY-MM-(DD+1))` and queries `_lastUpdated=ge<start>&_lastUpdated=lt<end>`.
2. `fetch_fhir_resource_day` starts with `_count` and `_sort=_lastUpdated`, checks `Bundle.link` for `relation == "next"`, and follows that URL until no `next` link appears or `max_pages_per_day` is hit.
3. Failed HTTP calls retry up to `max_retries` times with backoff (`1s`, `2s`, `4s`), with a `request_delay_seconds` pause between page requests.

## Audit and lineage columns

Bronze and Silver rows keep these tracking fields:

| Field | Tables | What it records |
| :--- | :--- | :--- |
| `extraction_timestamp` | Bronze, Silver, Gold | UTC time when the API request ran. |
| `saved_timestamp` | Bronze, Silver | UTC time when the batch was written to Delta. |
| `api_url_or_params` | Bronze, Silver | Full request URL returned by the client for that page. |
| `load_date` | Raw, Bronze | Date partition (`YYYY-MM-DD`) for the slice. |
| `pipeline_audit_log` | Control table | Logs `run_id`, `resource_type`, date bounds, `pages_fetched`, `bronze_rows_ingested`, `silver_scd2_changes`, `status`, and `error_message`. |

## SCD Type 2 behavior

`apply_scd_type_2` in `00_config_and_helpers.ipynb` handles updates in three steps:

1. Deduplicates each batch by `resource_id`, keeping the row with the latest `last_updated` (then `extraction_timestamp`).
2. Hashes the resource's `tracked_columns` from `DEFAULT_CONFIG` into a SHA-256 `row_hash`.
3. Compares `row_hash` against `is_current = true` rows in Silver:
   - New `resource_id`: inserts with `effective_from = extraction_timestamp`, `effective_to = NULL`, and `is_current = true`.
   - Changed `row_hash`: sets `is_current = false` and `effective_to = current_timestamp()` on the old row, then appends the new row with `is_current = true` and `effective_to = NULL`.
   - Same `row_hash`: skips the row so re-running the same data does not add versions.
