# Data Cleaning, Domain Separation & Parquet ETL (Task 2)

This document records the methodology, design decisions, and verified execution metrics for **Task 2** of **NYC 311 Pulse** on the **2025 NYC 311 Service Requests** dataset (`3,655,759` rows, `44` columns, `2.37 GB` raw CSV).

---

## 1. Pipeline Overview

```text
HDFS Raw Zone (/nyc311/raw/nyc311_2025.csv — 2.37 GB, 44 cols, 3,655,759 rows)
       │
       ├──► 1. Explicit String Ingestion (safe `location` handling, leading zeros preserved)
       ├──► 2. Hidden-Missing Normalization ("", "Unspecified", "N/A", "NA", "0 Unspecified" -> NULL)
       ├──► 3. Type Enforcement & Validation (timestamps, 916 date-order fixes, NYC lat/lon bounds, ints)
       │
       ├──► 4. Domain Separation (BEFORE dropping sparse columns!)
       │         ├── /nyc311/processed/domains/taxi_complaints/             (36,225 rows | 2.66 MB)
       │         ├── /nyc311/processed/domains/bridge_highway_complaints/   (18,970 rows | 0.82 MB)
       │         ├── /nyc311/processed/domains/park_facility_complaints/    (16,878 rows | 1.11 MB)
       │         ├── /nyc311/processed/domains/vehicle_complaints/         (157,996 rows | 11.08 MB)
       │         ├── /nyc311/processed/domains/dsny_derelict_vehicles/      (11,783 rows | 0.72 MB)
       │         └── /nyc311/processed/domains/dsny_graffiti_sla/           (16,614 rows | 1.03 MB)
       │
       └──► 5. Main Dataset Pruning & Partitioned Snappy Parquet Export
                 └── /nyc311/processed/nyc311_2025_cleaned/ (year=2025/month=1..12 | 252.63 MB)
```

---

## 2. Why Separate Related Sparse Columns Instead of Dropping Them?

After normalizing hidden missing tokens (`"Unspecified"`, `"N/A"`, etc.) to `NULL`, **10 columns** exhibited **95.68% to 99.93% missingness** across the full 3.66M-row table. In a naive cleaning pass, all 10 would be dropped—discarding valuable operational attributes such as taxi pickup locations, highway segments, named park facilities, vehicle classes, DSNY garage facilities, and graffiti SLA due dates.

Data profiling proved that each sparse column is **not randomly missing**—it is structurally populated only for specific municipal domains:

| Separated Domain Dataset | Selection Rule | Rows | Domain-Specific Columns Preserved | Parquet Size | Dominant Agencies / Complaint Types |
| :--- | :--- | ---: | :--- | ---: | :--- |
| **`taxi_complaints`** | `taxi_company_borough IS NOT NULL OR taxi_pick_up_location IS NOT NULL OR agency = 'TLC'` | **36,225** | `taxi_company_borough`, `taxi_pick_up_location`, `vehicle_type` | 2.66 MB | 100% **TLC** (For Hire Vehicle Complaint, Taxi Complaint, Lost Property) |
| **`bridge_highway_complaints`** | Any of the 4 bridge/highway columns `IS NOT NULL` | **18,970** | `bridge_highway_name`, `bridge_highway_direction`, `bridge_highway_segment`, `road_ramp` | 0.82 MB | DHS Homeless Assistance, NYPD Panhandling/Encampment/Traffic, DOT Highway & Bridge Conditions |
| **`park_facility_complaints`** | `park_facility_name IS NOT NULL` (excluding `"Unspecified"`) | **16,878** | `park_facility_name` | 1.11 MB | NYPD Noise - Park (8,281), DPR Maintenance/Facility (7,249), DOE School Maintenance (923) |
| **`vehicle_complaints`** | `vehicle_type IS NOT NULL` | **157,996** | `vehicle_type` | 11.08 MB | NYPD Abandoned Vehicle, Illegal Parking, Noise - Vehicle (Car, SUV, Van, Truck, Other) |
| **`dsny_derelict_vehicles`** | `facility_type IS NOT NULL` | **11,783** | `facility_type` | 0.72 MB | 100% **DSNY** (`DSNY Garage` — Derelict Vehicles) |
| **`dsny_graffiti_sla`** | `due_date IS NOT NULL` | **16,614** | `due_date` (`TIMESTAMP`) | 1.03 MB | 100% **DSNY** (Graffiti SLA tracking) |

All 6 domain datasets inherit the **exact same 24 cleaned core columns + `year`, `month`** as the main dataset, making joins on `unique_key` or standalone domain analytics trivial.

---

## 3. Data Quality Audit & Cleaning Rules Applied

| Check / Rule | Verified Result on 2025 Dataset | Action Taken |
| :--- | :--- | :--- |
| **Row & Key Uniqueness** | `3,655,759` rows, `3,655,759` unique `unique_key`, `0` duplicates | Confirmed 1:1 primary key integrity |
| **Hidden Missing Normalization** | `""`, `"unspecified"`, `"n/a"`, `"na"`, `"0 unspecified"` (case-insensitive) | Converted to SQL `NULL`; trimmed leading/trailing whitespace on all string columns |
| **Timestamp Parsing** | `0` invalid `created_date` records | Cast `created_date`, `closed_date`, `resolution_action_updated_date` (and `due_date` in `dsny_graffiti_sla`) to `TIMESTAMP` |
| **Impossible Date Order** | **`916`** records had `closed_date < created_date` | Set `closed_date = NULL` on those 916 rows while retaining the request records |
| **NYC Coordinate Validation** | `0` out-of-bounds values (`latitude` in `[40.4, 41.0]`, `longitude` in `[-74.3, -73.6]`) | Cast to `DOUBLE`; out-of-range coordinates coerced to `NULL` |
| **Numeric & ID Typing** | `council_district` -> `INT`; `police_precinct` digits extracted via `(\d+)` -> `INT` | `unique_key`, `incident_zip`, `bbl` kept as `STRING` to preserve leading zeros |
| **Redundant Column Verification** | `borough == park_borough` on **3,655,759 / 3,655,759 (100.00%)** rows | Dropped `park_borough`, plus redundant spatial (`location`, `x/y_coordinate_state_plane`) and secondary street fields (`landmark`, `cross_street_1/2`, `intersection_street_1/2`, `address_type`) from main dataset |
| **Legitimate Null Retention** | `status` (171 NULL), `complaint_type` (42 NULL), `borough` (2,608 NULL), `latitude/longitude` (50,160 NULL) | Retained as `NULL` — **0 rows deleted** and **0 fabricated imputations** |

---

## 4. Storage Efficiency (CSV vs. Snappy Parquet)

| Dataset | Format | Size | Compression vs. Raw CSV |
| :--- | :--- | ---: | :--- |
| Raw `/nyc311/raw/nyc311_2025.csv` | Uncompressed CSV (19 HDFS blocks) | **2,549.69 MB** (2.37 GB) | Baseline |
| Main `/nyc311/processed/nyc311_2025_cleaned/` | Partitioned Snappy Parquet (`year`/`month`) | **252.63 MB** | **90.1% smaller (~10x)** |
| All 6 Domain Datasets `/nyc311/processed/domains/*` | Snappy Parquet | **17.42 MB** | Preserves all 10 sparse columns |
| **Total Processed Zone (`/nyc311/processed/`)** | **Snappy Parquet** | **270.05 MB** | **89.4% smaller overall** |

---

## 5. Reproducibility

- **PySpark Python Script (HDFS):** `python src/etl/clean_and_split_nyc311.py --config config/spark_config.yaml --mode hdfs`
- **PySpark Python Script (Local):** `python src/etl/clean_and_split_nyc311.py --config config/spark_config.yaml --mode local`
- **Interactive Notebook:** [notebooks/02_data_cleaning_and_parquet_etl.ipynb](../notebooks/02_data_cleaning_and_parquet_etl.ipynb)
- **Execution Log:** [logs/cleaning_pipeline_report.txt](../logs/cleaning_pipeline_report.txt)
