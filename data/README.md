# NYC 311 Service Requests Dataset — Data Dictionary & Processed Datasets

## 1. Dataset Overview

| Property | Details |
| :--- | :--- |
| **Dataset Name** | 311 Service Requests from 2020 to Present (Project Scope: **Full Year 2025**) |
| **Dataset ID (Socrata)** | `erm2-nwe9` |
| **Source Portal** | [NYC Open Data – 311 Service Requests (2020–Present)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9) |
| **Category & Attribution** | Social Services — 311 (City of New York), updated daily |
| **Full Portal Scale** | ~23.4M+ rows (2020–Present), 48 total portal columns (44 core + 4 computed regions) |
| **Project 2025 Snapshot** | **3,655,759 rows**, **44 raw columns**, **2.37 GB** raw CSV (`2,549,693,638` bytes) |
| **Processed Parquet Zone** | **252.63 MB** main cleaned Parquet (partitioned by `year`/`month`) + **17.42 MB** across **6 domain-specific Parquet datasets** |
| **Privacy** | Contains **no personally identifying information (PII)** |
| **Historical Archive (2010–2019)** | [311 Service Requests 2010–2019 (`76ig-c548`)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-2019/76ig-c548/about_data) |

### What Each Record Represents
Each row in the dataset corresponds to a single non-emergency citizen service request submitted to New York City 311 in 2025 (`created_date` from `2025-01-01T00:00:00` to `2025-12-31T23:59:59`). Every ticket captures:
- **Issue Classification:** Primary complaint type (`complaint_type`), secondary detail (`descriptor`), tertiary detail (`descriptor_2`), and status (`status`).
- **Agency Routing & Resolution:** Responsible municipal agency (`agency`, `agency_name`), open/close/update timestamps, and textual resolution outcome (`resolution_description`).
- **Geographic Context:** Borough, city, ZIP code, street address, community board, city council district, NYPD police precinct, BBL (Borough-Block-Lot tax parcel ID), and WGS84 coordinates (`latitude`, `longitude`).
- **Specialized Domain Attributes:** Taxi/TLC fields, bridge/highway identifiers, named park facilities, vehicle categories, DSNY garage facilities, and graffiti SLA due dates—preserved cleanly in dedicated domain Parquet datasets.

---

## 2. Important Data Quality Warning: `location` Column

> [!WARNING]
> **Mixed Data Types in `location` Column!**
> - In the **Socrata JSON API** (`/resource/erm2-nwe9.json`), `location` is returned as a **GeoJSON `Point` dictionary** (`{"type":"Point","coordinates":[-73.9834,40.7013]}`) when coordinates exist, and **`null` / omitted** when missing.
> - In **CSV exports** or **DataFrame inference** (`pandas` / `PyArrow` / `PySpark`), missing values mixed with JSON strings or dicts cause `ArrowTypeError`, `DtypeWarning`, or Spark schema merge crashes.
>
> **Mandatory Rules:**
> 1. When fetching via JSON API, always serialize `location` to `str` (`json.dumps(val, separators=(",", ":"))` or `""` if `None`).
> 2. When reading raw CSV in `PySpark` or `pandas`, read all raw columns explicitly as `StringType` / `dtype=str` (preserving leading zeros in `unique_key`, `incident_zip`, and `bbl`).
> 3. In the cleaned Parquet datasets, redundant `location` is replaced by validated `DOUBLE` columns `latitude` and `longitude`.

---

## 3. Complete Column Data Dictionary & 2025 Quality Profile (44 Raw Columns)

Missing percentages below are measured **after** normalizing hidden missing tokens (`""`, `"Unspecified"`, `"N/A"`, `"NA"`, `"0 Unspecified"` — case-insensitive) to `NULL` across all **3,655,759** rows of the 2025 dataset.

### A. Core Columns Kept in Main Cleaned Dataset (24 Columns + `year`, `month` Partitions)

| # | Column Name | Cleaned Type | Missing % (2025) | Description & Cleaning Notes |
| :-: | :--- | :--- | ---: | :--- |
| 1 | `unique_key` | `STRING` | 0.00% | Unique identifier assigned by NYC 311 to each service request (`3,655,759` distinct, `0` duplicates). |
| 2 | `created_date` | `TIMESTAMP` | 0.00% | Exact date and time the service request was opened (`0` invalid dates). Used to derive `year` and `month` partitions. |
| 3 | `closed_date` | `TIMESTAMP` | 1.51% | Date and time the request was closed. **`916` impossible records** (`closed_date < created_date`) were coerced to `NULL`. Open/in-progress tickets remain `NULL`. |
| 4 | `resolution_action_updated_date` | `TIMESTAMP` | 0.77% | Most recent timestamp when the responding agency updated the ticket's resolution status. |
| 5 | `agency` | `STRING` | 0.00% | Short acronym of the responding NYC agency (e.g., `NYPD` 47.0%, `HPD` 21.2%, `DSNY` 8.9%, `DOT` 5.8%, `DEP` 5.4%). |
| 6 | `agency_name` | `STRING` | 0.00% | Full official name of the responding municipal agency (e.g., *New York City Police Department*). |
| 7 | `complaint_type` | `STRING` | 0.00% (42 rows) | Primary issue category (e.g., `Illegal Parking`, `Noise - Residential`, `HEAT/HOT WATER`). 42 NULL rows retained. |
| 8 | `descriptor` | `STRING` | 2.31% | Secondary problem detail refining `complaint_type` (e.g., `Blocked Sidewalk`, `Loud Music/Party`, `Entire Building`). |
| 9 | `descriptor_2` | `STRING` | 61.91% | Additional tertiary issue detail populated for specific complaint workflows (e.g., `No Heat`, `Unsafe Driving`). |
| 10 | `location_type` | `STRING` | 11.75% | Physical setting of the incident (e.g., `Street/Sidewalk`, `Residential Building/House`, `Park/Playground`). |
| 11 | `incident_zip` | `STRING` | 0.82% | 5-digit NYC postal ZIP code of the incident. Kept as `STRING` to preserve formatting. |
| 12 | `incident_address` | `STRING` | 3.35% | Full street address where the incident was reported (blank for intersection/highway/park tickets). |
| 13 | `street_name` | `STRING` | 3.36% | Primary street name associated with the incident address. |
| 14 | `city` | `STRING` | 4.27% | Postal city/neighborhood name (e.g., `NEW YORK`, `BROOKLYN`, `MIDDLE VILLAGE`, `BRONX`). Differs from `borough` on 41.6% of rows (especially in Queens & Manhattan). |
| 15 | `status` | `STRING` | 0.00% (171 rows) | Current ticket lifecycle state (`Closed` 98.58%, `In Progress` 1.06%, `Open`, `Pending`, `Assigned`, `Started`). |
| 16 | `resolution_description` | `STRING` | 1.92% | Narrative text explaining the agency's inspection outcome or action taken. |
| 17 | `community_board` | `STRING` | 0.07% | NYC Community Board district (e.g., `06 BROOKLYN`, `12 MANHATTAN`). `"0 Unspecified"` normalized to `NULL`. |
| 18 | `council_district` | `INT` | 1.81% | NYC City Council legislative district number (1–51), cast from string to integer. |
| 19 | `police_precinct` | `INT` | 1.66% | NYPD precinct number extracted via regex `(\d+)` from strings like `"Precinct 78"` -> `78`. |
| 20 | `bbl` | `STRING` | 10.53% | 10-digit NYC Borough-Block-Lot tax parcel identifier. Kept as `STRING` to avoid float precision loss. |
| 21 | `borough` | `STRING` | 0.07% | NYC borough (`BROOKLYN`, `QUEENS`, `BRONX`, `MANHATTAN`, `STATEN ISLAND`). `"Unspecified"` (2,608 rows) normalized to `NULL`. |
| 22 | `open_data_channel_type` | `STRING` | 0.00% | Channel used to file the ticket (`ONLINE` 42.8%, `PHONE` 26.5%, `MOBILE` 23.4%, `UNKNOWN` 7.2%, `OTHER` 0.04%). |
| 23 | `latitude` | `DOUBLE` | 1.37% | WGS84 latitude validated within NYC bounds `[40.4, 41.0]` (`0` out-of-bounds records in 2025). |
| 24 | `longitude` | `DOUBLE` | 1.37% | WGS84 longitude validated within NYC bounds `[-74.3, -73.6]` (`0` out-of-bounds records in 2025). |
| *P1* | `year` | `INT` | 0.00% | *(Derived partition column)* Year extracted from `created_date` (`2025`). |
| *P2* | `month` | `INT` | 0.00% | *(Derived partition column)* Month extracted from `created_date` (`1`–`12`). |

### B. Sparse Domain Columns Separated into Dedicated Datasets (10 Columns — 0% Data Loss)

Before dropping these 95–99.9% null columns from the main table, every single column was preserved inside its matching domain Parquet dataset (see Section 4 below):

| # | Column Name | Missing % (2025) | Non-Null Rows | Preserved In Domain Dataset | Description |
| :-: | :--- | ---: | ---: | :--- | :--- |
| 25 | `taxi_company_borough` | 99.93% | 2,494 | `domains/taxi_complaints` | Borough where the reported taxi/for-hire company is registered (100% TLC). |
| 26 | `taxi_pick_up_location` | 99.03% | 35,470 | `domains/taxi_complaints` | Pickup address/zone (e.g., street address, JFK/LGA airport) of the taxi trip (100% TLC). |
| 27 | `vehicle_type` | 95.68% | 157,996 | `domains/vehicle_complaints` & `domains/taxi_complaints` | Category of vehicle reported (`Car`, `SUV`, `Van`, `Truck`, `Other`, etc.). |
| 28 | `bridge_highway_name` | 99.48% | 18,949 | `domains/bridge_highway_complaints` | Name of the NYC bridge, tunnel, parkway, or expressway (e.g., BQE, FDR Drive). |
| 29 | `bridge_highway_direction` | 99.72% | 10,069 | `domains/bridge_highway_complaints` | Direction of travel (e.g., Northbound, Eastbound, Manhattan-bound). |
| 30 | `bridge_highway_segment` | 99.48% | 18,899 | `domains/bridge_highway_complaints` | Specific milepost, exit, or road segment along the bridge or highway. |
| 31 | `road_ramp` | 99.76% | 8,780 | `domains/bridge_highway_complaints` | Indicates whether the incident occurred on the main roadway vs. an entrance/exit ramp. |
| 32 | `park_facility_name` | 99.54% | 16,878 | `domains/park_facility_complaints` | Named NYC park, playground, or school facility (after converting 3.64M `"Unspecified"` rows to `NULL`). |
| 33 | `facility_type` | 99.68% | 11,783 | `domains/dsny_derelict_vehicles` | Assigned municipal facility type — 100% `DSNY Garage` for DSNY Derelict Vehicles in 2025. |
| 34 | `due_date` | 99.55% | 16,614 | `domains/dsny_graffiti_sla` | Target SLA resolution deadline (`TIMESTAMP`) — 100% DSNY Graffiti tickets in 2025. |

### C. Redundant & Secondary Columns Dropped from Main Dataset (10 Columns)

| # | Column Name | Missing % (2025) | Reason Dropped |
| :-: | :--- | ---: | :--- |
| 35 | `park_borough` | 0.07% | **100.00% identical to `borough`** (`3,655,759 / 3,655,759` matching rows, `0` differences). |
| 36 | `location` | 1.37% | GeoJSON string duplicate of `latitude` and `longitude`. |
| 37 | `x_coordinate_state_plane` | 1.37% | NY State Plane X projection redundant with WGS84 `longitude`. |
| 38 | `y_coordinate_state_plane` | 1.37% | NY State Plane Y projection redundant with WGS84 `latitude`. |
| 39 | `landmark` | 38.52% | High-null secondary street/landmark label duplicating `street_name`. |
| 40 | `cross_street_1` | 28.04% | Secondary cross-street detail (often empty or duplicating `intersection_street_1`). |
| 41 | `cross_street_2` | 28.02% | Secondary cross-street detail. |
| 42 | `intersection_street_1` | 31.79% | Secondary intersection detail for intersection-addressed tickets. |
| 43 | `intersection_street_2` | 31.74% | Secondary intersection detail. |
| 44 | `address_type` | 0.39% | Low-variance geocoding metadata (`ADDRESS`, `INTERSECTION`, `BLOCKFACE`, `PLACENAME`). |

---

## 4. Processed Parquet Datasets (HDFS & Local Layout)

All processed datasets are stored in **Snappy-compressed Apache Parquet** under HDFS `/nyc311/processed/` (and mirrored locally in git-ignored `data/processed/`):

```text
/nyc311/
├── raw/
│   └── nyc311_2025.csv                          # 2.37 GB (3,655,759 rows, 44 cols, 19 blocks)
└── processed/
    ├── nyc311_2025_cleaned/                     # 252.63 MB (3,655,759 rows, 24 core cols)
    │   └── year=2025/month=1..12/*.parquet      # 12 monthly Hive partitions
    └── domains/                                 # 17.42 MB total (all 10 sparse cols preserved)
        ├── taxi_complaints/                     #   36,225 rows |  2.66 MB | +3 taxi/vehicle cols
        ├── bridge_highway_complaints/           #   18,970 rows |  0.82 MB | +4 bridge/highway cols
        ├── park_facility_complaints/            #   16,878 rows |  1.11 MB | +1 park facility col
        ├── vehicle_complaints/                  #  157,996 rows | 11.08 MB | +1 vehicle_type col
        ├── dsny_derelict_vehicles/              #   11,783 rows |  0.72 MB | +1 facility_type col
        └── dsny_graffiti_sla/                   #   16,614 rows |  1.03 MB | +1 due_date (TIMESTAMP)
```

### Analytical Use Cases per Domain Dataset
- **`taxi_complaints` (`36,225` rows):** Analyze TLC driver/vehicle complaints, lost & found property hotspots, airport vs. street pickups, and resolution times by taxi company borough.
- **`bridge_highway_complaints` (`18,970` rows):** Identify high-incident expressways, ramps, and bridges across DOT road repairs, NYPD traffic/encampment reports, and DHS outreach.
- **`park_facility_complaints` (`16,878` rows):** Pinpoint specific NYC parks and public facilities experiencing recurring noise (`NYPD`) or maintenance issues (`DPR`, `DOE`).
- **`vehicle_complaints` (`157,996` rows):** Compare abandoned vehicles, illegal parking, and vehicle noise across Cars, SUVs, Vans, and Trucks.
- **`dsny_derelict_vehicles` (`11,783` rows):** Track derelict vehicle towing workloads routed through `DSNY Garage` facilities.
- **`dsny_graffiti_sla` (`16,614` rows):** Measure actual graffiti removal SLA compliance by comparing `closed_date` against `due_date`.

---

## 5. How to Read the Processed Parquet Datasets

### In PySpark (from HDFS)
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("NYC311_Analytics").getOrCreate()

# Main cleaned dataset (automatically discovers year/month partitions)
df_main = spark.read.parquet("hdfs://localhost:9000/nyc311/processed/nyc311_2025_cleaned")

# Example: Specialized Taxi & For-Hire Vehicle complaints dataset
df_taxi = spark.read.parquet("hdfs://localhost:9000/nyc311/processed/domains/taxi_complaints")
```

### In Pandas / PyArrow
```python
import pandas as pd

df_taxi = pd.read_parquet("data/processed/domains/taxi_complaints/taxi_complaints.parquet")
df_jan  = pd.read_parquet("data/processed/nyc311_2025_cleaned/year=2025/month=1/")
```

---

## 6. How to Download & Reproduce Locally

1. **Fetch the 2025 Raw CSV** (3,655,759 rows, 2.37 GB):
   ```bat
   pip install -r requirements.txt
   python src\etl\fetch_nyc311_2025.py
   ```
   *(If your repo is inside OneDrive, stage the raw CSV outside OneDrive to avoid syncing 2.4 GB.)*
2. **Upload Raw CSV to HDFS:**
   ```powershell
   .\infra\hdfs\bootstrap_hdfs.ps1 -RawCsvPath "data\raw\nyc311_2025.csv"
   ```
3. **Run Task 2 Cleaning, Domain Separation & Parquet ETL (Python / PySpark):**
   - **HDFS mode (recommended):** `python src/etl/clean_and_split_nyc311.py --config config/spark_config.yaml --mode hdfs`
   - **Local mode:** `python src/etl/clean_and_split_nyc311.py --config config/spark_config.yaml --mode local`
4. **Never commit raw or processed data to Git:** `data/raw/*`, `data/processed/*`, `*.csv`, and `*.parquet` are excluded by `.gitignore`.
