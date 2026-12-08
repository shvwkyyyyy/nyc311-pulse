# NYC 311 Service Requests Dataset (2020 – Present)

## 1. Dataset Overview

| Property | Details |
| :--- | :--- |
| **Dataset Name** | 311 Service Requests from 2020 to Present |
| **Dataset ID (Socrata)** | `erm2-nwe9` |
| **Source Portal** | [NYC Open Data – 311 Service Requests (2020–Present)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9) |
| **Category** | Social Services |
| **Attribution** | 311 (City of New York) |
| **Update Frequency** | Daily |
| **Total Rows** | ~23,399,789 rows (as of December 2026, growing daily) |
| **Total Columns** | 48 columns (44 core service request fields + 4 computed region fields) |
| **Metadata Endpoint** | `https://data.cityofnewyork.us/api/views/erm2-nwe9.json` |
| **Historical Archive (2010–2019)** | [311 Service Requests from 2010 to 2019 (`76ig-c548`)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-2019/76ig-c548/about_data) |

### Description
NYC 311 responds to thousands of non-emergency inquiries, complaints, and service requests every day. This dataset captures all service requests from 2020 onward that can be routed to specific city agencies (e.g., NYPD, HPD, DOT, DSNY, DEP), including complaint type, descriptor, responding agency, timestamps, resolution status, and geographic coordinates. It contains **no personally identifying information (PII)**.

---

## 2. ⚠️ Important Data Quality Warning: `location` Column

> [!WARNING]
> **Mixed Data Types in `location` Column!**
> In this dataset, the `location` column does **not** have a consistent type across all rows:
> - In the **Socrata JSON API** (`/resource/erm2-nwe9.json`), `location` is returned as a **GeoJSON `Point` dictionary** (`{"type": "Point", "coordinates": [-73.9834, 40.7013]}`) when coordinates exist, and **`null` / omitted** when missing.
> - In **CSV exports** or **DataFrame inference** (`pandas` / `PyArrow` / `PySpark`), missing values (`NaN` / `float`) mixed with stringified coordinates or dictionaries cause type-inference crashes (`ArrowTypeError`, `DtypeWarning`, or Spark schema merge errors).
>
> **Mandatory Rule:**
> 1. When fetching via HTTP JSON API, **always convert `location` to `str` for every row** (e.g., `json.dumps(val)` if it is a `dict`, `""` if `None`, otherwise `str(val)`).
> 2. When reading CSV files in `pandas`, force `dtype={"location": str}` (or `dtype=str` on raw ingestion).
> 3. When reading in `PySpark`, define an explicit `StructType` schema with `StructField("location", StringType(), True)` rather than relying purely on `inferSchema=True`.

---

## 3. Schema & Columns (48 Columns)

| # | Column Name | API Field Name (`fieldName`) | Socrata Type |
| :-: | :--- | :--- | :--- |
| 1 | Unique Key | `unique_key` | `text` |
| 2 | Created Date | `created_date` | `calendar_date` |
| 3 | Closed Date | `closed_date` | `calendar_date` |
| 4 | Agency | `agency` | `text` |
| 5 | Agency Name | `agency_name` | `text` |
| 6 | Problem (formerly Complaint Type) | `complaint_type` | `text` |
| 7 | Problem Detail (formerly Descriptor) | `descriptor` | `text` |
| 8 | Additional Details | `descriptor_2` | `text` |
| 9 | Location Type | `location_type` | `text` |
| 10 | Incident Zip | `incident_zip` | `text` |
| 11 | Incident Address | `incident_address` | `text` |
| 12 | Street Name | `street_name` | `text` |
| 13 | Cross Street 1 | `cross_street_1` | `text` |
| 14 | Cross Street 2 | `cross_street_2` | `text` |
| 15 | Intersection Street 1 | `intersection_street_1` | `text` |
| 16 | Intersection Street 2 | `intersection_street_2` | `text` |
| 17 | Address Type | `address_type` | `text` |
| 18 | City | `city` | `text` |
| 19 | Landmark | `landmark` | `text` |
| 20 | Facility Type | `facility_type` | `text` |
| 21 | Status | `status` | `text` |
| 22 | Due Date | `due_date` | `calendar_date` |
| 23 | Resolution Description | `resolution_description` | `text` |
| 24 | Resolution Action Updated Date | `resolution_action_updated_date` | `calendar_date` |
| 25 | Community Board | `community_board` | `text` |
| 26 | Council District | `council_district` | `text` |
| 27 | Police Precinct | `police_precinct` | `text` |
| 28 | BBL | `bbl` | `text` |
| 29 | Borough | `borough` | `text` |
| 30 | X Coordinate (State Plane) | `x_coordinate_state_plane` | `number` |
| 31 | Y Coordinate (State Plane) | `y_coordinate_state_plane` | `number` |
| 32 | Open Data Channel Type | `open_data_channel_type` | `text` |
| 33 | Park Facility Name | `park_facility_name` | `text` |
| 34 | Park Borough | `park_borough` | `text` |
| 35 | Vehicle Type | `vehicle_type` | `text` |
| 36 | Taxi Company Borough | `taxi_company_borough` | `text` |
| 37 | Taxi Pick Up Location | `taxi_pick_up_location` | `text` |
| 38 | Bridge Highway Name | `bridge_highway_name` | `text` |
| 39 | Bridge Highway Direction | `bridge_highway_direction` | `text` |
| 40 | Road Ramp | `road_ramp` | `text` |
| 41 | Bridge Highway Segment | `bridge_highway_segment` | `text` |
| 42 | Latitude | `latitude` | `number` |
| 43 | Longitude | `longitude` | `number` |
| 44 | Location | `location` | `point` *(cast to `string`!)* |
| 45 | Community Districts | `:@computed_region_f5dn_yrer` | `number` |
| 46 | Borough Boundaries | `:@computed_region_yeji_bk3q` | `number` |
| 47 | Police Precincts | `:@computed_region_sbqj_enih` | `number` |
| 48 | City Council Districts | `:@computed_region_92fq_4b7q` | `number` |

---

## 4. How to Download the Data

Because this dataset has **23+ million rows** (several gigabytes in CSV), choose the download method based on your use case:
- **Full Dataset (Multi-GB):** Use **Method 1 (Manual / Direct Bulk CSV Download)**.
- **Filtered Subset / Automated Pipeline / Incremental Ingestion:** Use **Method 2 (Socrata Open Data API - SODA)**.

---

### Method 1: Manual / Direct Download (Recommended for Full Dataset)

#### Option A — Via NYC Open Data Website (Browser)
1. Open the dataset page: [NYC 311 Service Requests (2020–Present)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9).
2. Click **Export** (top-right).
3. Select **CSV** (or **CSV for Excel** if opening smaller filtered views in Excel).
4. Save the downloaded file into `data/raw/nyc311_2020_present.csv`.

#### Option B — Direct Bulk Download via Terminal (`curl` / PowerShell)
This downloads the entire dataset directly as a single CSV stream without pagination limits:

```powershell
# PowerShell / Windows
New-Item -ItemType Directory -Force -Path "data\raw" | Out-Null
curl.exe -L -o "data\raw\nyc311_2020_present.csv" "https://data.cityofnewyork.us/api/views/erm2-nwe9/rows.csv?accessType=DOWNLOAD"
```

---

### Method 2: Download via API (Socrata Open Data API / SODA)

- **JSON Endpoint:** `https://data.cityofnewyork.us/resource/erm2-nwe9.json`
- **CSV Endpoint:** `https://data.cityofnewyork.us/resource/erm2-nwe9.csv`
- **Pagination:** SODA returns up to `1,000` rows by default, and up to `50,000` rows per request using `$limit` and `$offset` (always include `$order=unique_key` for deterministic paging).
- **Rate Limits:** Public requests without an App Token are throttled. For large pulls, register a free NYC Open Data App Token and pass it in the `X-App-Token` header.

#### Python HTTP Request Script (JSON API with `location` Cast to `str`)

This script fetches data in pages, safely converts the `location` column (and any nested object) to `str` on every row so no mixed-type error occurs, and writes a clean CSV:

```python
import json
import os
import requests
import pandas as pd

API_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
OUTPUT_CSV = os.path.join("data", "raw", "nyc311_api.csv")
APP_TOKEN = os.getenv("NYC_OPEN_DATA_APP_TOKEN", "")  # Optional but recommended

LIMIT = 50000          # Max rows per SODA request
MAX_ROWS = 200000      # Set to None to fetch all matching rows
WHERE_CLAUSE = "created_date >= '2025-01-01T00:00:00'"  # Optional filter

os.makedirs(os.path.dirname(OUTPUT_CSV), exist_ok=True)

headers = {}
if APP_TOKEN:
    headers["X-App-Token"] = APP_TOKEN


def normalize_location(value) -> str:
    """Force location (GeoJSON dict, None, or scalar) to string to prevent mixed-type errors."""
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


offset = 0
total_written = 0
write_header = True

while True:
    batch_limit = LIMIT
    if MAX_ROWS is not None:
        remaining = MAX_ROWS - total_written
        if remaining <= 0:
            break
        batch_limit = min(LIMIT, remaining)

    params = {
        "$limit": batch_limit,
        "$offset": offset,
        "$order": "unique_key",
    }
    if WHERE_CLAUSE:
        params["$where"] = WHERE_CLAUSE

    resp = requests.get(API_URL, params=params, headers=headers, timeout=60)
    resp.raise_for_status()
    rows = resp.json()

    if not rows:
        break

    # Explicitly normalize `location` to string on every record
    for row in rows:
        row["location"] = normalize_location(row.get("location"))

    df = pd.DataFrame(rows)

    # Ensure `location` column stays string dtype in pandas
    if "location" in df.columns:
        df["location"] = df["location"].astype(str)

    df.to_csv(OUTPUT_CSV, mode="w" if write_header else "a", header=write_header, index=False)
    write_header = False

    fetched = len(rows)
    total_written += fetched
    offset += fetched
    print(f"Fetched {fetched} rows (total: {total_written})")

    if fetched < batch_limit:
        break

print(f"Done! Saved {total_written} rows to {OUTPUT_CSV}")
```

#### Reading the Downloaded CSV Safely in `pandas`
Always enforce `str` on `location` (and ZIP/BBL codes so leading zeros are preserved):

```python
import pandas as pd

df = pd.read_csv(
    "data/raw/nyc311_2020_present.csv",
    dtype={
        "unique_key": str,
        "incident_zip": str,
        "bbl": str,
        "location": str,
    },
    low_memory=False,
)
```

---

## 5. Big Data & HDFS Project Guidelines

1. **Do Not Commit Raw Data to Git:** Keep raw and processed data under `data/raw/` and `data/processed/`, and ensure `data/raw/*` and `data/processed/*` are ignored in `.gitignore`.
2. **Upload Raw Data to HDFS:**
   ```cmd
   start-dfs.cmd
   hdfs dfsadmin -safemode wait
   hdfs dfs -mkdir -p /nyc311/raw
   hdfs dfs -put data\raw\nyc311_2020_present.csv /nyc311/raw/
   ```
3. **Convert to Parquet in Spark ETL (`src/etl/`):**
   - Reading raw CSV directly for analytics is slow. Convert the raw CSV into **Parquet** partitioned by `year` and `month` (derived from `created_date`) and store in `/nyc311/processed/`.
   - Cast `location` explicitly as `StringType()` in your Spark schema, and use `latitude` / `longitude` (`DoubleType()`) for geospatial calculations.
4. **Disk Space Management:** Keep large raw CSV/Parquet files on drive `J:` (project drive) rather than `C:`, and monitor HDFS storage (`C:\hadoop\data\datanode`) with `hdfs dfsadmin -report`.
