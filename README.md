# NYC 311 Pulse

> **End-to-End Big Data Storage, Cleaning, Domain Separation, Analytics & Machine Learning on New York City's 311 Service Requests (2025)**

*Living Document — This README documents the complete NYC 311 Pulse workflow: dataset and problem definition, HDFS storage, data cleaning and domain-separated Parquet ETL, Hadoop MapReduce, PySpark MLlib classification and regression, Kafka + Spark Structured Streaming, verified results, and reproduction steps.*

---

## Table of Contents
1. [About the Dataset](#1-about-the-dataset)
2. [Problem Definition](#2-problem-definition)
3. [System Architecture & Tech Stack](#3-system-architecture--tech-stack)
4. [Repository Structure](#4-repository-structure)
5. [Task 1 — HDFS Raw Storage](#5-task-1--hdfs-raw-storage-completed)
6. [Task 2 — Data Cleaning, Domain Separation & Parquet ETL](#6-task-2--data-cleaning-domain-separation--parquet-etl-completed)
7. [Task 4 — Hadoop MapReduce](#7-task-4--hadoop-mapreduce-completed)
8. [Task 5 — Machine Learning: Predicting Resolution Speed](#8-task-5--machine-learning-predicting-resolution-speed-completed)
9. [Task 6 — Streaming: Kafka + Spark Structured Streaming](#9-task-6--streaming-kafka--spark-structured-streaming-completed)
10. [Quickstart Guide](#10-quickstart-guide-reproduce-on-your-machine)
11. [Project Roadmap](#11-project-roadmap)

---

## 1. About the Dataset

New York City's **311** is the city's central 24/7 non-emergency hotline and digital portal connecting over 8 million residents, businesses, and visitors with municipal agencies. Every day, thousands of citizens report everyday urban issues—from illegal parking, residential noise, and heat/hot water outages to street defects, water leaks, park maintenance, and taxi complaints.

The full [NYC 311 Service Requests (2020–Present)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9) portal dataset (`erm2-nwe9`) exceeds **23.4 million rows**. To enable full end-to-end distributed processing across all phases on local Hadoop/Spark setups, **NYC 311 Pulse** uses the complete **2025 calendar year snapshot**:

- **Volume:** **3,655,759** verified service requests (`2025-01-01` through `2025-12-31`), `0` duplicate keys.
- **Raw Schema:** **44 columns** (`2.37 GB` / `2,549,693,638` bytes uncompressed CSV).
- **Processed Schema:** **24 clean core columns** (partitioned by `year`/`month`, **252.63 MB** Snappy Parquet — **90.1% compression**) plus **6 dedicated domain-specific Parquet datasets** (**17.42 MB**) preserving all 10 sparse domain attributes with zero data loss.

*(For the complete 44-column data dictionary, missingness profile, and Parquet schemas, see [data/README.md](data/README.md). The data files are not included in this repository because of their size.)*

---

## 2. Problem Definition

### Real-World Problem & Significance
New York City's 311 system handles millions of non-emergency civic complaints every year across five boroughs and dozens of municipal agencies (including NYPD, HPD, DSNY, DOT, and DEP). In practice, city agencies and urban planners face a major operational challenge: **understanding where, when, and why service demand surges, how equitably and quickly agencies resolve requests across neighborhoods, and which recurring infrastructure or quality-of-life issues require proactive intervention rather than reactive ticketing.**

**Why This Problem Matters:**
- **Direct Impact on 8+ Million Residents:** Delays in resolving critical requests—such as `HEAT/HOT WATER` outages (315,948 requests in 2025), street/traffic hazards, or sanitation issues—directly affect public health, safety, and daily quality of life.
- **Resource Allocation & Agency Bottlenecks:** With NYPD alone absorbing 47.0% (1,717,594) and HPD 21.2% (774,590) of all 2025 requests, identifying complaint hotspots, peak hours, and SLA bottlenecks enables smarter staffing, dispatch prioritization, and budget allocation across boroughs.
- **Equity & Accountability:** Measuring resolution times and request volumes across boroughs (e.g., Brooklyn's 29.5% share vs. Staten Island's 3.7%) and ZIP codes helps uncover geographic disparities in municipal responsiveness.
- **Data-Driven Urban Governance:** Turning raw, messy civic logs into clean, structured, and domain-separated datasets lays the foundation for predictive surge forecasting, automated routing, and real-time operational monitoring.

### 2.1 The Core Challenges
1. **Large Scale:** Over 3.65 million annual rows (2.37 GB raw text) cannot be reliably explored or cleaned in spreadsheets or naive single-file workflows—requiring HDFS block storage and columnar Parquet layouts.
2. **Hidden & Structural Missingness:** Raw 311 records mix genuine nulls with placeholder text (`"Unspecified"`, `"N/A"`, `"0 Unspecified"`), contain impossible timestamps (`916` rows where `closed_date < created_date`), and include 10 highly sparse (>95% null) domain-specific columns (taxi pickups, highways, named parks, vehicles, DSNY garages, graffiti SLAs).
3. **Preserving Domain Value:** Blindly dropping sparse columns destroys rich specialized signals (e.g., TLC taxi pickup locations or DSNY graffiti SLA due dates). Separating related sparse attributes into dedicated domain datasets before pruning keeps the main table compact while preserving 100% of domain intelligence.

### 2.2 Key Questions We Aim to Answer
- **What are New Yorkers reporting most?** Which complaint types dominate citywide and within each borough?
- **Where are the hotspots?** Which boroughs, ZIP codes, precincts, and parks face the highest volume or longest delays?
- **How do requests shift over time?** What seasonal, monthly, weekly, and hourly demand patterns emerge?
- **How well do city agencies respond?** Which agencies handle the heaviest workloads, how fast are cases closed, and how well are SLAs met (e.g., DSNY graffiti `due_date`)?
- **What specialized trends appear in domain subsets?** How do taxi/for-hire complaints, highway incidents, and vehicle complaints behave compared to general residential tickets?
- **Can we predict slow cases early?** At the moment a complaint is filed, will it be resolved within 6 hours or take longer?

### 2.3 Relevance of the Five Vs of Big Data
The NYC 311 Service Requests dataset exhibits all **Five Vs of Big Data**, making distributed storage and processing (HDFS + Apache Spark) essential:

1. **Volume:** The full NYC 311 portal dataset (`erm2-nwe9`, 2020–Present) exceeds **23.4 million rows**. Even the single-year **2025 snapshot** contains **3,655,759 rows** across **44 columns** (**2.37 GB** uncompressed CSV, stored as 19 × 128 MB HDFS blocks), which exceeds comfortable single-machine spreadsheet/in-memory workflows and benefits from distributed Parquet storage (**252.63 MB** Snappy Parquet).
2. **Velocity:** NYC 311 operates **24/7** as a continuous civic stream, averaging **~10,000+ incoming requests per day** in 2025 across online portals (`42.8%`), phone (`26.5%`), and mobile (`23.4%`). Ingestion requires paginated API pulls (`fetch_nyc311_2025.py`) and motivates real-time stream processing (Task 6) to detect sudden complaint surges as they happen.
3. **Variety:** The dataset combines heterogeneous data types and domain contexts within a single 44-column schema: structured timestamps, geospatial coordinates (`latitude`/`longitude`, `bbl`, `council_district`, `police_precinct`), categorical agency/status fields, free-text descriptors, and **10 sparse domain-specific attributes** spanning taxis/TLC, bridges/highways, parks/playgrounds, vehicles, DSNY garages, and graffiti SLAs.
4. **Veracity:** Raw civic data is inherently noisy. Our audit uncovered **hidden missing values** disguised as `"Unspecified"`, `"N/A"`, `"NA"`, and `"0 Unspecified"`, **916 impossible timestamp records** (`closed_date < created_date`), inconsistent numeric/string types (e.g., `police_precinct` text, leading-zero identifiers like `incident_zip` and `bbl`), and >95% sparsity in specialized columns—requiring rigorous Spark validation before analysis.
5. **Value:** Once cleaned and partitioned into core and domain-specific Parquet tables with zero data loss, the dataset delivers high civic and analytical **value**: quantifying agency workloads, exposing neighborhood hotspots, tracking SLA compliance (e.g., DSNY graffiti `due_date`), and powering downstream MapReduce analytics, ML predictions, and streaming alerts.

---

## 3. System Architecture & Tech Stack

```text
[NYC Open Data API (erm2-nwe9 — Full Year 2025)]
                     │  src/etl/fetch_nyc311_2025.py
                     ▼
             [Local Raw Staging]   (data/raw/nyc311_2025.csv — 2.37 GB)
                     │  hdfs dfs -put  (infra/hdfs/bootstrap_hdfs.ps1)
                     ▼
              [HDFS Raw Zone]      (/nyc311/raw/nyc311_2025.csv — 19 × 128 MB blocks, HEALTHY)
                     │
                     ├──► [Task 2: Apache Spark Cleaning & Domain Split ETL]
                     │         (src/etl/clean_and_split_nyc311.py | config/spark_config.yaml)
                     │         ├──► [HDFS Main Parquet]    /nyc311/processed/nyc311_2025_cleaned/
                     │         │                           (year=2025/month=1..12 | 252.63 MB)
                     │         └──► [HDFS Domain Parquets] /nyc311/processed/domains/
                     │                                     ├── taxi_complaints/           (36,225 rows)
                     │                                     ├── bridge_highway_complaints/ (18,970 rows)
                     │                                     ├── park_facility_complaints/  (16,878 rows)
                     │                                     ├── vehicle_complaints/       (157,996 rows)
                     │                                     ├── dsny_derelict_vehicles/    (11,783 rows)
                     │                                     └── dsny_graffiti_sla/         (16,614 rows)
                     │
                     ├──► [Task 3: Exploratory Data Analysis & Visualizations]  (notebooks/)
                     ├──► [Task 4: Hadoop MapReduce Batch Jobs]                 (src/mapreduce/)
                     ├──► [Task 5: Spark MLlib Classification & Regression]     (notebooks/Machin Learning/)
                     └──► [Task 6: Kafka + Spark Structured Streaming (12h)]    (src/streaming/)
                               ├──► [HDFS Streaming Cleaned] /nyc311/streaming/raw_cleaned/
                               ├──► [HDFS Aggregations]      /nyc311/streaming/aggregations/
                               └──► [HDFS Checkpoint]        /nyc311/streaming/checkpoints/nyc311_consumer/
```

| Layer | Technology / Location | Purpose |
| :--- | :--- | :--- |
| **Data Ingestion** | NYC Open Data SODA API ([src/etl/fetch_nyc311_2025.py](src/etl/fetch_nyc311_2025.py)) | Daily paginated pull of 2025 requests with safe `location` string normalization |
| **Distributed Storage** | Apache Hadoop HDFS 3.3.6 ([infra/hdfs/](infra/hdfs/), [docs/hdfs_storage.md](docs/hdfs_storage.md)) | Block-distributed storage for raw CSV (`/nyc311/raw/`), Snappy Parquet (`/nyc311/processed/`), and streaming outputs/checkpoints (`/nyc311/streaming/`) |
| **Cleaning & Parquet ETL** | Apache Spark ([src/etl/clean_and_split_nyc311.py](src/etl/clean_and_split_nyc311.py)) | Hidden-missing normalization, domain separation, type enforcement, coordinate & date validation |
| **Batch Processing** | Hadoop Streaming + PySpark ([src/mapreduce/](src/mapreduce/), [src/spark/](src/spark/)) | Distributed complaint counts & cross-engine performance benchmarks |
| **Machine Learning** | PySpark MLlib ([notebooks/Machin Learning/](notebooks/Machin%20Learning/)) | Fast vs. slow resolution classification & resolution-time regression |
| **Real-Time Streaming** | Apache Kafka 3.9.2 + Spark Structured Streaming ([src/streaming/](src/streaming/), [infra/streaming/](infra/streaming/)) | Live API & Parquet replay producers, 12-hour fault-tolerant consumer with HDFS checkpointing & live cleaning/aggregations |
| **Configuration** | YAML ([config/spark_config.yaml](config/spark_config.yaml)) | Centralized Spark memory, driver host, Parquet compression, HDFS URIs, cleaning bounds, and Kafka streaming settings |
| **Notebooks & Docs** | Jupyter ([notebooks/](notebooks/)), Markdown ([docs/](docs/), [logs/](logs/)) | Reproducible walkthroughs, audit logs, and technical reports |

---

## 4. Repository Structure

```text
nyc311-pulse/
├── config/
│   └── spark_config.yaml                        # Spark, HDFS, Parquet, and cleaning parameters
├── data/
│   ├── README.md                                # Full 44-column dictionary, domain schemas & read guides
│   ├── raw/                                     # (Git-ignored) Local raw CSV staging
│   └── processed/                               # (Git-ignored) Local Snappy Parquet mirror
├── docs/
│   ├── hdfs_storage.md                          # Task 1 HDFS architecture, fsck & setup guide
│   ├── hdfs_screenshots.pdf                     # Task 1 NameNode UI & terminal verification
│   ├── data_cleaning_and_domains.md             # Task 2 cleaning audit, domain split & Parquet report
│   ├── mapreduce_report_section.md              # Task 4 Hadoop MapReduce report
│   └── phase3_pyspark_and_performance.md        # Task 4 PySpark & cross-engine benchmark report
├── infra/
│   ├── hdfs/
│   │   └── bootstrap_hdfs.ps1                   # PowerShell helper to create & populate HDFS folders
│   └── streaming/
│       └── schedule_consumer_12h.ps1            # Windows Task Scheduler helper (12-hour Spark consumer)
├── logs/
│   ├── hdfs_fsck.txt                            # Task 1 HDFS fsck verification log
│   └── cleaning_pipeline_report.txt             # Task 2 cleaning audit & summary statistics log
├── notebooks/
│   └── 02_data_cleaning_and_parquet_etl.ipynb   # Interactive Task 2 PySpark cleaning & Parquet notebook
├── src/
│   ├── etl/
│   │   ├── fetch_nyc311_2025.py                 # NYC Open Data 2025 API downloader
│   │   └── clean_and_split_nyc311.py            # Production PySpark cleaning, domain split & Parquet ETL
│   ├── mapreduce/                               # Task 4 Hadoop MapReduce jobs
│   │   ├── mapper.py
│   │   ├── reducer.py                           # Also used as the combiner
│   │   ├── parquet_to_csv.py
│   │   └── results/                             # Results and execution logs
│   ├── spark/                                   # Task 4 PySpark analytics & benchmark suite
│   │   ├── complaint_count_spark.py             # PySpark DataFrame, Spark SQL & RDD analytics
│   │   ├── benchmark_phase3.py                  # Multi-scale benchmark & correctness verifier
│   │   ├── plot_phase3_comparison.py            # Task 4 performance & scalability chart generator
│   │   └── results/                             # TSV outputs, summaries & benchmark CSV/JSON
│   └── streaming/
│       ├── kafka_server.properties              # Kafka broker configuration (localhost:9092)
│       ├── live_producer.py                     # Live NYC Open Data API -> Kafka producer (keyset + SQLite dedup)
│       ├── producer.py                          # Cleaned Parquet replay -> Kafka producer (resumable checkpoint)
│       ├── spark_consumer.py                    # 12-hour Spark Structured Streaming consumer + checkpoint -> HDFS Parquet
│       └── STREAMING.md                         # Task 6 Kafka + Spark Streaming setup & runbook
├── reports/
│   └── phase3_performance_comparison.png        # Task 4 engine & scalability comparison chart
├── .gitignore                                   # Excludes raw/processed CSV & Parquet files
├── requirements.txt                             # Python & PySpark dependencies
└── README.md                                    # Project overview, results & roadmap
```

---

## 5. Task 1 — HDFS Raw Storage (Completed)

- **Dataset:** NYC 311 Service Requests, Year 2025 (`3,655,759` rows, `44` columns, `2.37 GB` CSV)
- **HDFS Path:** `/nyc311/raw/nyc311_2025.csv` (`19` blocks × 128 MB, replication `1`, `HEALTHY`, `0` missing/corrupt blocks)
- **Spark URI:** `hdfs://localhost:9000/nyc311/raw/nyc311_2025.csv`
- **NameNode Web UI:** `http://localhost:9870`
- **Full Documentation:** [docs/hdfs_storage.md](docs/hdfs_storage.md) & [docs/hdfs_screenshots.pdf](docs/hdfs_screenshots.pdf)

---

## 6. Task 2 — Data Cleaning, Domain Separation & Parquet ETL (Completed)

Full technical report: [docs/data_cleaning_and_domains.md](docs/data_cleaning_and_domains.md) | Execution log: [logs/cleaning_pipeline_report.txt](logs/cleaning_pipeline_report.txt)

### Key Cleaning Actions
1. **Hidden Missing Normalization:** Trimmed all strings and converted `""`, `"Unspecified"`, `"N/A"`, `"NA"`, and `"0 Unspecified"` (case-insensitive) to true `NULL`.
2. **Domain Separation Before Column Pruning:** Extracted **6 clean domain-specific Parquet datasets** capturing all 10 high-null (>95% missing) specialized columns before dropping them from the main table.
3. **Schema & Validity Enforcement:**
   - Parsed `created_date`, `closed_date`, `resolution_action_updated_date`, and `due_date` into `TIMESTAMP`.
   - Fixed **`916` impossible date records** (`closed_date < created_date` -> `closed_date = NULL`).
   - Validated `latitude` ∈ `[40.4, 41.0]` and `longitude` ∈ `[-74.3, -73.6]` as `DOUBLE`.
   - Cast `council_district` to `INT` and extracted numeric `police_precinct` via regex `(\d+)` to `INT`.
   - Kept `unique_key`, `incident_zip`, and `bbl` as `STRING` to preserve leading zeros.
   - Verified `borough == park_borough` on **100% of rows** (`3,655,759 / 3,655,759`) and removed redundant/secondary columns.
   - Retained legitimate nulls in `status`, `complaint_type`, location, and descriptive columns (**0 rows deleted**).
4. **Columnar Parquet Storage:** Exported Snappy-compressed Parquet to HDFS `/nyc311/processed/`, shrinking the main dataset from **2,549.7 MB CSV -> 252.63 MB Parquet (90.1% reduction)**.

### Verified Processed Datasets in HDFS (`/nyc311/processed/`)

| HDFS Path | Rows | Columns | Size | Purpose |
| :--- | ---: | ---: | ---: | :--- |
| `/nyc311/processed/nyc311_2025_cleaned/` | **3,655,759** | 24 + `year`/`month` | 252.63 MB | Main citywide cleaned dataset (12 monthly partitions) |
| `/nyc311/processed/domains/vehicle_complaints/` | **157,996** | 27 | 11.08 MB | Preserves `vehicle_type` (NYPD abandoned/parking/noise vehicles) |
| `/nyc311/processed/domains/taxi_complaints/` | **36,225** | 29 | 2.66 MB | Preserves `taxi_company_borough`, `taxi_pick_up_location`, `vehicle_type` (100% TLC) |
| `/nyc311/processed/domains/bridge_highway_complaints/` | **18,970** | 30 | 0.82 MB | Preserves `bridge_highway_name`, `direction`, `segment`, `road_ramp` |
| `/nyc311/processed/domains/park_facility_complaints/` | **16,878** | 27 | 1.11 MB | Preserves named `park_facility_name` (parks, playgrounds, schools) |
| `/nyc311/processed/domains/dsny_graffiti_sla/` | **16,614** | 27 | 1.03 MB | Preserves `due_date` (`TIMESTAMP`) for DSNY graffiti SLA analysis |
| `/nyc311/processed/domains/dsny_derelict_vehicles/` | **11,783** | 27 | 0.72 MB | Preserves `facility_type` (`DSNY Garage` derelict vehicle tickets) |

All `unique_key` values in the domain datasets exist in the main dataset, so they are subsets rather than new data.

### 2025 Dataset Highlights (From Cleaned Parquet)
- **Top Boroughs:** Brooklyn (`1,078,420` — 29.5%), Queens (`878,290` — 24.0%), Bronx (`836,872` — 22.9%), Manhattan (`725,221` — 19.8%), Staten Island (`134,348` — 3.7%).
- **Top Agencies:** NYPD (`1,717,594` — 47.0%), HPD (`774,590` — 21.2%), DSNY (`326,780` — 8.9%), DOT (`212,103` — 5.8%), DEP (`197,805` — 5.4%).
- **Top Complaint Types:** Illegal Parking (`577,257`), Noise - Residential (`463,349`), HEAT/HOT WATER (`315,948`), Noise - Street/Sidewalk (`173,049`), Blocked Driveway (`172,723`).
- **Resolution & Channels:** `98.58%` of 2025 requests are `Closed`; `42.8%` were submitted `ONLINE`, `26.5%` by `PHONE`, and `23.4%` via `MOBILE`.

---

## 7. Task 4 — Distributed Processing & Performance Comparison: Hadoop MapReduce & PySpark (Completed)

**Task:** count 311 service requests per `complaint_type` over all of 2025 (3,655,759 records). The exact same task is implemented with **Hadoop Streaming + Python** (reading from and writing to HDFS) and **PySpark** (DataFrame API, Spark SQL, and RDD API), and benchmarked against **Pandas** across multiple input sizes.

### 7.1 Hadoop MapReduce

#### What was done

- **Input:** the cleaned Parquet data from Task 2 was exported to CSV (7 columns, no header) with `src/mapreduce/parquet_to_csv.py`, because Hadoop Streaming reads text. The 12 monthly files (~302 MB) are stored in HDFS at `/nyc311/clean_csv/`.
- **Mapper** (`src/mapreduce/mapper.py`): emits `complaint_type<TAB>1` per record; rows with an empty complaint type are skipped (42 of 3,655,759).
- **Reducer** (`src/mapreduce/reducer.py`): sums the counts per complaint type. The same script is used as the **combiner**.
- **Execution:** Hadoop 3.2.4, Hadoop Streaming jar, input and output on HDFS under `/nyc311/output/`. Jobs ran in Hadoop **local mode** (YARN was not configured), so HDFS storage is real but tasks ran on a single machine.

#### Results

- 197 distinct complaint types; the counts sum to 3,655,717 records.
- Top types: Illegal Parking (577,257), Noise - Residential (463,349), HEAT/HOT WATER (315,948), Noise - Street/Sidewalk (173,049), Blocked Driveway (172,723).
- Output with and without the combiner is identical.

| Metric (12 months) | Without combiner | With combiner |
|---|---|---|
| Reduce input records | 3,655,717 | 2,063 |
| Shuffled bytes | 76,747,439 | 49,113 |
| Execution time | 21.6 s | 22.7 s |

| Months | Records | Time (with combiner) |
|---|---|---|
| 1 | 336,697 | 4 s |
| 3 | 973,803 | 8 s |
| 6 | 1,858,748 | 13 s |
| 12 | 3,655,759 | 22.7 s |

The combiner cut shuffled data by about 99.9% but did not reduce runtime, since local mode has no network transfer to save. Time grows roughly linearly with input size.

### 7.2 PySpark & Cross-Engine Performance Comparison

Full technical report: [docs/phase3_pyspark_and_performance.md](docs/phase3_pyspark_and_performance.md)

![Engine and Scalability Performance Comparison](reports/phase3_performance_comparison.png)

#### What Was Done
- **PySpark Distributed Implementations (`src/spark/complaint_count_spark.py`):**
  - Implemented the exact same `complaint_type` count task using **PySpark DataFrame API**, **Spark SQL**, and **PySpark RDD API** (`map` + `reduceByKey`).
  - Added distributed DataFrame & Spark SQL aggregations computing borough-level resolution times (`avg` and `median` hours) and top 10 agency closure rates (`src/spark/results/borough_summary.csv`, `top_agencies_summary.csv`).
- **Cross-Engine Benchmark & Correctness (`src/spark/benchmark_phase3.py`):**
  - Verified **100% exact key-for-key correctness** across **Pandas**, **Hadoop MapReduce**, **PySpark RDD**, **PySpark DataFrame**, and **Spark SQL** (`197` distinct complaint types, `3,655,717` counted records).
  - Benchmarked all engines on **equivalent 7-column CSVs** and **columnar Snappy Parquet** across **1, 3, 6, and 12 months** (`336,697` to `3,655,759` rows) without sampling.

#### Full-Year 2025 Performance Summary (3,655,759 Rows)

| Engine | Input Format | Median Time (s) | Speedup vs MapReduce |
| :--- | :--- | ---: | ---: |
| **Spark SQL** | Parquet | **0.449** | **50.6×** |
| **PySpark DataFrame** | Parquet | **0.482** | **47.1×** |
| **Pandas** | Parquet | **0.500** | **45.4×** |
| **Pandas** | CSV | **1.345** | **16.9×** |
| **Spark SQL** | CSV | **1.663** | **13.7×** |
| **PySpark DataFrame** | CSV | **1.831** | **12.4×** |
| **Hadoop MapReduce** | CSV | **22.700** | 1.0× (baseline) |
| **PySpark RDD** | CSV | **23.423** | 0.97× |
| **PySpark RDD** | Parquet | **24.448** | 0.93× |

- **Key Takeaways:** DataFrame/Spark SQL execute in the JVM via Catalyst/Tungsten (~50× faster than PySpark RDD on Parquet, which pays Python-JVM serialization overhead). Columnar Parquet provides ~2.7×–3.8× speedup over CSV. While Pandas leads on 1-month data (`0.051s`), Spark SQL (`0.449s`) and PySpark DataFrame (`0.482s`) stay nearly flat and surpass Pandas at 3.66M rows.

#### Run PySpark & Benchmarks
```powershell
python src\spark\complaint_count_spark.py --mode local
python src\spark\benchmark_phase3.py
python src\spark\plot_phase3_comparison.py
```

---

## 8. Task 5 — Machine Learning: Predicting Resolution Speed (Completed)

### 8.1 Problem Definition

NYC 311 receives millions of non-emergency complaints. Some are resolved within hours, while others take days or weeks. Predicting which complaints are likely to take longer can help agencies prioritise follow-up, allocate resources and set more realistic expectations.

**Classification task**
- **Input:** information available when a complaint is submitted, such as agency, complaint type, descriptor, location type, borough, community board, submission channel, coordinates and time-related features.
- **Output:** `0` = fast (6 hours or less), `1` = slow (more than 6 hours).

A second task uses regression to estimate the complaint's actual resolution time.

### 8.2 Dataset Used for Machine Learning

- **Dataset:** NYC 311 Service Requests, 2025 (cleaned dataset prepared by the team).
- **Original source:** [NYC Open Data – 311 Service Requests from 2010 to Present](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9).
- **Size:** 3,655,759 records and 24 columns in the cleaned main dataset, stored as Parquet and partitioned by year/month.
- **Additional files:** six topic-specific subsets (vehicle, taxi, bridge/highway, parks, graffiti and derelict vehicles). Their `unique_key` values are already present in the main dataset, so they are subsets rather than additional records. The ML workflow uses the main dataset.

The data files are not included in this repository because of their size.

### 8.3 Machine Learning Workflow

```text
Cleaned NYC 311 Parquet data
        |
        v
Calculate resolution time
        |
        v
Remove records without a closing date
        |
        v
Time-based train/test split (months 1–10 / months 11–12)
        |
        v
Create fast/slow target using a 6-hour threshold
        |
        v
Feature engineering and preprocessing
        |
        v
Classification:
Logistic Regression | Random Forest | GBT
        |
        v
Compare classification results
        |
        v
Regression:
Linear Regression vs. constant-median baseline
        |
        v
Insights, recommendations and limitations
```

### 8.4 Target Definition and Data Split

The resolution time is calculated as:

```text
resolution_hours = (closed_date - created_date) / 3600
```

Records without `closed_date` cannot be assigned a resolution-time target, so 55,148 records (about 1.5%) were removed. This leaves **3,600,611 labelled records**.

### Time-based split

The data is split before selecting the classification threshold, to avoid using information from the test period to define the target:

| Set | Months | Rows | Fast (0) | Slow (1) | Slow share |
|---|---:|---:|---:|---:|---:|
| Train | January–October | 2,972,124 | 1,481,430 | 1,490,694 | 50.2% |
| Test | November–December | 628,487 | 285,422 | 343,065 | 54.6% |

### Selecting the threshold

The threshold was selected using the training set only:

| Candidate threshold | Slow complaints in training set |
|---:|---:|
| 2 hours | 63.9% |
| 4 hours | 54.5% |
| **6 hours** | **50.2%** |
| 12 hours | 44.2% |
| 24 hours | 36.9% |
| 48 hours | 29.1% |

The project uses **6 hours** because it produces nearly balanced classes and has a clear practical interpretation. The majority-class baseline accuracy on the test set is approximately **54.6%**.

### 8.5 Feature Engineering and Preprocessing

The aim of preprocessing is to convert the original columns into a numeric `features` vector that Spark MLlib models can use.

### Time features

The following features are created from `created_date`:

- `created_hour`: hour of the day (0–23).
- `created_dayofweek`: day of the week (1 = Sunday, 7 = Saturday).
- `is_weekend`: 1 for Saturday or Sunday, otherwise 0.

### Missing values and categorical reduction

- Missing categorical values are replaced with `"Unknown"`.
- Missing latitude and longitude values are imputed using the median learned from the training set.
- For `complaint_type`, `descriptor` and `location_type`, only the 30 most frequent training-set categories are retained. Other categories are grouped as `"Other"`.
- The top-30 categories cover 80.9% of training rows for `complaint_type`, 61.3% for `descriptor` and 87.2% for `location_type`.
- `incident_zip` is excluded because community board and coordinate features already provide location information.

### Final feature set

- **Categorical features (7):** `agency`, `complaint_type`, `descriptor`, `borough`, `open_data_channel_type`, `location_type`, `community_board`.
- **Numeric features (5):** `latitude`, `longitude`, `created_hour`, `created_dayofweek`, `is_weekend`.

### Spark ML preprocessing pipeline

The pipeline contains:

1. `StringIndexer` – converts categorical values into numeric indices.
2. `OneHotEncoder` – converts category indices into binary feature vectors.
3. `Imputer` – fills missing latitude and longitude values using training-set medians.
4. `VectorAssembler` – combines all processed columns into one `features` vector.

The preprocessing pipeline and category lists are fitted on the training set only, then applied to both datasets. `handleInvalid="keep"` allows the pipeline to handle categories that appear only in the test set.

The final feature vector has **207 dimensions**. The prepared datasets contain 2,972,124 training rows and 628,487 test rows.

### Leakage prevention

The following columns are excluded because they are only known after a complaint is resolved: `closed_date`, `status`, `resolution_description`, `resolution_action_updated_date` and `resolution_hours`. The `month` column is also excluded because the train and test periods contain different months. The threshold, category lists, indexers and imputation values are learned from the training data only.

### 8.6 Classification Models and Results

Three classifiers are trained using the same training/test split and preprocessed features:

- **Logistic Regression:** a fast linear baseline classifier.
- **Random Forest:** combines multiple decision trees trained on sampled data.
- **Gradient-Boosted Trees (GBT):** builds trees sequentially, with each tree attempting to correct errors made by the current ensemble.

The positive class is **slow (1)**. All test metrics below are calculated on November–December 2025.

### Model settings

| Model | Main settings |
|---|---|
| Logistic Regression | `maxIter=20` |
| Random Forest | `numTrees=30`, `maxDepth=10`, `seed=42` |
| GBT | `maxIter=20`, `maxDepth=5`, `stepSize=0.1`, `seed=42` |

### Test-set comparison

| Model | Accuracy | Precision | Recall | F1-score | AUC | Training time |
|---|---:|---:|---:|---:|---:|---:|
| Logistic Regression | 0.9068 | **0.9340** | 0.8923 | 0.9127 | 0.9489 | **29.7 s** |
| Random Forest | 0.9064 | 0.9199 | **0.9076** | 0.9137 | 0.9370 | 332.2 s |
| GBT | **0.9084** | 0.9323 | 0.8973 | **0.9145** | **0.9491** | 442.8 s |

### Train-set metrics

These results help check whether the models behave very differently on the training and test data.

| Model | Accuracy | Precision | Recall | F1-score | AUC |
|---|---:|---:|---:|---:|---:|
| Logistic Regression | 0.8899 | 0.9187 | 0.8562 | 0.8864 | 0.9508 |
| Random Forest | 0.8840 | 0.8881 | 0.8796 | 0.8838 | 0.9343 |
| GBT | 0.8932 | 0.9203 | 0.8617 | 0.8901 | 0.9514 |

### Main observations

- All three classifiers achieve test accuracy above 90%, substantially higher than the 54.6% majority-class baseline.
- GBT has the highest Accuracy (0.9084), F1-score (0.9145) and AUC (0.9491), but its advantage over Logistic Regression is very small.
- Random Forest has the highest Recall (0.9076), meaning it identifies the largest share of actual slow complaints.
- Logistic Regression gives very similar predictive performance while training much faster: about 29.7 seconds, compared with 332.2 seconds for Random Forest and 442.8 seconds for GBT.
- Therefore, GBT is marginally strongest on the overall test metrics, while Logistic Regression is the more computationally efficient choice. The best choice depends on whether a small metric improvement or lower training cost is more important.

### Confusion matrices

Rows represent actual classes and columns represent predicted classes.

**Logistic Regression**

| | Predicted fast | Predicted slow |
|---|---:|---:|
| Actual fast | 263,800 | 21,622 |
| Actual slow | 36,940 | 306,125 |

**Random Forest**

| | Predicted fast | Predicted slow |
|---|---:|---:|
| Actual fast | 258,302 | 27,120 |
| Actual slow | 31,714 | 311,351 |

**GBT**

| | Predicted fast | Predicted slow |
|---|---:|---:|
| Actual fast | 263,075 | 22,347 |
| Actual slow | 35,244 | 307,821 |

### 8.7 Random Forest Feature Importance

Random Forest feature importance shows how much each feature contributes to reducing impurity across the model's trees. The one-hot encoded features are grouped back into their original columns.

| Original column | Importance |
|---|---:|
| `agency` | 0.3867 |
| `location_type` | 0.2828 |
| `complaint_type` | 0.1659 |
| `descriptor` | 0.1235 |
| `open_data_channel_type` | 0.0250 |
| `community_board` | 0.0076 |
| `borough` | 0.0023 |
| `latitude` | 0.0020 |
| `is_weekend` | 0.0016 |
| `longitude` | 0.0012 |
| `created_hour` | 0.0012 |
| `created_dayofweek` | 0.0000 |

The four leading columns (`agency`, `location_type`, `complaint_type` and `descriptor`) account for about **96%** of the total importance.

The most important individual features are:

- `agency = NYPD`: approximately 26.1%.
- `location_type = Street/Sidewalk`: approximately 14.3%.
- `agency = HPD`: approximately 9.8%.

Time-related and geographic features contribute relatively little in this model. Feature importance describes the model's learned associations; it does not show that a feature causes a complaint to be resolved faster or slower.

### 8.8 Regression: Predicting Resolution Time

In addition to classifying complaints as fast or slow, the notebook tests whether the actual resolution time can be predicted.

### Target and preparation

The regression target is `resolution_hours`, transformed using:

```python
log1p(resolution_hours)
```

The transformation is used because resolution time is highly right-skewed. The 99th percentile in the training data is approximately **5,394.28 hours**. Training target values are capped at this training-set percentile, while test resolution times are not clipped.

The same feature set, training period and test period used in classification are reused for regression.

### Model and baseline

- **Linear Regression:** predicts the log-transformed resolution time.
- **Baseline:** predicts the same constant value (the training-set median log resolution time) for every test complaint.

### Regression results

| Model | RMSE (log) | MAE (log) | R² | MAE (hours) | Median error (hours) |
|---|---:|---:|---:|---:|---:|
| Baseline (constant median) | 2.3341 | 1.8582 | -0.1446 | 214.28 | 6.04 |
| Linear Regression | **1.1169** | **0.8050** | **0.7379** | **175.74** | 6.21 |

Linear Regression training time: **9.3 seconds**.

### Interpretation

- On the log scale, Linear Regression performs much better than the baseline: RMSE decreases from 2.3341 to 1.1169, and MAE decreases from 1.8582 to 0.8050.
- A log-scale MAE of 0.805 corresponds to a typical multiplicative difference of roughly 2.2 between the predicted and actual time, compared with roughly 6.4 for the baseline.
- R² = 0.7379 indicates that the model explains about 74% of the variation in log resolution time.
- In hours, the mean absolute error improves from 214.28 to 175.74 hours. However, the median error is 6.21 hours for Linear Regression, slightly worse than the baseline's 6.04 hours.
- The regression model captures the broad scale of resolution time better than the baseline, but it does not reliably estimate the exact number of hours. The fast/slow classification is therefore the more dependable formulation for this project.

### 8.9 Insights and Recommendations

### Key insights

1. **Agency is the strongest predictor.** It contributes about 38.7% of Random Forest feature importance. In the training data, approximately 11.9% of NYPD complaints are slow, compared with 97.9% of HPD complaints.
2. **Four columns contain most of the predictive signal.** Agency, location type, complaint type and descriptor account for about 96% of Random Forest importance.
3. **A simpler classifier is competitive.** Logistic Regression achieves an F1-score of 0.9127, close to Random Forest (0.9137) and GBT (0.9145), while requiring much less training time.
4. **The slow-complaint rate changes during the year.** It is about 61.1% in January, falls to around 44.8%–47.5% during June–September, and rises to 56.8% in December. The test period has a higher slow-complaint share (54.6%) than the training period (50.2%).
5. **Exact resolution time is harder to predict than the fast/slow category.** Regression improves the mean error, but its median error in hours is not better than the constant-median baseline.

### Recommendations

1. Use the classification model when a complaint is submitted to flag cases that may take more than six hours.
2. Review agencies and complaint types with high slow-resolution rates. For example, the training-set slow rates include HPD (97.9%), DSNY (85.6%) and DOB (85.0%). These rates should be interpreted in the context of the types of complaints handled by each agency.
3. Retrain and monitor the model periodically, preferably using multiple years of data, to account for seasonal patterns and changes in agency operations.

These findings are associations in the dataset, not proof of cause and effect.

### 8.10 Limitations

- Complaints without a `closed_date` (about 1.5%) were removed because their resolution time is unknown. These cases may be slower than average, which can bias the labelled dataset toward faster resolutions.
- The dataset covers one year only. The model is trained on January–October and tested on November–December, so it cannot learn the full seasonal pattern of the test months from earlier years.
- The share of slow complaints differs between training (50.2%) and testing (54.6%), indicating some change in the target distribution over time.
- The top-30 reduction groups less frequent categories into `"Other"`, which removes detail from the original category values.
- The six-hour threshold is a modelling choice. Different thresholds would produce different class balances and potentially different model performance.
- No hyperparameter tuning was performed; the focus was on building a scalable end-to-end MLlib workflow.
- The ML phase ran in Google Colab on a local copy of data exported from HDFS. The scalability test used a single machine.
- Regression estimates the general scale of resolution time but is not sufficiently accurate for precise hour-level predictions.

---

## 9. Task 6 — Streaming: Kafka + Spark Structured Streaming (Completed)

**Task:** Simulate and ingest incoming NYC 311 service requests as a fault-tolerant real-time/near-real-time stream using **Apache Kafka** as the message broker and **PySpark Structured Streaming** as the consumer, running on a **12-hour schedule with HDFS checkpointing**, live cleaning, and Parquet aggregations. Full operational runbook: [src/streaming/STREAMING.md](src/streaming/STREAMING.md).

### 9.1 End-to-End Streaming Architecture

```text
[Cleaned Parquet 2025] ──► src/streaming/producer.py (Arrow batch replay + atomic checkpoint) ──┐
                                                                                                ├──► Kafka Broker (localhost:9092)
[NYC Open Data API]    ──► src/streaming/live_producer.py (keyset paging + SQLite WAL dedup) ───┘      Topic: `nyc311_dec`
                                                                                                              │
                                                                                                              ▼ (Every 12 hours + HDFS Checkpoint)
                                                                                                src/streaming/spark_consumer.py
                                                                                                (Task 2 live cleaning + dedup + aggs)
                                                                                                              │
                                                        ┌─────────────────────────────────────────────────────┼─────────────────────────────────────────────────────┐
                                                        ▼                                                     ▼                                                     ▼
                                    /nyc311/streaming/raw_cleaned/                     /nyc311/streaming/aggregations/                           /nyc311/streaming/checkpoints/
                                    (Snappy Parquet partitioned by                     ├── by_borough_window/  (1-hour window × borough)         └── nyc311_consumer/
                                     year / month / ingest_date)                       └── by_complaint_type/  (borough × agency × complaint)        (exact Kafka offsets)
```

| Component | File | Role & Key Capabilities |
| :--- | :--- | :--- |
| **Parquet Replay Producer** | [src/streaming/producer.py](src/streaming/producer.py) | Streams Task 2 cleaned Parquet (`data/processed/nyc311_2025_cleaned`) in memory-efficient PyArrow record batches (`pyarrow.dataset`) into Kafka with idempotent Snappy-compressed delivery, `BufferError` backpressure handling, `--rate`/`--limit`/`--batch-size` controls, and resumable `data/streaming_state/replay_checkpoint.json` |
| **Live API Producer** | [src/streaming/live_producer.py](src/streaming/live_producer.py) | Polls NYC Open Data (`erm2-nwe9`) using composite keyset pagination `(created_date, unique_key)` in NYC local time (`America/New_York`), deduplicates via batched SQLite WAL (`sent_keys.db`), verifies Kafka delivery callbacks before committing state, handles exponential backoff retries + 2-day late-arrival lookback, and supports continuous polling or `--once` |
| **Message Broker** | Apache Kafka 3.9.2 (Scala 2.13) + ZooKeeper ([src/streaming/kafka_server.properties](src/streaming/kafka_server.properties)) | Single-node broker on `localhost:9092` (7-day retention, 1 partition, replication factor 1, writable `log.dirs=C:/Users/youse/kafka-data/kafka-logs`) |
| **Spark Streaming Consumer** | [src/streaming/spark_consumer.py](src/streaming/spark_consumer.py) | PySpark Structured Streaming consumer (`spark-sql-kafka-0-10`, auto-matched to installed PySpark version): parses JSON, applies Task 2 cleaning rules on live records, deduplicates per micro-batch, writes partitioned Snappy Parquet + 2 aggregation tables to HDFS (or local), supports **12-hour continuous trigger** (`--mode continuous --interval-hours 12`), **one-shot drain** (`--mode available-now`), and **live demo display** (`--show-live --interval-seconds 5`) |
| **12-Hour Scheduler** | [infra/streaming/schedule_consumer_12h.ps1](infra/streaming/schedule_consumer_12h.ps1) | Optional Windows Task Scheduler script to trigger `spark_consumer.py --mode available-now` every 12 hours automatically without keeping a JVM open 24/7 |
| **Centralized Config** | [config/spark_config.yaml](config/spark_config.yaml) (`streaming:` section) | Configures Kafka bootstrap server, topic `nyc311_dec`, `spark_kafka_package: auto`, `trigger_interval_hours: 12`, `driver_host: 127.0.0.1`, and HDFS/local output & checkpoint paths |

**Kafka Message Contract (`nyc311_dec`):**
- **Format:** Compact UTF-8 JSON; Kafka message key = `unique_key` (string).
- **16 Standardized Fields:** `unique_key`, `created_date`, `closed_date`, `agency`, `agency_name`, `complaint_type`, `descriptor`, `location_type`, `incident_zip`, `incident_address`, `city`, `status`, `borough`, `open_data_channel_type`, `latitude` (`double`), `longitude` (`double`).

### 9.2 Live Data Cleaning & Aggregations in Spark Consumer
Because live API records arrive uncleaned (unlike the Task 2 Parquet archive), `spark_consumer.py` applies the exact Task 2 data-quality rules inside every streaming micro-batch before writing to HDFS:
1. **Hidden Missing Normalization:** Trims all 12 string fields and converts `""`, `"unspecified"`, `"n/a"`, `"na"`, and `"0 unspecified"` (case-insensitive) to `NULL`.
2. **Timestamp & Date-Order Validation:** Parses `created_date` and `closed_date` to `TIMESTAMP`; coerces impossible records (`closed_date < created_date`) to `closed_date = NULL`.
3. **NYC Geospatial Bounds:** Validates `latitude` ∈ `[40.4, 41.0]` and `longitude` ∈ `[-74.3, -73.6]` as `DOUBLE` (out-of-range coordinates coerced to `NULL`).
4. **Per-Batch Deduplication & Partitioning:** Deduplicates by `unique_key` inside each micro-batch and derives `year`, `month`, and `ingest_date` for Hive-partitioned storage.
5. **Three Parquet Outputs Written per Batch (`foreachBatch`):**
   - **Cleaned Events:** `hdfs://localhost:9000/nyc311/streaming/raw_cleaned/` (partitioned by `year`, `month`, `ingest_date`).
   - **Hourly Borough Time-Window Aggregations:** `hdfs://localhost:9000/nyc311/streaming/aggregations/by_borough_window/` (`window_start`, `window_end`, `borough`, `complaint_count`, `batch_id`, `processed_at`).
   - **Complaint-Type & Agency Aggregations:** `hdfs://localhost:9000/nyc311/streaming/aggregations/by_complaint_type/` (`borough`, `agency`, `complaint_type`, `complaint_count`, `batch_id`, `processed_at`).

### 9.3 Source Characteristics & Checkpointing Strategy
- **Source Cadence:** NYC Open Data updates `erm2-nwe9` **daily** (exact publish hour undocumented), and the newest record typically lags ~1 day behind wall-clock time; seeing `new messages sent: 0` between daily refreshes is expected behavior.
- **Three-Layer Fault-Tolerant Checkpointing:**
  1. **Live Producer Checkpoint:** `data/streaming_state/live_checkpoint.json` (written atomically via `.tmp` + `os.replace`) + `data/streaming_state/sent_keys.db` (SQLite WAL). Keys are committed only after Kafka's delivery callback confirms **0 errors**. On restart after downtime, polling resumes from `last_successful_poll_nyc - 2 days` (not `now - 2 days`), guaranteeing zero skipped days and full late-record capture.
  2. **Replay Producer Checkpoint:** `data/streaming_state/replay_checkpoint.json` stores the exact last confirmed Parquet row index so pausing (`Ctrl+C`) and resuming continues seamlessly.
  3. **Spark Structured Streaming Checkpoint:** `hdfs://localhost:9000/nyc311/streaming/checkpoints/nyc311_consumer` (or `data/streaming_state/checkpoints/nyc311_consumer` in local mode) persists exact Kafka partition offsets in HDFS (`offsets/0`, `offsets/1`, ...), ensuring every 12-hour run processes only newly arrived messages with zero duplicates and zero lost records across restarts.

### 9.4 Verified End-to-End Execution Results
- **Live API Backfill (`nyc311_dec`, 2026-12-01 to 2026-12-12):** Loaded **126,762 messages** (~11,400 requests/day, matching the 2025 daily average). Live API connectivity, 16-column normalization, and SQLite WAL deduplication were verified directly against `https://data.cityofnewyork.us/resource/erm2-nwe9.json`.
- **End-to-End Local Cluster Verification (Kafka 3.9.2 + PySpark 3.5.5 + HDFS 3.3.6):**
  - **Batch 0 (`producer.py --limit 5000` -> `spark_consumer.py --storage hdfs --mode available-now`):** Processed **5,000 cleaned messages**, wrote partitioned Snappy Parquet to `/nyc311/streaming/raw_cleaned/year=2025/month=1/ingest_date=2026-12-14/` plus both aggregation tables, and persisted HDFS checkpoint `/nyc311/streaming/checkpoints/nyc311_consumer/offsets/0` = `{"nyc311_dec":{"0":5000}}`.
  - **Batch 1 (Restart & Checkpoint Resume Test — `+1,000` new messages with `--show-live`):** Producer resumed cleanly from row `5,000` to `6,000`; Spark resumed from HDFS offset `5000` and processed **only the 1,000 new messages** (`0` duplicates):

| Live Borough Summary (Batch 1 — 1,000 msgs) | Complaints | Live Top 5 Complaint Types (Batch 1) | Complaints |
| :--- | ---: | :--- | ---: |
| **BRONX** | 432 | **Noise - Residential** | 371 |
| **BROOKLYN** | 216 | **HEAT/HOT WATER** | 246 |
| **MANHATTAN** | 170 | **Illegal Parking** | 99 |
| **QUEENS** | 164 | **Blocked Driveway** | 45 |
| **STATEN ISLAND** | 18 | **Noise** | 29 |

### 9.5 Evolution & Comparison: Initial `streaming-kafka` Draft (`7558feb`) vs. Final Production Streaming (`8e2d27a` / `main`)

The initial `streaming-kafka` branch commit (`7558feb` — *Task 6 Part 1*) laid the groundwork for Kafka producers and docs, while the finalized streaming release (`8e2d27a`, merged into `main`) resolved critical runtime/data-integrity issues and completed the full Spark consumer, checkpointing, and scheduling pipeline:

| Dimension | Initial `streaming-kafka` Draft (`7558feb`) | Final Production Implementation (`8e2d27a` / `main`) | Why This Matters |
| :--- | :--- | :--- | :--- |
| **Spark Structured Streaming Consumer** | Missing (`TODO` in `STREAMING.md`) | Full [src/streaming/spark_consumer.py](src/streaming/spark_consumer.py) with live cleaning, 1-hour borough windows, complaint/agency aggregations, Snappy Parquet output & HDFS checkpointing | Completes the end-to-end Kafka -> Spark -> HDFS streaming loop |
| **12-Hour Scheduling** | Not implemented | Built-in `--mode continuous --interval-hours 12` trigger + `--mode available-now` + [infra/streaming/schedule_consumer_12h.ps1](infra/streaming/schedule_consumer_12h.ps1) (plus `--interval-seconds` & `--show-live` for demos) | Supports both 24/7 continuous Spark triggers and low-memory Windows Task Scheduler runs |
| **`producer.py` Execution & Role** | Imported non-existent `kafkaSender` (`ModuleNotFoundError`); polled API instead of Parquet (contradicting docs); called `flush()` + SQLite `commit()` on **every single row**; used `producer.close()` (incompatible with `confluent-kafka`) | True **Parquet Replay Producer** using `confluent-kafka` directly + `pyarrow.dataset` streaming batches, idempotent Snappy batch delivery, `--rate`/`--limit`, and atomic `replay_checkpoint.json` | Eliminates crash on startup and speeds throughput from hours to seconds while matching `STREAMING.md` |
| **`live_producer.py` Pagination & Data Integrity** | Used `created_date > last` only (risked **dropping rows sharing identical timestamps** on 5,000-row page boundaries); missed late-arriving records; no delivery error verification before saving state; leaked `open()` handles; unused `pandas` import | Composite keyset pagination `(created_date, unique_key)` + **batched SQLite WAL dedup** (`executemany` committed only after Kafka delivery callbacks confirm 0 errors) + `BufferError` handling + exponential backoff retries | Guarantees zero lost rows on busy timestamps, zero silent Kafka failures, and fast batch throughput |
| **Downtime & Timezone Handling** | Used machine local `datetime.now()` (UTC+2 vs NYC UTC-5) and skipped missed days if stopped longer than `LOOKBACK_DAYS` (2 days) | Anchored to `America/New_York` timezone; resumes from `last_successful_poll_nyc - lookback_days` with atomic `.tmp` + `os.replace` checkpointing | Prevents 7-hour timezone drift and guarantees zero skipped days after multi-day outages |
| **Portability & Windows Fixes** | Hardcoded `D:/live_state_dec.json` and `D:/kafka-data/kafka-logs`; ZooKeeper `/tmp/zookeeper` failed on non-admin `C:\`; Spark failed on hostnames with `_` and unset `HADOOP_HOME`; `confluent-kafka` missing from `requirements.txt` and state files not in `.gitignore` | Portable `data/streaming_state/` default + CLI flags; writable `C:/Users/youse/kafka-data/` paths; auto-sets `HADOOP_HOME`, `spark.driver.host=127.0.0.1`, and `spark_kafka_package: auto`; updated `requirements.txt`, `spark_config.yaml`, and `.gitignore` | Works cleanly out-of-the-box on Windows without hardcoded drive failures or committing SQLite/checkpoint files to Git |

### 9.6 Limitations
- **Near Real-Time Source:** Because NYC Open Data publishes updates once per day with ~1-day lag, live API streaming is **near real-time** rather than sub-second; `producer.py` (Parquet replay) is provided for high-throughput live demonstrations.
- **Single-Broker Topology:** Local Kafka (`replication-factor = 1`, `partitions = 1`) and single-node HDFS demonstrate the complete streaming, cleaning, aggregation, and checkpointing mechanics without multi-broker high availability.
- **Windows Compatibility Notes:** PySpark 3.5.x pairs with **Java 8 + Python 3.11** (Spark 4.x requires Java 17+); on Windows 11 set `KAFKA_HEAP_OPTS` before launching Kafka scripts, and use a writable folder for ZooKeeper `dataDir` instead of `/tmp/zookeeper`.

---

## 10. Quickstart Guide (Reproduce on Your Machine)

### Step 1 — Install Dependencies & Download 2025 Raw CSV
```bat
pip install -r requirements.txt
python src\etl\fetch_nyc311_2025.py
```
- Takes ~15–30 minutes (automatic retries on HTTP 503/timeouts; resume with `python src\etl\fetch_nyc311_2025.py YYYY-MM-DD`).
- If the repository is inside OneDrive, pause OneDrive or stage the CSV outside OneDrive so the 2.4 GB file is not synced.

### Step 2 — Start HDFS & Upload Raw CSV
Open **Command Prompt (Run as Administrator)**:
```bat
cd C:\hadoop-3.3.6\sbin
start-dfs.cmd
```
Then bootstrap HDFS directories and upload the raw CSV:
```powershell
.\infra\hdfs\bootstrap_hdfs.ps1 -RawCsvPath "data\raw\nyc311_2025.csv"
```

### Step 3 — Run Cleaning, Domain Separation & Parquet Conversion
- **Option A — PySpark Python Script (HDFS mode):**
  ```bat
  python src\etl\clean_and_split_nyc311.py --config config\spark_config.yaml --mode hdfs
  ```
- **Option B — PySpark Python Script (Local mode) + HDFS upload:**
  ```powershell
  python src\etl\clean_and_split_nyc311.py --config config\spark_config.yaml --mode local
  .\infra\hdfs\bootstrap_hdfs.ps1 -ProcessedDir "data\processed"
  ```
- **Option C — Interactive Jupyter Notebook:** Open [notebooks/02_data_cleaning_and_parquet_etl.ipynb](notebooks/02_data_cleaning_and_parquet_etl.ipynb).

### Step 4 — Run the MapReduce Job
Run these on Windows with HDFS started (`start-dfs.cmd`). The mapper and reducer are copied to a path without spaces, because the Windows user name contains a space and breaks Hadoop's local mode.

**1. Export Parquet to CSV and upload to HDFS** (PowerShell, from the project folder)

```powershell
python src\mapreduce\parquet_to_csv.py "data\clean_parquet" data\clean_csv
hdfs dfs -mkdir -p /nyc311/clean_csv
cd data\clean_csv
hdfs dfs -put part_*.csv /nyc311/clean_csv/
cd ..\..
```

**2. Copy the scripts to a path without spaces**

```powershell
mkdir C:\mr
Copy-Item src\mapreduce\mapper.py C:\mr\
Copy-Item src\mapreduce\reducer.py C:\mr\
```

**3. Run the job with a combiner** (Command Prompt, as one line)

```bat
set HADOOP_USER_NAME=silvana
hadoop jar C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.2.4.jar -D "mapreduce.framework.name=local" -D "hadoop.tmp.dir=C:/hadooptmp" -input /nyc311/clean_csv -output /nyc311/output/cc_combiner -mapper "python C:/mr/mapper.py" -combiner "python C:/mr/reducer.py" -reducer "python C:/mr/reducer.py" > C:\mr\job_combiner.log 2>&1
```

For the run without a combiner, remove the `-combiner` option and use a new output folder (for example `/nyc311/output/complaint_count`). For the scalability runs, change `-input` to `/nyc311/clean_csv/part_01.csv`, `part_0[1-3].csv` or `part_0[1-6].csv`.

**4. Check and read the result**

```bat
findstr /i "Traceback Exception successfully" C:\mr\job_combiner.log
hdfs dfs -cat /nyc311/output/cc_combiner/part-00000
```

The job log prints `completed successfully` on success. The output folder must not exist before a run; remove it with `hdfs dfs -rm -r <folder>` to rerun.

### Step 5 — Train the ML Models

**Environment:** Google Colab (Python 3, Java included) or any machine with Java 8/11/17 installed.

1. Upload `nyc311_2025_cleaned-*.zip` to the Colab session (or place the extracted folder `nyc311_2025_cleaned/` next to the notebook).
2. Open the ML notebook and run all cells in order from the top:
   - install PySpark and extract the data,
   - start the Spark session (`spark.driver.memory = 8g`),
   - build the label, split, features and the preprocessing pipeline,
   - train and evaluate Logistic Regression, Random Forest and GBT, compare them, then train the      regression model.
3. The notebook ends with `spark.stop()`.
4. Required libraries: pyspark (tested with 4.0.5), pandas, matplotlib

Notes:
- Run cells in order; later cells depend on `train_prepared` and `test_prepared`.
- Random Forest training takes roughly 6 minutes on free Colab; Logistic Regression under 1 minute.
- All random components use `seed=42`.

---

### Step 6 — Run the Streaming Pipeline (Kafka + 12-Hour Spark Consumer)
Full step-by-step setup: [src/streaming/STREAMING.md](src/streaming/STREAMING.md).

1. **Start HDFS** (Administrator CMD: `cd C:\hadoop-3.3.6\sbin && start-dfs.cmd`), **ZooKeeper**, and **Kafka Broker** (`src/streaming/kafka_server.properties`), then create topic `nyc311_dec`.
2. **Start a Producer** (choose one):
   ```bat
   :: Live NYC Open Data API -> Kafka (add --once for a single catch-up pass)
   python src\streaming\live_producer.py --start-date 2026-12-01T00:00:00 --poll-interval 60

   :: Cleaned Parquet Replay -> Kafka (ideal for controlled demos)
   python src\streaming\producer.py --limit 10000 --rate 2000
   ```
3. **Start the Spark Structured Streaming Consumer** (HDFS Parquet + Checkpoint):
   ```bat
   :: Production: continuous 12-hour trigger
   python src\streaming\spark_consumer.py --storage hdfs --mode continuous --interval-hours 12

   :: One-shot drain (or register 12-hour Windows Scheduled Task via infra/streaming/schedule_consumer_12h.ps1)
   python src\streaming\spark_consumer.py --storage hdfs --mode available-now

   :: Live demo mode (prints incoming sample + borough/complaint tables every 5 seconds)
   python src\streaming\spark_consumer.py --storage hdfs --mode continuous --interval-seconds 5 --show-live
   ```
4. **Verify outputs & checkpoint on HDFS:**
   ```bat
   hdfs dfs -ls -R -h /nyc311/streaming
   ```

---

## 11. Project Roadmap

- [x] **Task 1 — Problem Definition & HDFS:** Define scope, configure Hadoop/HDFS, ingest 2025 dataset (3.66M rows, 2.37 GB) into `/nyc311/raw/`.
- [x] **Task 2 — Data Cleaning, Domain Separation & Parquet ETL:** Normalize hidden nulls, separate all 10 sparse columns into 6 clean domain Parquet datasets, validate dates/coordinates/types, and write partitioned Snappy Parquet to `/nyc311/processed/`.
- [x] **Task 3 — Exploratory Data Analysis (EDA) & Charts:** Analyze temporal surges, borough/precinct hotspots, agency SLAs, and domain-specific insights.
- [x] **Task 4 — Distributed Processing & Performance Evaluation:** Implement Hadoop MapReduce (`src/mapreduce/`), PySpark DataFrame/SQL/RDD (`src/spark/`), and cross-engine scalability & correctness benchmarks (`docs/phase3_pyspark_and_performance.md`).
- [x] **Task 5 — Machine Learning (ML):** Classify complaints as fast or slow to resolve with Logistic Regression, Random Forest and GBT, and predict resolution time with Linear Regression.
- [x] **Task 6 — Streaming:** Ingest live & replayed 311 events via Kafka (`nyc311_dec`) into a 12-hour PySpark Structured Streaming consumer with live cleaning, aggregations, HDFS Parquet output, and fault-tolerant checkpointing.
