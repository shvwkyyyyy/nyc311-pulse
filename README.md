# NYC 311 Pulse

> **Understanding & Analyzing New York City's 311 Non-Emergency Service Requests (2020 – Present)**

*Living Document — This README introduces the dataset, defines the problem and project goals, outlines the system architecture, and tracks our progress across each stage of the project.*

---

## 1. About the Dataset

New York City's **311** is the city's central, 24/7 non-emergency hotline and digital service that connects residents, businesses, and visitors with municipal government services. Every day, thousands of New Yorkers contact 311 to report everyday city issues—ranging from residential noise, heating and hot water outages, illegal parking, and missed trash pickups to potholes, streetlight failures, and water leaks.

The **NYC 311 Service Requests (2020 – Present)** dataset captures a detailed record of these citizen reports—**over 23.4 million requests** spanning from 2020 to today. Each record represents a single request submitted to the city and tells the story of:
- **What happened:** The type of complaint or issue reported and its specific details.
- **Where it happened:** The borough, neighborhood, street address, ZIP code, and location coordinates within New York City.
- **Who handled it:** The city agency responsible for responding (such as the Police Department, Housing Preservation & Development, Sanitation, Transportation, or Environmental Protection).
- **When & how it was resolved:** When the request was opened, how it was submitted (phone, mobile app, or online), its current status, and when/how it was closed.

Together, this dataset acts as a real-time pulse of life across New York City's five boroughs—reflecting neighborhood needs, seasonal shifts, and how effectively city agencies respond to the public.

*(For full dataset details and file documentation, see [data/README.md](data/README.md).)*

---

## 2. Problem Definition

### 2.1 Background
Because 311 serves an entire metropolis of over 8 million people, the volume of incoming requests is massive and continuous. City planners, community boards, and municipal agencies rely on this information to understand what residents are experiencing and where public services are falling behind.

### 2.2 The Core Problem
Despite having millions of records documenting city life, turning this raw information into clear, reliable answers is challenging for several reasons:

1. **Massive Scale:**
   With more than 23 million records collected since 2020, the dataset is far too large to open, explore, or analyze comfortably using standard everyday tools. It requires a dedicated big-data approach to store and process efficiently.
2. **Messy & Incomplete Real-World Records:**
   Because requests come from millions of people through multiple channels, real-world records naturally contain missing details, open cases with no resolution date yet, inconsistent descriptions, and formatting differences across fields.
3. **Hidden Patterns & Operational Blind Spots:**
   Decision-makers need clear visibility into which neighborhoods face the most recurring problems, which agencies experience delays or backlogs, how complaints shift across seasons and times of day, and when sudden spikes in demand occur.

### 2.3 Project Goal
The goal of **NYC 311 Pulse** is to take this large-scale, pre-downloaded dataset and build a complete big-data workflow—from distributed storage and data cleaning, through visual exploration, large-scale processing, predictive modeling, and real-time streaming insights—to uncover meaningful patterns in city service demand and agency responsiveness.

### 2.4 Key Questions We Aim to Answer
- **What are New Yorkers reporting most?** Which complaint types dominate across the city and within each borough?
- **Where are the hotspots?** Which boroughs, ZIP codes, and communities experience the highest volume of complaints or the longest waits?
- **How do requests change over time?** What seasonal, monthly, weekly, and hourly rhythms appear in city complaints?
- **How well do city agencies respond?** Which agencies handle the heaviest workloads, how quickly are requests closed, and where do backlogs build up?
- **Can we predict and monitor demand?** Can we forecast complaint patterns or resolution outcomes and track incoming requests in real time?

---

## 3. System Architecture & Tech Stack

```text
[NYC Open Data (erm2-nwe9)]
           │  (Pre-downloaded CSV Dataset)
           ▼
   [Local Raw Staging]  (data/raw/)
           │  hdfs dfs -put
           ▼
   [HDFS Raw Zone]      (/nyc311/raw/)
           │
           ├──► [Hadoop MapReduce] (src/mapreduce/)  ──► Batch summaries & baseline counts
           │
           └──► [Apache Spark ETL] (src/etl/)        ──► Cleaning, typing, Parquet (/nyc311/processed/)
                                                                │
                                                                ▼
                                                     [Spark Analytics & Notebooks] (notebooks/)
```

| Layer | Technology / Location | Purpose |
| :--- | :--- | :--- |
| **Data Source** | NYC Open Data (`erm2-nwe9`) | Pre-downloaded 23.4M+ service requests (2020–Present), see [data/README.md](data/README.md) |
| **Distributed Storage** | Apache Hadoop HDFS 3.3.6 (`infra/hdfs/`) | Fault-tolerant storage for raw CSV and partitioned Parquet |
| **Batch Processing** | Hadoop MapReduce (`src/mapreduce/`) | Low-level distributed aggregations & word/key-value summaries |
| **ETL & Analytics** | Apache Spark (`src/etl/`, `config/spark_config.yaml`) | Schema enforcement, cleaning, Parquet conversion, SLA & surge analytics |
| **Exploration** | Jupyter Notebooks (`notebooks/`) | Visualization, SLA dashboards, and hotspot analysis |

---

## 4. Repository Structure

```text
nyc311-pulse/
├── config/
│   └── spark_config.yaml       # Spark session, memory, and shuffle settings
├── data/
│   ├── README.md               # Dataset schema, location-column warning, & download guide
│   ├── raw/                    # (Git-ignored) Local raw CSV/API downloads
│   └── processed/              # (Git-ignored) Local sample/processed outputs
├── docs/                       # Architecture diagrams, design notes, and reports
├── infra/
│   └── hdfs/                   # HDFS setup, directory bootstrap, and helper scripts
├── logs/                       # Pipeline execution and job logs
├── notebooks/                  # Exploratory data analysis and visualization notebooks
├── src/
│   ├── etl/                    # PySpark ingestion, cleaning, and Parquet ETL jobs
│   └── mapreduce/              # Hadoop MapReduce jobs (Mapper / Reducer)
├── requirements.txt            # Python dependencies
└── README.md                   # Project problem definition, architecture, & roadmap
```

---

## HDFS Storage (Task 1)

- **Data:** NYC 311 Service Requests, year 2025 only (3,655,759 rows, 2.37 GB), downloaded with `src/etl/fetch_nyc311_2025.py`
- **HDFS path:** `/nyc311/raw/nyc311_2025.csv` (19 blocks of 128 MB, replication 1, HEALTHY)
- **Spark path:** `hdfs://localhost:9000/nyc311/raw/nyc311_2025.csv`

**To load the data on your own machine** (HDFS runs per machine):
1. Get `nyc311_2025.csv` (run the fetch script, or use the shared Drive link).
2. Start HDFS from an Administrator CMD: `cd C:\hadoop\sbin` then `start-dfs.cmd`
3. `hdfs dfs -mkdir -p /nyc311/raw`
4. `hdfs dfs -put "<path>\nyc311_2025.csv" /nyc311/raw/`
5. Check: `hdfs dfs -ls -h /nyc311/raw` (expect 2.4 G)

Full details, numbers and screenshots: [docs/hdfs_storage.md](docs/hdfs_storage.md) and [docs/hdfs_screenshots.pdf](docs/hdfs_screenshots.pdf).



### Downloading the data (API script)

`src/etl/fetch_nyc311_2025.py` downloads all 2025 NYC 311 requests from the NYC Open Data API, one request per day, into `data/raw/nyc311_2025.csv` (44 columns, about 3.66M rows, 2.4 GB).

```bat
pip install requests
python src\etl\fetch_nyc311_2025.py
```

- Run it **from the repository root**, because the output path is relative.
- It takes about 15-30 minutes. `[Retry ...]` messages (HTTP 503, timeouts) are normal, the script retries by itself.
- **Running it again overwrites the file** and starts from 2025-01-01.
- If your internet drops and the script stops, resume from the last day printed + 1:
  `python src\etl\fetch_nyc311_2025.py 2025-07-12` (appends to the existing file).
- Optional: a free NYC Open Data app token makes the server faster. `set NYC_OPEN_DATA_APP_TOKEN=<token>` before running.
- If the repository is inside OneDrive, pause OneDrive syncing first so the 2.4 GB file is not uploaded.
- The CSV is ignored by git (see `.gitignore`), so never commit it.

Shortcut: instead of downloading, copy `nyc311_2025.csv` from the shared Drive link into `data/raw/`.

## 5. Project Roadmap

- [x] **Task 1 — Problem Definition & HDFS:** Define the problem and project scope, set up Hadoop/HDFS, and store the dataset in HDFS.
- [ ] **Task 2 — Data Cleaning & Preprocessing:** Clean missing, inconsistent, and malformed records and prepare structured data for analysis.
- [ ] **Task 3 — Exploratory Data Analysis (EDA) & Charts:** Explore trends, borough hotspots, agency performance, and build clear visualizations.
- [ ] **Task 4 — MapReduce:** Implement and run distributed MapReduce jobs over the dataset.
- [ ] **Task 5 — Machine Learning (ML):** Build predictive models (e.g., complaint classification, resolution time prediction, or surge forecasting).
- [ ] **Task 6 — Streaming:** Simulate and process live incoming 311 service requests as a real-time data stream.
