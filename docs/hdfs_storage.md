# HDFS Storage Structure (Phase 1)

## 1. Dataset stored
| Item | Value |
|---|---|
| Source | NYC Open Data, 311 Service Requests (Socrata API, dataset id `erm2-nwe9`) |
| API endpoint | https://data.cityofnewyork.us/resource/erm2-nwe9.json |
| Subset used | Year 2025 only (`created_date` from 2025-01-01 to 2025-12-31) |
| Downloaded by | `src/etl/fetch_nyc311_2025.py` (one request per day, CSV output) |
| Rows downloaded | 3,655,759 (1,872,037 + 1,783,722, the script was resumed once after a network drop) |
| Columns | 44 |
| Local file | `data/raw/nyc311_2025.csv` (2,549,697,290 bytes, about 2.37 GB) |
| HDFS file | `/nyc311/raw/nyc311_2025.csv` |

The data is stored exactly as downloaded (no cleaning). Cleaning, Parquet conversion and sampling belong to the later phases.

## 2. Environment
- Hadoop 3.x, pseudo-distributed (single machine, Windows), started with `start-dfs.cmd` from an Administrator terminal.
- Default filesystem: `hdfs://localhost:9000`
- NameNode web UI: http://localhost:9870
- Nodes: 1 NameNode, 1 DataNode, 1 rack.

## 3. Configuration (verified with `hdfs getconf`)
| Setting | Value | Why |
|---|---|---|
| `dfs.blocksize` | 134217728 (128 MB) | Hadoop default; large blocks suit large sequential reads |
| `dfs.replication` | 1 | One DataNode only, so extra copies would be under-replicated and only waste disk |

## 4. Directory structure in HDFS
```
/nyc311
├── raw/        nyc311_2025.csv  (2.37 GB, original CSV, untouched)
└── processed/  (reserved for the cleaning / Parquet output of the next phase)
```
(The `/input` and `/output` folders in the HDFS root come from the lab exercises and are unrelated to the project.)

## 5. Block layout (from `hdfs fsck`)
- File size: 2,549,697,290 bytes
- Blocks: **19** (18 blocks of 134,217,728 bytes + 1 last block of 133,778,186 bytes)
- Replication: 1, all 19 blocks on the single DataNode (127.0.0.1:9866)
- Status: **HEALTHY**, 0 missing, 0 corrupt, 0 under-replicated blocks
- HDFS capacity: 279.1 GB total, 2.4 GB used, 26.9 GB available

Full output: `logs/hdfs_fsck.txt`.

## 6. Commands used (in order)
```bat
:: run in an Administrator CMD
cd C:\hadoop\sbin
start-dfs.cmd
jps

:: any terminal
hdfs dfs -mkdir -p /nyc311/raw
hdfs dfs -put "<full path>\data\raw\nyc311_2025.csv" /nyc311/raw/
hdfs dfs -ls -h /nyc311/raw
hdfs dfs -du -h /nyc311
hdfs dfs -df -h /
hdfs getconf -confKey dfs.blocksize
hdfs getconf -confKey dfs.replication
hdfs dfs -head /nyc311/raw/nyc311_2025.csv
```
`fsck` (PowerShell). The username must not contain a space, otherwise fsck returns HTTP 400:
```powershell
$env:HADOOP_USER_NAME = "Farah"
hdfs fsck /nyc311/raw/nyc311_2025.csv -files -blocks -locations
```

## 7. Screenshots
All screenshots are combined in one file: `docs/hdfs_screenshots.pdf`
- Page 1: `hdfs dfs -ls -h /nyc311/raw` (file uploaded, 2.4 G)
- Pages 2-5: `hdfs fsck` output (19 blocks, HEALTHY)
- Page 6: block information in the NameNode web UI
- Pages 7-9: web UI browsing `/nyc311/raw`, `/nyc311` and `/`

## 8. Design decisions and limitations
- **One year only (2025):** the full dataset is much larger than a single laptop can process comfortably across all phases, so the team agreed to use one full year (3.66M rows, above the recommended 500K minimum).
- **Replication 1:** single-node setup. Fault tolerance is therefore not demonstrated, only the block splitting.
- **Raw data kept as CSV:** Hadoop Streaming (Phase 3) works on text. Samples and Parquet are created by the teams that need them.
- **Limitation:** results describe 2025 only and may not generalize to other years.

## 9. How a teammate loads the data on their own machine
HDFS runs per machine, so each teammate repeats the upload:
1. Get `nyc311_2025.csv` (run `src/etl/fetch_nyc311_2025.py` or use the shared Drive link).
2. Start HDFS (Administrator CMD): `cd C:\hadoop\sbin` then `start-dfs.cmd`.
3. `hdfs dfs -mkdir -p /nyc311/raw`
4. `hdfs dfs -put "<path>\nyc311_2025.csv" /nyc311/raw/`
5. Check: `hdfs dfs -ls -h /nyc311/raw` (expect 2.4 G).

Spark path: `hdfs://localhost:9000/nyc311/raw/nyc311_2025.csv`
