<#
.SYNOPSIS
    Bootstraps the NYC 311 Pulse HDFS directory hierarchy and optionally uploads raw/processed datasets.
.EXAMPLE
    .\infra\hdfs\bootstrap_hdfs.ps1 -RawCsvPath "C:\Users\youse\nyc311_data\nyc311_2025.csv"
#>
param(
    [string]$RawCsvPath = "",
    [string]$ProcessedDir = ""
)

$ErrorActionPreference = "Stop"

Write-Host "Creating HDFS directory structure under /nyc311 ..."
hdfs dfs -mkdir -p /nyc311/raw /nyc311/processed /nyc311/processed/domains

if ($RawCsvPath -ne "") {
    if (-not (Test-Path $RawCsvPath)) {
        throw "Raw CSV file not found: $RawCsvPath"
    }
    Write-Host "Uploading $RawCsvPath to /nyc311/raw/nyc311_2025.csv ..."
    hdfs dfs -put -f $RawCsvPath /nyc311/raw/nyc311_2025.csv
}

if ($ProcessedDir -ne "") {
    if (-not (Test-Path $ProcessedDir)) {
        throw "Processed directory not found: $ProcessedDir"
    }
    Write-Host "Uploading processed Parquet datasets from $ProcessedDir to /nyc311/processed/ ..."
    hdfs dfs -put -f "$ProcessedDir\*" /nyc311/processed/
}

Write-Host "`nHDFS /nyc311 summary:"
hdfs dfs -ls -h /nyc311 /nyc311/raw /nyc311/processed
hdfs dfs -du -h /nyc311
