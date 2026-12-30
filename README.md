# NOAA AIS Vessel Traffic Pipeline (PySpark + Delta Lake + Databricks)

An end-to-end **Medallion Architecture** data pipeline built on **PySpark** and **Delta Lake** that ingests real U.S. Coast Guard / NOAA MarineCadastre Automatic Identification System (AIS) vessel position broadcasts, validates and deduplicates records idempotently, quarantines bad rows with explicit reasons, builds analytics-ready Gold summaries, logs every run (including failures) for observability, and deploys to **Databricks Free Edition** with a **Databricks Asset Bundle**. An **Azure DevOps** CI/CD pipeline is included but has not been run yet.

The exact same transformation code (`src/ais_pipeline/transforms.py`) runs both locally (Apache Spark + Delta Lake) and on Databricks Serverless with Unity Catalog. Local runs cache DataFrames; Databricks runs don't, because serverless environment versions below 5 reject `df.cache()`.

---

## Architecture

```mermaid
flowchart LR
    NOAA["NOAA MarineCadastre<br/>Daily AIS (.csv.zst)"]
    DL["scripts/download_ais.py<br/>Local Download (--sample / --full)"]
    LAND["Local data/raw/*.csv<br/>or UC Volume /Volumes/workspace/ais_&lt;env&gt;/raw_ais"]

    BRONZE[("Bronze: ais_bronze<br/>Raw strings + load metadata<br/>(atomic replaceWhere)")]
    SILVER[("Silver: ais_silver<br/>Explicit schema, deduplicated<br/>Partitioned by event_date<br/>(Delta MERGE)")]
    REJECT[("Quarantine: ais_rejected<br/>Bad MMSI / coords / timestamp / speed<br/>+ rejection_reason")]

    G1[("gold_ships_per_day")]
    G2[("gold_avg_speed_by_vessel_type")]
    G3[("gold_hourly_traffic")]
    G4[("gold_regional_activity")]

    RUNLOG[("Audit: pipeline_run_log<br/>Rows in/clean/dup/rejected,<br/>run time, data delay, status, error")]
    DASH["Operations &amp; Gold Dashboard<br/>Databricks AI/BI (.lvdash.json)<br/>or Local HTML Dashboard"]

    NOAA --> DL --> LAND --> BRONZE
    BRONZE --> SILVER
    BRONZE --> REJECT
    SILVER --> G1
    SILVER --> G2
    SILVER --> G3
    SILVER --> G4
    BRONZE -.-> RUNLOG
    SILVER -.-> RUNLOG
    REJECT -.-> RUNLOG
    G1 --> DASH
    G2 --> DASH
    G4 --> DASH
    REJECT --> DASH
    RUNLOG --> DASH
```

---

## Operations & Gold Dashboard

### On Databricks

The AI/BI dashboard in the `dev` target on Databricks Free Edition, after the initial load and a rerun on the same files:

![Databricks AI/BI dashboard after two runs](docs/images/databricks-dashboard.png)

**1.5M** rows processed and **708** rejected rows are totals over the two runs. Each run read the same 750,000 rows and rejected the same 354.

### Local

Rendered directly from the local Delta tables after three live runs (initial real-data load, idempotent rerun on the same files, and a broken CSV failure):

![Local AIS Operations & Gold Dashboard](docs/images/local-dashboard.png)

The Databricks dashboard is defined in `dashboards/ais_operations.lvdash.json`. `resources/ais_dashboard.yml` sets its catalog and schema, so one definition serves both `dev` (`workspace.ais_dev`) and `prod` (`workspace.ais_prod`, not deployed yet).

---

## Key Features

- **Real Public Maritime Data**: Streams daily U.S. coastal AIS broadcast files directly from NOAA/BOEM MarineCadastre (`https://noaaocm.blob.core.windows.net/ais/csv2/csv{year}/ais-{YYYY-MM-DD}.csv.zst`, CC0 public domain). Supports both a fast real `--sample` mode (streams only the first N rows per day without downloading ~230 MB per day) and `--full` mode. Normalizes both current snake_case (`csv2`) and legacy pre-2025 PascalCase NOAA headers.
- **Idempotent Medallion Layers**:
  - **Bronze (`ais_bronze`)**: Preserves all 17 raw columns as strings plus `_source_file`, `_source_row_num`, `_ingested_at`, and `_run_id`. Uses atomic Delta `replaceWhere` on `_source_file` so reruns never duplicate raw rows.
  - **Silver (`ais_silver`)**: Enforces explicit types, maps USCG/ITU AIS vessel type codes to readable `vessel_category` labels, partitions by `event_date`, deduplicates within-batch on `(mmsi, base_date_time)`, and uses Delta `MERGE` (`WHEN NOT MATCHED THEN INSERT *`) so rerunning the same file adds **0** duplicate rows.
  - **Quarantine (`ais_rejected`)**: Isolates rows failing validation with explicit, semicolon-joined `rejection_reason` values:
    - `missing_or_invalid_mmsi` (blank, non-9-digit, ITU-R M.585 MID outside `201..775`, or repeated placeholder)
    - `invalid_timestamp` (unparseable, before `2009-01-01`, or > 1 day in the future)
    - `invalid_coordinates` (missing, outside `[-90, 90]` / `[-180, 180]`, or `(0.0, 0.0)` Null Island)
    - `invalid_speed` (non-empty `sog` that is unparseable, `< 0`, or `>= 102.2` knots AIS sentinel)
  - **Gold Summaries**: `gold_ships_per_day`, `gold_avg_speed_by_vessel_type`, `gold_hourly_traffic`, and `gold_regional_activity`.
- **SRE-Grade Run Observability (`pipeline_run_log`)**:
  - Appends one structured row per run on both `SUCCESS` and `FAILED` runs: `rows_in`, `rows_clean`, `rows_duplicate`, `rows_rejected`, `run_duration_sec`, `data_delay_hours`, `status`, and `error_message`.
  - Enforces strict row reconciliation on every successful run: `rows_in == rows_clean + rows_duplicate + rows_rejected`.
- **Databricks Free Edition Asset Bundle + Azure DevOps CI/CD**:
  - Serverless-only job definition (`environments` + `environment_key`, no custom clusters), max 1 concurrent run (within Free Edition's 5-task limit), daily cron schedule (`PAUSED` in `dev`, `UNPAUSED` in `prod`), 2 retries with 60s backoff, and failure email alerts.
  - Separate Unity Catalog schemas (`workspace.ais_dev` and `workspace.ais_prod`) and managed volumes (`raw_ais`) within Free Edition's single workspace/metastore.
  - 3-stage `azure-pipelines.yml`: `Test` (pytest + wheel build) -> `ValidateAndDeployDev` -> `DeployProd` (manual approval environment).

---

## Project Layout

```text
├── databricks.yml                      # Databricks Asset Bundle (dev & prod targets)
├── azure-pipelines.yml                 # Azure DevOps CI/CD pipeline
├── pyproject.toml                      # Package metadata & wheel entry points (CLI and Databricks job)
├── requirements.txt                    # Local Spark + Delta + test dependencies
├── resources/
│   ├── ais_unity_catalog.yml           # Unity Catalog schema & landing volume per target
│   ├── ais_pipeline_job.yml            # Scheduled serverless Databricks job with retries & alerts
│   └── ais_dashboard.yml               # Databricks AI/BI dashboard resource
├── dashboards/
│   └── ais_operations.lvdash.json      # Databricks AI/BI dashboard definition
├── scripts/
│   ├── download_ais.py                 # Real NOAA MarineCadastre AIS downloader (--sample / --full)
│   └── benchmark_optimization.py       # Before vs After Spark/Delta query optimization benchmark
├── src/ais_pipeline/
│   ├── config.py                       # Storage backend config (local paths vs Unity Catalog)
│   ├── spark_session.py                # Shared SparkSession factory (local Delta / Databricks)
│   ├── schemas.py                      # Explicit Bronze/Silver/Rejected/Run-Log schemas
│   ├── transforms.py                   # Pure PySpark medallion transformations
│   ├── io_delta.py                     # Idempotent Delta Lake writers (replaceWhere / MERGE)
│   ├── pipeline.py                     # Orchestrator + run-log auditing + reconciliation check
│   ├── cli.py                          # CLI & Databricks wheel task entry point
│   └── local_dashboard.py              # Self-contained local HTML dashboard generator
└── tests/
    ├── conftest.py                     # Local Spark + Delta pytest fixture
    ├── test_cleaning.py                # Unit tests for cleaning, quarantine, legacy headers, dedup
    ├── test_pipeline.py                # End-to-end tests for reconciliation, reruns, failure logging
    └── test_bundle_config.py           # Static checks for DAB Free Edition rules, dashboard & ADO YAML
```

---

## Local Quickstart

Prerequisites: **Python 3.10+**, **Java 17 or 21** (OpenJDK 21 tested).

On Windows, the local Spark steps (`ais-pipeline --mode local`, the dashboard, the benchmark and `pytest`) don't work with a plain install: Spark needs `HADOOP_HOME` with `winutils.exe`, and PySpark 4.0.1 workers crash on Python 3.12. Run them in WSL, Linux or macOS. Downloading data and deploying to Databricks work on Windows without this.

```bash
# 1. Create a virtual environment and install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install --no-deps -e .

# 2. Download 3 days of real NOAA 2026 AIS sample data (750,000 rows, ~73 MB total)
python scripts/download_ais.py --sample --start-date 2026-01-01 --days 3 --max-rows-per-day 250000

# 3. Run the medallion pipeline locally
ais-pipeline --mode local --input-path data/raw --warehouse-dir warehouse --show-summary

# 4. Re-run on the exact same files to verify idempotency (adds 0 new silver rows)
ais-pipeline --mode local --input-path data/raw --warehouse-dir warehouse --show-summary

# 5. Generate and serve the local dashboard
python -m ais_pipeline.local_dashboard --warehouse-dir warehouse --output local_output/dashboard.html --serve

# 6. Run the query optimization benchmark
python scripts/benchmark_optimization.py --warehouse-dir warehouse --runs 7

# 7. Run the test suite
pytest -v
```

---

## Measured Results

Except for the Databricks runs below, measured locally on **Linux x86_64 (8 vCPUs)** running **PySpark 4.0.1** and **Delta Lake 4.0.0** on **OpenJDK 21** against **750,000 real NOAA MarineCadastre 2026 AIS rows** (`2026-01-01` through `2026-01-03`, 250,000 rows/day):

### Pipeline Runs & Reconciliation

| Run | Input | Status | Rows In | Clean | Duplicate | Rejected | Run Time | `ais_silver` Total |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 (Initial load) | `data/raw` (3 real NOAA CSVs) | `SUCCESS` | 750,000 | 749,570 | 76 | 354 | 33.73s | 749,570 |
| 2 (Idempotent rerun) | `data/raw` (same 3 files) | `SUCCESS` | 750,000 | 0 | 749,646 | 354 | 40.47s | 749,570 (+0) |
| 3 (Broken CSV) | `broken_ais.csv` (bad headers) | `FAILED` | 0 | 0 | 0 | 0 | 2.09s | 749,570 (unchanged) |

- Every successful run reconciled exactly (`rows_clean + rows_duplicate + rows_rejected == rows_in`).
- All 354 rejected rows in the real NOAA dataset were real invalid/non-ship MMSIs (e.g. placeholder `123456789` "TURN TWO", buoy `941218891` "SCANDIA BUOY 1", prefix-8 `868233290` "VALKYRIE" outside ITU-R M.585 ship station MID range `201..775`).
- All 16 automated pytest cases pass (`pytest -v`).

### Databricks Free Edition Runs (`dev`)

The same three files, uploaded to the `raw_ais` volume and processed by the serverless job:

| Run | Status | Rows In | Clean | Duplicate | Rejected | Run Time |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 (Initial load) | `SUCCESS` | 750,000 | 749,570 | 76 | 354 | 50.65s |
| 2 (Idempotent rerun) | `SUCCESS` | 750,000 | 0 | 749,646 | 354 | 30.63s |

Row counts match the local runs exactly.

### Query Optimization Benchmark (`scripts/benchmark_optimization.py`)

Query: Summarize vessel traffic within 50 nautical miles of the Port of New York / New Jersey (`40.6681 N, 74.0451 W`), joining `ais_silver` (749,570 rows) with `vessel_dim` (15,654 distinct vessels) on `mmsi`.

| Variant | Execution Plan | Median Latency (7 runs) | Range |
| --- | --- | ---: | --- |
| **Before** | `SortMergeJoin` on full table + Python UDF (`BatchEvalPython`) | **0.774s** | 0.743s – 0.910s |
| **After** | Native Spark SQL Haversine + filter before join + `BroadcastHashJoin` | **0.547s** | 0.515s – 0.753s |

- **Result**: **1.42x faster** (**29.3%** median latency reduction) with an **exact row-for-row output match** across all 12 vessel categories.

---

## Run It on Databricks Free Edition (Windows PowerShell)

These are the steps used for the Databricks runs above. Replace everything in `<...>` with your own values. Keep each `databricks` command on one line, because PowerShell doesn't accept `\` line endings. You don't need Java, because Spark runs on Databricks.

> **Verification scope**
> - **Run on Databricks Free Edition (`dev` target only)**: bundle deploy, upload of the 3 CSVs, the serverless job (initial load and rerun), and the AI/BI dashboard.
> - **Run locally only**: the broken-file failure run, the query benchmark, the HTML dashboard, and the test suite.
> - **Not run yet**: the `prod` target, `azure-pipelines.yml` in Azure DevOps, and a failed job run on Databricks, so its retries and failure emails are configured but untested.

### 1. Install the tools

You need a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account, Git, Python 3.12 and the Databricks CLI:

```powershell
winget install --id Git.Git -e
winget install --id Python.Python.3.12 -e
winget install --id Databricks.DatabricksCLI -e
```

Open a **new** PowerShell window so it finds the new commands, then check them:

```powershell
git --version
py -3.12 --version
databricks --version
```

### 2. Clone the repository and create a virtual environment

```powershell
git clone https://github.com/Aryashrestha2023/vessel-traffic-pipeline.git
cd vessel-traffic-pipeline
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt build
pip install --no-deps -e .
```

If PowerShell says "running scripts is disabled on this system", run `Set-ExecutionPolicy -Scope Process Bypass` and activate again. Keep the environment active for the next steps, because the deploy uses it to build the Python wheel.

### 3. Download the NOAA data

Free Edition restricts outbound internet access, so download on your own computer:

```powershell
python scripts/download_ais.py --sample --start-date 2026-01-01 --days 3 --max-rows-per-day 250000
```

**Expect:** three CSV files in `data\raw`, 750,000 rows in total (about 73 MB).

### 4. Get your workspace URL and warehouse ID

1. Sign in to your Free Edition workspace and copy its URL from the address bar, up to `.com`.
2. Click **SQL Warehouses** in the left sidebar, then **Serverless Starter Warehouse**.
3. Copy the ID from the **Connection details** tab or the page URL (`/sql/warehouses/<WAREHOUSE_ID>`).

### 5. Sign in with the Databricks CLI

```powershell
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile DEFAULT
```

**Expect:** your browser opens to approve the login. The CLI saves it as the `DEFAULT` profile, so the later commands need no token.

### 6. Validate and deploy

```powershell
databricks bundle validate -t dev --var="warehouse_id=<WAREHOUSE_ID>" --var="alert_email=<YOUR_EMAIL>"
databricks bundle deploy -t dev --var="warehouse_id=<WAREHOUSE_ID>" --var="alert_email=<YOUR_EMAIL>"
```

**Expect:** the deploy builds the wheel and creates the `workspace.ais_dev` schema, the `raw_ais` volume, the serverless job and the dashboard. The dashboard has no data until the job has run.

### 7. Upload the data

```powershell
databricks fs cp --recursive data/raw dbfs:/Volumes/workspace/ais_dev/raw_ais
```

**Expect:** the three CSV files appear under **Catalog** > `workspace` > `ais_dev` > **Volumes** > `raw_ais`.

### 8. Run the job

```powershell
databricks bundle run ais_medallion_job -t dev --var="warehouse_id=<WAREHOUSE_ID>" --var="alert_email=<YOUR_EMAIL>"
```

**Expect:** the run ends in `SUCCESS`. The measured run took 50.65 seconds and split the 750,000 rows into 749,570 clean, 76 duplicate and 354 rejected.

### 9. Run it again

Run the same command from step 8 a second time.

**Expect:** `SUCCESS` again with **0 clean rows added**. The measured rerun took 30.63 seconds and counted 749,646 duplicates and the same 354 rejected rows.

### 10. Open the dashboard

In the workspace, click **Dashboards** in the left sidebar and open **`[dev <your-name>] [dev] AIS Vessel Traffic & Pipeline Health`**. If it was already open, click **Refresh**.

**Expect:** the [dashboard shown above](#on-databricks), with both runs in the run log.

### Problems you may hit

- **`does not have required scopes: workspace`**: the CLI is using an access token with limited scopes. Clear any saved token variables, then sign in through the browser as in step 5:

```powershell
Remove-Item Env:DATABRICKS_HOST, Env:DATABRICKS_TOKEN -ErrorAction SilentlyContinue
```

- **"Published dashboard has been republished"**: this appears when you redeploy while the dashboard is open. Reload the browser page.
- **`No module named build`**: the virtual environment isn't active. Run `.venv\Scripts\Activate.ps1` and deploy again.

---

## Azure DevOps CI/CD (Not Run Yet)

Create the variable group `databricks-ais-pipeline` (`DATABRICKS_HOST`, secret `DATABRICKS_TOKEN`, `DATABRICKS_WAREHOUSE_ID`, `ALERT_EMAIL`), create an Environment named `prod` with a manual approval check, and point an Azure Pipeline at `azure-pipelines.yml`.

---

## Data Attribution

AIS vessel broadcast data is sourced from the **NOAA / BOEM MarineCadastre** project ([marinecadastre.gov/ais](https://marinecadastre.gov/ais)), originating from the U.S. Coast Guard Nationwide Automatic Identification System (NAIS), licensed under CC0 1.0 Universal (public domain).
