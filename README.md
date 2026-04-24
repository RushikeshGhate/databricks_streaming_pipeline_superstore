# Databricks Streaming Pipeline — Superstore

A production-ready **Databricks Asset Bundle** that simulates a real-time retail data streaming pipeline using the Sample Superstore dataset. It continuously ingests CSV files into a Unity Catalog Volume, processes them through a Delta Live Tables pipeline, and produces aggregated analytical reports via a Databricks Workflow.

---

## What This Deployment Does

| Layer | What Happens |
|---|---|
| **Data Generation** | A local Python script reads `SampleSuperstore.csv`, slices it into 50-row chunks, adds a live `event_time` timestamp, and uploads each chunk as a CSV file to a Databricks Unity Catalog Volume every **5 minutes** |
| **Trigger** | The Databricks Job has a **File Arrival trigger** watching the Volume — it fires automatically the moment a new file lands |
| **DLT Pipeline** | Delta Live Tables ingests the file via Auto Loader, cleans it, and builds three aggregated materialized views |
| **Report** | A serverless notebook runs after the pipeline and renders four Plotly charts from the freshly updated tables |

---

## Architecture & Flow

```
Local Machine
─────────────────────────────────────────────
  SampleSuperstore.csv
        │
        ▼
  streaming_data_creataiton.py
  (50 rows/chunk · every 5 min · 60 min total)
        │  uploads via Databricks Files API
        ▼
Unity Catalog Volume
  /Volumes/databricks_learning/superstore/stream_input/
  └── event_date=YYYY-MM-DD/
      └── stream_00001_YYYYMMDD_HHMMSS.csv

Databricks (Azure)
─────────────────────────────────────────────
  File Arrival Trigger (watches the Volume)
        │
        ▼
  ┌─────────────────────────────────────────┐
  │  DLT Pipeline — Superstore Streaming    │
  │                                         │
  │  [Auto Loader]                          │
  │   cloudFiles (CSV) → superstore_raw     │  Streaming Table
  │         │ rename columns to snake_case  │
  │         ▼                               │
  │   superstore_clean                      │  Streaming Table
  │   (cast types · validate · filter)      │
  │         │                               │
  │         ├──▶ superstore_sales_by_       │  Materialized View
  │         │    region_category            │
  │         │                               │
  │         ├──▶ superstore_top_products    │  Materialized View
  │         │                               │
  │         └──▶ superstore_monthly_trend   │  Materialized View
  └─────────────────────────────────────────┘
        │
        ▼
  report.py (Serverless Notebook)
  └── 4 Plotly charts rendered from the live tables
```

---

## How It Was Prepared

### 1. Project Structure (mirrors `databricks-asset-bundles-dais2023`)

```
databricks_streaming_pipeline_superstore/
├── databricks.yml          ← Bundle config: targets, job, DLT pipeline
├── ingest.py               ← DLT: Auto Loader ingestion + column rename
├── transform.py            ← DLT: 3 aggregation materialized views
├── report.py               ← Notebook: Plotly analytics report
├── .github/
│   └── workflows/
│       ├── prod.yml        ← CI/CD: deploy on push to main
│       └── qa.yml          ← CI/CD: deploy on pull_request to main
├── .vscode/settings.json
└── .gitignore
```

### 2. Unity Catalog Setup (created via Databricks CLI)

```bash
# Schema
databricks schemas create --json '{
  "catalog_name": "databricks_learning",
  "name": "superstore"
}'

# Managed Volume for streaming input files
databricks volumes create --json '{
  "catalog_name": "databricks_learning",
  "schema_name": "superstore",
  "name": "stream_input",
  "volume_type": "MANAGED"
}'
```

### 3. Column Name Handling

The raw Superstore CSV has column names with spaces and special characters (`Order ID`, `Sub-Category`, `Country/Region`). Delta Lake rejects these. The `superstore_raw` DLT table renames every column to `snake_case` at ingestion time:

```
"Row ID"         →  row_id
"Order ID"       →  order_id
"Sub-Category"   →  sub_category
"Country/Region" →  country_region
"State/Province" →  state_province
"Product Name"   →  product_name
... (all 21 columns renamed)
```

### 4. Bundle Targets

| Target | Purpose | Schema |
|---|---|---|
| `development` | Default, personal dev copy | `superstore_development` |
| `qa` | Auto-deploys on pull requests | `superstore_qa` |
| `production` | Auto-deploys on merge to `main` | `superstore_production` |

### 5. Bundle Deploy

```bash
cd databricks_streaming_pipeline_superstore
databricks bundle deploy --target development
databricks bundle run databricks_streaming_pipeline_superstore
```

---

## DLT Tables Created

| Table | Type | Description |
|---|---|---|
| `superstore_raw` | Streaming Table | Raw CSV ingested via Auto Loader with snake_case columns |
| `superstore_clean` | Streaming Table | Typed, validated, filtered records |
| `superstore_sales_by_region_category` | Materialized View | Total sales & profit grouped by Region × Category |
| `superstore_top_products` | Materialized View | Products ranked by total sales |
| `superstore_monthly_trend` | Materialized View | Monthly sales & profit trend from `event_time` |

---

## Report Charts

The `report.py` notebook renders four live Plotly charts after every pipeline run:

1. **Total Sales by Region and Category** — grouped bar chart
2. **Total Profit by Region and Category** — grouped bar chart
3. **Top 20 Products by Total Sales** — bar chart coloured by category
4. **Monthly Sales Trend** — line chart from streaming `event_time`

---

## Local Streaming Script

`data/streaming_data_creataiton.py` runs on your local machine and feeds the pipeline:

```python
# Key config
CHUNK_SIZE       = 50       # rows per file
INTERVAL_SEC     = 300      # upload every 5 minutes
TOTAL_RUNTIME_MIN = 60      # runs for 60 minutes total
VOLUME_PATH      = "/Volumes/databricks_learning/superstore/stream_input"
```

It authenticates using the cached OAuth token from the Databricks CLI (`~/.databricks/token-cache.json`) — no hardcoded credentials.

---

## CI/CD (GitHub Actions)

| Event | Workflow | Target |
|---|---|---|
| Push to `main` | `prod.yml` | `production` |
| Pull Request to `main` | `qa.yml` | `qa` |

**Required GitHub Secret:** `DATABRICKS_TOKEN`  
Add under: **Settings → Secrets and variables → Actions → New repository secret**

---

## Workspace

- **Host:** `https://adb-7405605739972173.13.azuredatabricks.net`
- **Catalog:** `databricks_learning`
- **Schema (dev):** `superstore_development`
- **Volume:** `/Volumes/databricks_learning/superstore/stream_input`
- **Job URL:** https://adb-7405605739972173.13.azuredatabricks.net/jobs/747894468059352
- **Pipeline URL:** https://adb-7405605739972173.13.azuredatabricks.net/pipelines/da56bd07-c26e-4255-9276-23efdd83879e
