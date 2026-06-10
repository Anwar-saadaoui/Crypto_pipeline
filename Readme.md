# 🚀 Crypto Pipeline — Full Project Documentation

> **Stack:** CoinGecko API → MinIO (Bronze/Silver/Gold) → Snowflake → Tableau  
> **Orchestration:** Apache Airflow | **Containerization:** Docker

---
![Architecture](images/architecture.png)
---
## 📁 Project Structure

```
Crypto_Pipeline/
├── Dockerfile                        # Airflow custom image
├── docker-compose.yml                # Full infrastructure
├── requirements.txt                  # Python dependencies
├── .env                              # Environment variables
├── bronze/
│   └── step1_bronze_ingestion.py     # CoinGecko → MinIO raw JSON
├── silver/
│   └── step2_silver_transform.py     # JSON → cleaned Parquet
├── gold/
│   └── step3_gold_dimensional.py     # Parquet → Star Schema
├── snowflake/
│   ├── Dockerfile                    # Snowflake setup image
│   ├── snowflake_setup.py            # Auto-creates DB + tables
│   ├── snowflake_setup.sql           # Manual SQL fallback
│   └── step4_snowflake_load.py       # Gold → Snowflake loader
├── minIO/
│   ├── Dockerfile                    # MinIO setup image
│   └── setup_minio.py                # Auto-creates buckets
└── dags/
    └── crypto_pipeline_dag.py        # Airflow DAG
```

---

## 🏗️ Architecture — Medallion on MinIO

```
CoinGecko API
      │
      ▼
┌─────────────┐
│   BRONZE    │  Raw JSON  │  crypto-bronze/YYYY/MM/DD/raw_TIMESTAMP.json
│  (Ingest)   │  No transforms — original data always preserved
└──────┬──────┘
       │
       ▼
┌─────────────┐
│   SILVER    │  Parquet (Snappy)  │  crypto-silver/YYYY/MM/DD/silver_TIMESTAMP.parquet
│  (Clean)    │  snake_case, typed, deduplicated, null-dropped
└──────┬──────┘
       │
       ▼
┌─────────────┐
│    GOLD     │  Parquet (Snappy)  │  crypto-gold/YYYY/MM/DD/{table}.parquet
│  (Model)    │  Star Schema: 3 dims + 1 fact table
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  SNOWFLAKE  │  CRYPTO_DW.CRYPTO_SCHEMA
│    (DWH)    │  DIM_DATE, DIM_TIME, DIM_CRYPTOCURRENCY, FACT_MARKET_SNAPSHOT
└──────┬──────┘
       │
       ▼
┌─────────────┐
│   TABLEAU   │  Connected via Snowflake ODBC/Native connector
│    (BI)     │  Dashboards, KPIs, Charts, Heatmaps
└─────────────┘
```

---

## 🗄️ Dimensional Model — Star Schema

### `DIM_CRYPTOCURRENCY`
| Column | Type | Description |
|---|---|---|
| `CRYPTO_KEY` | VARCHAR(12) PK | MD5 surrogate key |
| `COIN_ID` | VARCHAR(100) | CoinGecko ID (e.g. bitcoin) |
| `NAME` | VARCHAR(200) | Full name (e.g. Bitcoin) |
| `SYMBOL` | VARCHAR(20) | Ticker (e.g. BTC) |
| `MARKET_CAP_RANK` | INTEGER | Rank by market cap |
| `IMAGE_URL` | VARCHAR(500) | Logo URL |

### `DIM_DATE`
| Column | Type | Description |
|---|---|---|
| `DATE_KEY` | INTEGER PK | Format YYYYMMDD |
| `FULL_DATE` | DATE | Full date |
| `YEAR` | INTEGER | Year |
| `MONTH` | INTEGER | Month number |
| `DAY` | INTEGER | Day number |
| `WEEK_OF_YEAR` | INTEGER | ISO week |
| `DAY_OF_WEEK` | INTEGER | 0=Monday |
| `QUARTER` | INTEGER | Q1–Q4 |
| `MONTH_NAME` | VARCHAR(20) | e.g. January |
| `DAY_NAME` | VARCHAR(20) | e.g. Monday |

### `DIM_TIME`
| Column | Type | Description |
|---|---|---|
| `TIME_KEY` | INTEGER PK | Format HHMMSS |
| `HOUR` | INTEGER | Hour (0–23) |
| `MINUTE` | INTEGER | Minute |
| `SECOND` | INTEGER | Second |
| `TIME_OF_DAY` | VARCHAR(20) | Morning/Afternoon/Evening/Night |

### `FACT_MARKET_SNAPSHOT`
| Column | Type | Description |
|---|---|---|
| `SNAPSHOT_ID` | BIGINT PK | Surrogate key |
| `CRYPTO_KEY` | VARCHAR(12) FK | → DIM_CRYPTOCURRENCY |
| `DATE_KEY` | INTEGER FK | → DIM_DATE |
| `TIME_KEY` | INTEGER FK | → DIM_TIME |
| `INGESTION_TIMESTAMP` | TIMESTAMP_TZ | UTC collection time |
| `CURRENT_PRICE_USD` | FLOAT | Price in USD |
| `PRICE_HIGH_24H` | FLOAT | 24h high |
| `PRICE_LOW_24H` | FLOAT | 24h low |
| `PRICE_CHANGE_24H` | FLOAT | Absolute change |
| `PRICE_CHANGE_PCT_24H` | FLOAT | % change |
| `TOTAL_VOLUME_24H` | FLOAT | Trading volume |
| `MARKET_CAP` | FLOAT | Market capitalization |

---

## 🐳 Infrastructure

### Services (docker-compose)
| Service | Image | Port | Purpose |
|---|---|---|---|
| `minio` | minio/minio:latest | 9000, 9001 | Object storage (Data Lake) |
| `minio-setup` | python:3.11-slim | — | Auto-creates 3 buckets |
| `snowflake-setup` | python:3.11-slim | — | Auto-creates DB + tables |
| `postgres` | postgres:15 | 5432 | Airflow metadata DB |
| `airflow-init` | custom (2.8.0-py3.11) | — | DB migrate + admin user |
| `airflow-webserver` | custom (2.8.0-py3.11) | 8080 | Airflow UI |
| `airflow-scheduler` | custom (2.8.0-py3.11) | — | DAG scheduling |

### Access URLs
| Service | URL | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |

---

## ⚙️ Environment Variables (`.env`)

```env
# CoinGecko
COINGECKO_API_KEY=CG-xxxxxxxxxxxxxxxx
COINGECKO_BASE_URL=https://api.coingecko.com/api/v3

# MinIO
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin123
MINIO_SECURE=false
BRONZE_BUCKET=crypto-bronze
SILVER_BUCKET=crypto-silver
GOLD_BUCKET=crypto-gold

# Snowflake
SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=CRYPTO_DW
SNOWFLAKE_SCHEMA=CRYPTO_SCHEMA
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_ROLE=SYSADMIN
```

---

## 🔄 Airflow DAG — `crypto_pipeline_dag`

| Property | Value |
|---|---|
| DAG ID | `crypto_pipeline_dag` |
| Schedule | Daily at 06:00 UTC |
| Max Active Runs | 1 |
| Retries | 3 (exponential backoff) |
| Owner | anwar |

### Task Flow
```
ingest_bronze >> transform_silver >> build_gold_model >> load_snowflake
```

| Task | Script | What it does |
|---|---|---|
| `ingest_bronze` | step1_bronze_ingestion.py | Fetches CoinGecko API → stores raw JSON in MinIO bronze |
| `transform_silver` | step2_silver_transform.py | Reads bronze JSON → cleans with Pandas → saves Parquet to silver |
| `build_gold_model` | step3_gold_dimensional.py | Builds Star Schema from silver → saves 4 Parquet tables to gold |
| `load_snowflake` | step4_snowflake_load.py | Loads gold Parquet tables into Snowflake DWH |

---

## 🚀 How to Run

### 1. Start everything
```bash
docker compose up --build -d
```

### 2. Verify all containers are healthy
```bash
docker ps
```

### 3. Check airflow-init completed
```bash
docker logs airflow-init
# Should end with: "Admin user admin created"
```

### 4. Open Airflow UI
```
http://localhost:8080
Username: admin
Password: admin
```

### 5. Enable and trigger the DAG
- Go to DAGs list
- Toggle ON `crypto_pipeline_dag`
- Click ▶️ Trigger DAG
- Watch in Graph view

### 6. Verify data in MinIO
```
http://localhost:9001
Login: minioadmin / minioadmin123
Check: crypto-bronze, crypto-silver, crypto-gold buckets
```

---

## ❄️ Connecting Snowflake to Tableau

### Requirements to install

| What | Where to get it |
|---|---|
| **Tableau Desktop** (2021.4+) | https://www.tableau.com/products/desktop/download |
| **Snowflake ODBC Driver** | https://developers.snowflake.com/odbc/ |
| OR use Tableau's **native Snowflake connector** (built-in, no driver needed from Tableau 2020.3+) | Already in Tableau |

> ✅ **Recommended:** Use the **native connector** — no ODBC install needed if you have Tableau 2020.3+

---

### Step-by-step: Connect Tableau to Snowflake

1. Open **Tableau Desktop**
2. On the start screen click **"Connect"** → **"To a Server"** → **"Snowflake"**
3. Fill in the connection form:

| Field | Value |
|---|---|
| **Server** | `your_account_identifier.snowflakecomputing.com` |
| **Role** | `SYSADMIN` |
| **Warehouse** | `COMPUTE_WH` |
| **Database** | `CRYPTO_DW` |
| **Schema** | `CRYPTO_SCHEMA` |
| **Authentication** | Username and Password |
| **Username** | your Snowflake username |
| **Password** | your Snowflake password |

4. Click **"Sign In"**

---

### Step-by-step: Import tables and create relationships

1. After connecting, you'll see the **Data Source** tab
2. In the left panel under **Schema → CRYPTO_SCHEMA**, drag these tables to the canvas:
   - `FACT_MARKET_SNAPSHOT`
   - `DIM_CRYPTOCURRENCY`
   - `DIM_DATE`
   - `DIM_TIME`
3. Tableau will auto-detect joins — verify them:

| Join | Type | On |
|---|---|---|
| FACT ↔ DIM_CRYPTOCURRENCY | Inner | `CRYPTO_KEY = CRYPTO_KEY` |
| FACT ↔ DIM_DATE | Inner | `DATE_KEY = DATE_KEY` |
| FACT ↔ DIM_TIME | Inner | `TIME_KEY = TIME_KEY` |

4. Click **"Update Now"** to preview data

---

### Step-by-step: Set up date hierarchy

1. Go to a **Sheet**
2. In the Data pane find `FULL_DATE` from `DIM_DATE`
3. Right-click → **"Create Hierarchy"** → name it `Date Hierarchy`
4. Drag into the hierarchy in this order:
   - `YEAR`
   - `QUARTER`
   - `MONTH_NAME`
   - `WEEK_OF_YEAR`
   - `FULL_DATE`

---

### Recommended Calculated Fields in Tableau

Go to **Analysis → Create Calculated Field** and add these:

**Volume to Market Cap Ratio**
```
[TOTAL_VOLUME_24H] / [MARKET_CAP]
```

**Price Range 24h**
```
[PRICE_HIGH_24H] - [PRICE_LOW_24H]
```

**Performance Category**
```
IF [PRICE_CHANGE_PCT_24H] > 5 THEN "Strong Gain"
ELSEIF [PRICE_CHANGE_PCT_24H] > 0 THEN "Gain"
ELSEIF [PRICE_CHANGE_PCT_24H] > -5 THEN "Loss"
ELSE "Strong Loss"
END
```

---

### Recommended Dashboards to Build

| Dashboard | Charts to include |
|---|---|
| **Overview** | KPI cards (price, volume, market cap, 24h change) |
| **Price Trends** | Line chart — price over time, multi-crypto |
| **Volume Analysis** | Bar chart — top 10 by volume |
| **Performance Heatmap** | Heatmap — daily % change by crypto (red/green) |
| **Correlation** | Scatter plot — volume vs price change |
| **Crypto Profile** | Detail view — all metrics for selected crypto |

---

## 📦 Python Dependencies (`requirements.txt`)

```
requests==2.31.0
pandas==2.1.4
pyarrow==14.0.2
boto3==1.34.0
s3fs==2023.12.2
snowflake-connector-python==3.6.0
python-dotenv==1.0.0
minio==7.2.3
```

---

## 🔧 Troubleshooting

| Problem | Fix |
|---|---|
| Airflow login fails | Run: `docker exec -it airflow-webserver airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password admin` |
| MinIO buckets missing | Run: `python minIO/setup_minio.py` |
| Snowflake tables missing | Run: `python snowflake/snowflake_setup.py` |
| DAG stuck / max_active_runs | Pause DAG → `docker compose down --volumes` → `docker compose up --build -d` |
| Fernet key error | Make sure `AIRFLOW__CORE__FERNET_KEY=FB7BHkPjSfH5b9FJXTlIJVVFMCZAJlxCf6N4XCsWPLo=` is set in all Airflow services |
| Tasks queued but not running | Check `docker logs airflow-scheduler` for errors |
| Snowflake connection refused | Verify `SNOWFLAKE_ACCOUNT` format: `abc12345.us-east-1` (no `.snowflakecomputing.com`) |

---
## Dashboard:
[Dashboard](https://github.com/Anwar-saadaoui/Crypto_Dashboard.git)

*Generated for Crypto Pipeline Project — CoinGecko → MinIO → Snowflake → Tableau*
