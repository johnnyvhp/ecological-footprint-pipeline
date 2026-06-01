# Data Engineering Technical Assessment

A production-style ETL pipeline ingesting 60+ years of global ecological footprint data from the Global Footprint Network API into Snowflake, supporting country-level carbon footprint analysis and trend monitoring.

---

## Repository Structure

```
data-engineering-assessment/
├── ddl/                    ← Snowflake DDL scripts
├── scripts/                ← Python pipeline code (Dagster assets)
├── data/processed/         ← local CSV storage (gitignored)
├── .env                    ← credentials (gitignored)
├── .env.example            ← template for required environment variables
├── requirements.txt        ← Python dependencies
├── run_dagster.sh          ← start Dagster
└── workspace.yaml          ← Dagster workspace config
```

---

## Setup

### 1. Prerequisites

- Python 3.12+
- `uv` package manager (`curl -LsSf https://astral.sh/uv/install.sh | sh`)
- Snowflake trial account
- Snowflake RSA keypair for authentication (see below)

### 2. Install dependencies

```bash
uv venv venv
source venv/bin/activate
uv pip install -r requirements.txt
```

### 3. Generate Snowflake RSA keypair

```bash
# Generate private key
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM \
    -out ~/.ssh/snowflake.p8 -nocrypt

# Extract public key
openssl rsa -in ~/.ssh/snowflake.p8 \
    -pubout -out ~/.ssh/snowflake.pub

# Get public key content to register in Snowflake
grep -v "PUBLIC KEY" ~/.ssh/snowflake.pub | tr -d '\n'
```

### 4. Register the public key and create a Snowflake user

Run this in your Snowflake worksheet as `ACCOUNTADMIN`:

```sql
CREATE USER IF NOT EXISTS PIPELINE_USER
    TYPE = SERVICE
    DEFAULT_ROLE = ACCOUNTADMIN
    DEFAULT_WAREHOUSE = 'COMPUTE_WH'
    RSA_PUBLIC_KEY = '<your_public_key_here>';

GRANT ROLE ACCOUNTADMIN TO USER PIPELINE_USER;
```

### 5. Configure environment variables

Copy `.env.example` to `.env` and fill in your credentials:

```bash
cp .env.example .env
```

```dotenv
API_USER=ping
API_KEY=your_api_key_here

# Storage: "local" writes to data/processed/, "s3" writes to S3 bucket
STORAGE_MODE=local
S3_BUCKET=
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
AWS_REGION=eu-west-1

# Snowflake
SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=PIPELINE_USER
SNOWFLAKE_PRIVATE_KEY_PATH=/path/to/snowflake.p8
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=DATAENG
SNOWFLAKE_SCHEMA=STAGING
SNOWFLAKE_ROLE=ACCOUNTADMIN
```

---

## Use Case 1 — Global Footprint Network Ingestion Pipeline

### Overview

Ingests carbon footprint and ecological data from the [Global Footprint Network API](https://api.footprintnetwork.org/v1) into Snowflake, supporting a dashboard showing carbon footprint evolution by country.

The pipeline is fully self-contained — running it from scratch will create the Snowflake database, schema, tables, load all data, and create the analytical view. No manual Snowflake setup required.

### Architecture

```
Global Footprint Network API
        ↓
   Extractor (Python)
        ↓
   Transformer (Python)
        ↓
   Local CSV / S3
        ↓
   Snowflake (FACT_FOOTPRINT + RECORD_TYPES)
        ↓
   VW_FACT_FOOTPRINT (analytical view)
```

Orchestrated with **Dagster**. Asset dependency graph:

```
setup_snowflake
    ├── footprint_data → snowflake_footprint_data ─┐
    └── record_types  → snowflake_record_types    ─┴→ vw_fact_footprint
```

### Project Structure

```
├── ddl/
│   ├── 01_create_database.sql
│   ├── 02_create_schema.sql
│   ├── 03_fact_footprint.sql
│   ├── 04_record_types.sql
│   └── 05_vw_fact_footprint.sql
├── scripts/
│   ├── assets.py           ← Dagster asset definitions
│   ├── config.py           ← single config import point
│   ├── extractor.py        ← API calls
│   ├── transformer.py      ← JSON to DataFrame
│   ├── loader.py           ← save to local disk or S3
│   └── snowflake_loader.py ← Snowflake DDL execution and data loading
└── data/
    └── processed/          ← local CSV storage (gitignored)
```

### How to Run

```bash
./run_dagster.sh
```

Open `http://localhost:3000`, select all assets and click **Materialize all**.

### Snowflake Schema

**`DATAENG.STAGING.FACT_FOOTPRINT`**

| Column | Type | Description |
|---|---|---|
| `YEAR` | INT | Calendar year |
| `COUNTRY_CODE` | INT | Unique country identifier |
| `COUNTRY_NAME` | VARCHAR | Full country name |
| `SHORT_NAME` | VARCHAR | Short country name |
| `ISO_A2` | VARCHAR | ISO 3166-1 Alpha-2 code |
| `RECORD` | VARCHAR | Record type code |
| `CROP_LAND` | NUMBER(38,20) | Cropland in gha |
| `GRAZING_LAND` | NUMBER(38,20) | Grazing land in gha |
| `FOREST_LAND` | NUMBER(38,20) | Forest land in gha |
| `FISHING_GROUND` | NUMBER(38,20) | Fishing grounds in gha |
| `BUILTUP_LAND` | NUMBER(38,20) | Built-up land in gha |
| `CARBON` | NUMBER(38,20) | Carbon footprint in gha |
| `VALUE` | NUMBER(38,20) | Total value for this record type |
| `SCORE` | VARCHAR | Data quality score |

**`DATAENG.STAGING.RECORD_TYPES`**

| Column | Type | Description |
|---|---|---|
| `CODE` | VARCHAR | Short abbreviation |
| `RECORD` | VARCHAR | Record type identifier |
| `NAME` | VARCHAR | Human readable name |
| `NOTE` | VARCHAR | Full description |

**`DATAENG.STAGING.VW_FACT_FOOTPRINT`** — analytical view joining `FACT_FOOTPRINT` with `RECORD_TYPES`, filtered to 2010–2024.

### Key Technical Decisions

**ETL over ELT** — transformation happens in Python before data reaches Snowflake, following a strict Extract → Transform → Load order.

**Full historical ingestion** — all available years (1961–2024) are ingested. The 2010 filter is applied at the view layer, not the ingestion layer, to avoid a pipeline rebuild for future scope changes.

**Precision with `NUMBER(38,20)`** — measurement columns use Snowflake's maximum precision rather than `FLOAT`. Values are parsed as strings in the extractor and loaded via `PUT` + `COPY INTO`, preserving exact decimal representation without Python float conversion.

**Memory efficiency** — the pipeline processes one year at a time, holding only ~4,400 rows in memory at any point. This mirrors the production Lambda pattern where memory is constrained.

**Storage abstraction** — `STORAGE_MODE` in `.env` switches between local disk and S3 with no code changes.

