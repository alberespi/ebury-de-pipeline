# Ebury Data Engineering Pipeline

A fully containerised data pipeline built with **Airflow**, **dbt**, and **PostgreSQL**, deployable with a single command.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        Docker Compose                           │
│                                                                 │
│  ┌──────────────┐     ┌──────────────┐     ┌────────────────┐  │
│  │   Airflow    │────▶│   Scripts    │────▶│  PostgreSQL    │  │
│  │  (DAG)       │     │  (ingest.py) │     │  raw schema    │  │
│  └──────┬───────┘     └──────────────┘     └───────┬────────┘  │
│         │                                          │            │
│         │              ┌──────────────┐            │            │
│         └─────────────▶│     dbt      │────────────▶            │
│                        │  (transform) │     ┌────────────────┐  │
│                        └──────────────┘     │  PostgreSQL    │  │
│                                             │  marts schema  │  │
│                                             └────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

### Data Flow

```
customer_transactions.csv
        │
        ▼
[1. Ingestion] ── ingest.py ──▶ raw.customer_transactions (PostgreSQL)
        │
        ▼
[2. Staging]   ── dbt ────────▶ staging.stg_transactions (view)
                                  • Strip T-prefix from transaction_id
                                  • Normalise dates: DD-MM-YYYY → YYYY-MM-DD
                                  • Strip P-prefix from product_id
                                  • Cast float strings to integer (501.0 → 501)
                                  • Replace text values with NULL ("Two Hundred", "Fifteen")
                                  • Add _flag_* boolean columns for each issue found
        │
        ▼
[3. Marts]     ── dbt ────────▶ marts.dim_products
                                marts.fact_transactions
                                marts.data_quality_log
        │
        ▼
[4. Aggregations] ── dbt ─────▶ marts.agg_transactions_monthly
                                marts.agg_transactions_by_customer
```

---

## Project Structure

```
ebury-de-pipeline/
├── docker-compose.yml              # Orchestrates all services
├── Dockerfile                      # Extends Airflow image with dbt + pandas
├── requirements.txt                # Python dependencies installed in the image
├── .env.example                    # Environment variable template
├── README.md
│
├── dags/
│   └── ebury_pipeline_dag.py       # Airflow DAG: ingest → dbt run → dbt test
│
├── dbt/
│   ├── dbt_project.yml             # dbt project config
│   ├── profiles.yml                # dbt connection to PostgreSQL (reads from env vars)
│   ├── macros/
│   │   └── generate_schema_name.sql  # Ensures exact schema names (staging, marts)
│   └── models/
│       ├── staging/
│       │   ├── schema.yml          # Source definition + column tests
│       │   └── stg_transactions.sql
│       ├── marts/
│       │   ├── schema.yml          # Model tests (unique, not_null, relationships)
│       │   ├── dim_products.sql
│       │   ├── fact_transactions.sql
│       │   └── data_quality_log.sql
│       └── aggregations/
│           ├── agg_transactions_monthly.sql
│           └── agg_transactions_by_customer.sql
│
├── scripts/
│   ├── ingest.py                   # Loads CSV into PostgreSQL (raw schema)
│   └── init_db.sql                 # Creates schemas and airflow_db on first start
│
└── data/
    └── customer_transactions.csv
```

---

## Quick Start

### Prerequisites
- [Docker](https://docs.docker.com/get-docker/) and Docker Compose v2

### Run the pipeline

```bash
# 1. Clone the repository
git clone https://github.com/alberespi/ebury-de-pipeline.git
cd ebury-de-pipeline

# 2. Set up environment variables
cp .env.example .env
# Edit .env and set AIRFLOW_FERNET_KEY (see note below)

# 3. Build the image and start all services (first run)
docker compose up --build -d

# 4. Open the Airflow UI in your browser
# http://localhost:8080  |  user: airflow  |  password: airflow

# 5. Enable and trigger the DAG: ebury_pipeline
```

> **Generating a Fernet key** (required for Airflow):
> ```bash
> python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
> ```
> Paste the output as `AIRFLOW_FERNET_KEY` in your `.env` file.

> **Subsequent runs** (image already built):
> ```bash
> docker compose up -d
> ```

### What happens when the DAG runs

1. **`ingest_raw_data`** — reads `customer_transactions.csv` in chunks of 1 000 rows and bulk-loads it into `raw.customer_transactions` via PostgreSQL COPY
2. **`dbt_run`** — executes all models in dependency order: staging → marts → aggregations
3. **`dbt_test`** — validates the output with schema tests (unique, not_null, referential integrity)

---

## Data Model

### `staging.stg_transactions` *(view)*
Cleaned and standardised version of the raw CSV. All type coercions, date normalisations and text replacements happen here. Carries `_flag_*` boolean columns for each data quality issue found.

### `marts.dim_products`
Dimension table — one row per unique product.

| Column | Type | Description |
|---|---|---|
| product_id | integer | Unique product identifier |
| product_name | varchar | Name of the product |

### `marts.fact_transactions`
Fact table — one row per transaction with clean types and a derived metric.

| Column | Type | Description |
|---|---|---|
| transaction_id | integer | Unique transaction identifier |
| customer_id | integer | Customer who made the purchase (nullable) |
| transaction_date | date | Date of the transaction |
| product_id | integer | FK → dim_products |
| quantity | integer | Units sold (nullable) |
| price | numeric | Unit price (nullable if unparseable) |
| tax | numeric | Tax applied (nullable if unparseable) |
| total_amount | numeric | Derived: (price × quantity) + tax |

### `marts.data_quality_log`
One row per data quality issue detected in the raw data. Useful for monitoring and source-system feedback.

| Column | Description |
|---|---|
| transaction_id | The affected transaction |
| issue_type | Machine-readable issue code (e.g. `invalid_price`) |
| description | Human-readable explanation |
| _loaded_at | When the raw row was ingested |

### `marts.agg_transactions_monthly`
Monthly aggregation: total transactions, unique customers, units sold, revenue, average order value.

### `marts.agg_transactions_by_customer`
Per-customer aggregation: total spend, transaction count, average order value, first and last transaction date.

---

## Data Quality

The raw dataset contains several intentional data quality issues. The strategy is to detect and flag issues in the staging layer rather than silently dropping or imputing rows.

| Issue | Field | Strategy |
|---|---|---|
| Prefix `T` in IDs (e.g. `T1010`) | `transaction_id` | Strip prefix, cast to integer |
| Float strings (e.g. `501.0`) | `customer_id`, `quantity` | Cast via FLOAT → INTEGER |
| Missing values | `customer_id`, `quantity` | Keep as NULL, flag in log |
| Mixed date formats (`DD-MM-YYYY`) | `transaction_date` | Detect with regex, normalise to ISO 8601 |
| Prefix `P` in IDs (e.g. `P100`) | `product_id` | Strip prefix, cast to integer |
| Non-numeric text (`"Two Hundred"`) | `price` | Set to NULL, flagged in data_quality_log |
| Non-numeric text (`"Fifteen"`) | `tax` | Set to NULL, flagged in data_quality_log |

dbt tests enforce correctness on the output:
- `unique` + `not_null` on all primary keys
- `accepted_values` on `product_name`
- `relationships` (FK integrity) between `fact_transactions` and `dim_products`

---

## Technology Stack

| Tool | Version | Role |
|---|---|---|
| Apache Airflow | 2.8.0 | Pipeline orchestration |
| dbt-core | 1.7.4 | Data transformation |
| dbt-postgres | 1.7.4 | dbt PostgreSQL adapter |
| PostgreSQL | 15 | Data storage |
| pandas | 1.5.3 | CSV ingestion (Python 3.8 compatible) |
| Docker Compose | v2 | Container orchestration |

---

## Design Decisions

**Why a staging layer?**
The staging model is the single place where all raw data cleaning happens. Dimension and fact models downstream always receive clean, typed data — making them easier to read, test, and maintain independently.

**Why keep NULLs instead of imputing?**
For a financial dataset, inventing values (e.g. replacing a missing price with an average) could produce incorrect revenue figures. It is safer to flag and exclude those rows, allowing a human to investigate and correct the source data.

**Why chunked ingestion with COPY?**
The ingestion script reads the CSV in batches of 1 000 rows and uses PostgreSQL COPY for bulk loading. This keeps memory usage flat regardless of file size and is significantly faster than row-by-row INSERT statements.

**Why a separate `data_quality_log` table?**
Rather than silently dropping bad rows, every issue is recorded with its transaction ID, issue type and description. This makes the pipeline auditable and gives the source-system team actionable feedback on what needs fixing upstream.
