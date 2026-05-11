# Ebury Data Engineering Pipeline

A fully containerised data pipeline built with **Airflow**, **dbt**, and **PostgreSQL**, deployable with a single `docker-compose up`.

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
[2. Staging]   ── dbt ────────▶ staging.stg_transactions
                                  • Fix transaction_id prefix (T1010 → 1010)
                                  • Standardise dates (DD-MM-YYYY → YYYY-MM-DD)
                                  • Fix product_id prefix (P100 → 100)
                                  • Cast customer_id float → integer
                                  • Handle text values ("Two Hundred", "Fifteen")
        │
        ▼
[3. Marts]     ── dbt ────────▶ marts.dim_products
                               marts.fact_transactions
        │
        ▼
[4. Aggregations] ── dbt ─────▶ marts.agg_transactions_monthly
                               marts.agg_transactions_by_customer
```

---

## Project Structure

```
ebury-de-pipeline/
├── docker-compose.yml            # Orchestrates all services
├── .env.example                  # Environment variable template
├── README.md
│
├── dags/
│   └── ebury_pipeline_dag.py     # Airflow DAG: ingest → dbt
│
├── dbt/
│   ├── dbt_project.yml           # dbt project config
│   ├── profiles.yml              # dbt connection to PostgreSQL
│   └── models/
│       ├── staging/
│       │   ├── schema.yml        # Column tests (not_null, unique…)
│       │   └── stg_transactions.sql
│       ├── marts/
│       │   ├── schema.yml
│       │   ├── dim_products.sql
│       │   └── fact_transactions.sql
│       └── aggregations/
│           ├── agg_transactions_monthly.sql
│           └── agg_transactions_by_customer.sql
│
├── scripts/
│   └── ingest.py                 # Loads CSV into PostgreSQL (raw schema)
│
└── data/
    └── customer_transactions.csv
```

---

## Quick Start

### Prerequisites
- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)

### Run the pipeline

```bash
# 1. Clone the repository
git clone <repo-url>
cd ebury-de-pipeline

# 2. Set up environment variables
cp .env.example .env

# 3. Start all services
docker-compose up -d

# 4. Open Airflow UI and trigger the DAG
open http://localhost:8080
# user: airflow / password: airflow

# 5. Trigger the DAG: ebury_pipeline
```

The DAG will automatically:
1. Load `customer_transactions.csv` into PostgreSQL (raw schema)
2. Run dbt staging model to clean and standardise the data
3. Build the dimension and fact tables
4. Build the aggregation models

---

## Data Model

### `staging.stg_transactions`
Cleaned and standardised version of the raw CSV. All type issues, date formats, and text values are resolved here.

### `marts.dim_products`
Dimension table with one row per product, containing product metadata.

| Column | Type | Description |
|---|---|---|
| product_id | integer | Unique product identifier |
| product_name | varchar | Name of the product |

### `marts.fact_transactions`
Fact table with one row per valid transaction.

| Column | Type | Description |
|---|---|---|
| transaction_id | integer | Unique transaction identifier |
| customer_id | integer | Customer who made the purchase |
| transaction_date | date | Date of the transaction |
| product_id | integer | FK to dim_products |
| quantity | integer | Units sold |
| price | numeric | Unit price |
| tax | numeric | Tax applied |
| total_amount | numeric | Derived: (price * quantity) + tax |

### `marts.agg_transactions_monthly`
Monthly aggregation of transaction volume and revenue.

### `marts.agg_transactions_by_customer`
Per-customer aggregation: total spend, number of transactions, average order value.

---

## Data Quality

The raw dataset contains several intentional data quality issues. The approach taken is:

| Issue | Field | Strategy |
|---|---|---|
| Prefix `T` in IDs | `transaction_id` | Strip prefix, cast to integer |
| Float IDs | `customer_id` | Cast to integer (501.0 → 501) |
| Null customer IDs | `customer_id` | Keep as NULL, flag in logs |
| Mixed date formats | `transaction_date` | Detect and normalise to ISO 8601 |
| Prefix `P` in IDs | `product_id` | Strip prefix, cast to integer |
| Null quantities | `quantity` | Keep as NULL, excluded from aggregations |
| Text prices (`"Two Hundred"`) | `price` | Set to NULL, flagged |
| Text tax (`"Fifteen"`) | `tax` | Set to NULL, flagged |

A `data_quality_log` table tracks all flagged records with the issue type and original value.

dbt tests enforce:
- `not_null` on primary keys
- `unique` on `transaction_id`
- `accepted_values` on `product_name`
- Referential integrity between fact and dimension tables

---

## Technology Stack

| Tool | Version | Role |
|---|---|---|
| Apache Airflow | 2.8 | Pipeline orchestration |
| dbt-core | 1.7 | Data transformation |
| dbt-postgres | 1.7 | dbt PostgreSQL adapter |
| PostgreSQL | 15 | Data storage |
| Docker Compose | v2 | Container orchestration |

---

## Design Decisions

**Why a staging layer?** The staging model acts as the single place where all raw data cleaning happens. This means the dimension and fact models downstream always receive clean, typed data — making them easier to read and test independently.

**Why keep NULLs instead of imputing?** For a financial dataset, inventing values (e.g. replacing a missing price with an average) could lead to incorrect reporting. It is safer to flag and exclude those rows, allowing a human to investigate and correct the source data.

**Why chunked ingestion?** The ingestion script loads the CSV in chunks rather than all at once. This makes the approach scalable to larger files without excessive memory usage.
