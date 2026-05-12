"""
Ebury Data Engineering Pipeline DAG

Orchestrates three steps in order:
  1. Ingest:    load customer_transactions.csv → raw.customer_transactions
  2. Transform: run all dbt models (staging → marts → aggregations)
  3. Test:      run all dbt schema tests to validate the output

Schedule: daily. Catchup disabled — only the latest run matters.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

# ── Paths inside the container (set by docker-compose volumes) ───────────────

DBT_DIR       = "/opt/airflow/dbt"
DBT_BIN       = "/home/airflow/.local/bin/dbt"
INGEST_SCRIPT = "/opt/airflow/scripts/ingest.py"

# ── Failure callback: logs context so issues are traceable in Airflow UI ─────

def _on_failure(context: dict) -> None:
    logger.error(
        "Task failed | dag=%s | task=%s | run_id=%s | exception=%s",
        context["dag"].dag_id,
        context["task_instance"].task_id,
        context["run_id"],
        context.get("exception"),
    )


# ── Shared defaults applied to every task in the DAG ─────────────────────────

DEFAULT_ARGS = {
    "owner": "ebury",
    "retries": 2,                        # retry up to 2 times on failure
    "retry_delay": timedelta(seconds=60), # wait 60s between retries
    "email_on_failure": False,
    "email_on_retry": False,
    "on_failure_callback": _on_failure,
}

# ── DAG definition ────────────────────────────────────────────────────────────

with DAG(
    dag_id="ebury_pipeline",
    description="Ingest customer transactions CSV and transform with dbt",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,          # don't backfill historical dates on first run
    default_args=DEFAULT_ARGS,
    tags=["ebury", "ingestion", "dbt"],
) as dag:

    # ── Task 1: Ingest ────────────────────────────────────────────────────────
    # Runs ingest.py which reads the CSV in chunks and bulk-loads it into
    # raw.customer_transactions via PostgreSQL COPY.
    # The table is truncated first, making each run fully idempotent.

    ingest_raw_data = BashOperator(
        task_id="ingest_raw_data",
        bash_command=f"python {INGEST_SCRIPT}",
        doc_md="""
### Ingest raw data
Loads `customer_transactions.csv` into `raw.customer_transactions`.

- Reads in chunks of 1 000 rows to keep memory usage flat
- Uses PostgreSQL COPY for fast bulk insert
- Truncates table before loading — safe to re-run
        """,
    )

    # ── Task 2: dbt run ───────────────────────────────────────────────────────
    # Executes all dbt models in dependency order (dbt resolves the DAG
    # automatically from {{ ref() }} calls in the SQL files):
    #
    #   raw.customer_transactions
    #          │
    #          ▼
    #   staging.stg_transactions       ← clean + standardise
    #          │
    #   ┌──────┼───────────────────┐
    #   ▼      ▼                   ▼
    # dim_products  fact_transactions  data_quality_log
    #                    │
    #          ┌─────────┴──────────┐
    #          ▼                    ▼
    # agg_transactions_monthly  agg_transactions_by_customer

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"{DBT_BIN} run "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_DIR} "
            f"--target-path /tmp/dbt_target "
            f"--log-path /tmp/dbt_logs"
        ),
        doc_md="""
### dbt run
Executes all models in dependency order:

1. `staging.stg_transactions` — cleans raw data
2. `marts.dim_products` — product dimension table
3. `marts.fact_transactions` — transaction fact table with `total_amount`
4. `marts.data_quality_log` — one row per data quality issue found
5. `marts.agg_transactions_monthly` — monthly revenue aggregation
6. `marts.agg_transactions_by_customer` — per-customer spend aggregation
        """,
    )

    # ── Task 3: dbt test ──────────────────────────────────────────────────────
    # Runs all schema tests defined in the schema.yml files.
    # Fails the task (and triggers retries / callback) if any test fails.
    # Tests include:
    #   - unique + not_null on all primary keys
    #   - accepted_values on product_name
    #   - relationships (FK integrity) between fact_transactions and dim_products

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"{DBT_BIN} test "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_DIR} "
            f"--target-path /tmp/dbt_target "
            f"--log-path /tmp/dbt_logs"
        ),
        doc_md="""
### dbt test
Validates the output of every model:

- `unique` + `not_null` on primary keys
- `accepted_values` on `product_name`
- `relationships`: every `product_id` in `fact_transactions` exists in `dim_products`

A failing test means data quality is below the agreed threshold — the pipeline
stops here and the failure callback fires so the issue can be investigated.
        """,
    )

    # ── Task dependencies ─────────────────────────────────────────────────────
    # Explicit linear chain: ingest must finish before dbt runs,
    # dbt run must succeed before tests run.

    ingest_raw_data >> dbt_run >> dbt_test
