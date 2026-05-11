"""
Ingestion script: loads customer_transactions.csv into raw.customer_transactions.

Design decisions:
- All columns loaded as TEXT: the raw layer preserves data exactly as received.
  Type casting and cleaning happen downstream in dbt, not here.
- Chunked reads: pandas reads the CSV in batches so large files never load
  fully into memory.
- PostgreSQL COPY: far faster than row-by-row INSERTs for bulk loads.
- Truncate + reload: simple and idempotent for this dataset size.
  For larger volumes, an incremental/upsert strategy would be preferred.
"""

import io
import logging
import os
import sys

import pandas as pd
import psycopg2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

CHUNK_SIZE = 1_000

# Column order must match the CSV header exactly
CSV_COLUMNS = [
    "transaction_id",
    "customer_id",
    "transaction_date",
    "product_id",
    "product_name",
    "quantity",
    "price",
    "tax",
]

# DDL for the raw table — everything is TEXT to preserve the source data as-is
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.customer_transactions (
    transaction_id   TEXT,
    customer_id      TEXT,
    transaction_date TEXT,
    product_id       TEXT,
    product_name     TEXT,
    quantity         TEXT,
    price            TEXT,
    tax              TEXT,
    _loaded_at       TIMESTAMPTZ DEFAULT NOW()
);
"""


def get_connection() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=os.environ["EBURY_DB_HOST"],
        port=int(os.environ.get("EBURY_DB_PORT", 5432)),
        user=os.environ["EBURY_DB_USER"],
        password=os.environ["EBURY_DB_PASSWORD"],
        dbname=os.environ["EBURY_DB_NAME"],
    )


def create_raw_table(cur: psycopg2.extensions.cursor) -> None:
    cur.execute(CREATE_TABLE_SQL)
    logger.info("raw.customer_transactions table ready")


def truncate_raw_table(cur: psycopg2.extensions.cursor) -> None:
    cur.execute("TRUNCATE TABLE raw.customer_transactions")
    logger.info("Table truncated — ready for fresh load")


def copy_chunk(cur: psycopg2.extensions.cursor, chunk: pd.DataFrame) -> None:
    """Write a DataFrame chunk to PostgreSQL using COPY for bulk efficiency."""
    buffer = io.StringIO()
    chunk[CSV_COLUMNS].to_csv(
        buffer,
        index=False,
        header=False,
        sep="\t",
        na_rep="",   # pandas NaN → empty string → NULL via COPY NULL option
    )
    buffer.seek(0)

    cols = ", ".join(CSV_COLUMNS)
    cur.copy_expert(
        f"COPY raw.customer_transactions ({cols}) FROM STDIN "
        "WITH (FORMAT CSV, DELIMITER '\t', NULL '')",
        buffer,
    )


def main() -> None:
    csv_path = os.environ.get(
        "CSV_PATH", "/opt/airflow/data/customer_transactions.csv"
    )
    logger.info(f"Ingestion starting | source={csv_path}")

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            create_raw_table(cur)
            truncate_raw_table(cur)

            total_rows = 0
            for chunk_num, chunk in enumerate(
                pd.read_csv(csv_path, chunksize=CHUNK_SIZE, dtype=str), start=1
            ):
                copy_chunk(cur, chunk)
                total_rows += len(chunk)
                logger.info(
                    f"Chunk {chunk_num} loaded | rows={len(chunk)} | cumulative={total_rows}"
                )

        conn.commit()
        logger.info(f"Ingestion complete | total_rows={total_rows}")

    except Exception:
        conn.rollback()
        logger.exception("Ingestion failed — transaction rolled back")
        sys.exit(1)

    finally:
        conn.close()


if __name__ == "__main__":
    main()
