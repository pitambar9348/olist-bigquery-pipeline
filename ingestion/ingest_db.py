import io
import os
import time
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, inspect, text
from pathlib import Path

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "")
SCHEMA = "raw"
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "csvs"

engine = create_engine(DATABASE_URL)


def ingest_db(csv_name: str, table_name: str) -> tuple[int, int]:
    start_time = time.time()
    file_path = DATA_DIR / csv_name

    df = pd.read_csv(file_path, dtype=str)
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    csv_row_count = len(df)

    target = f"{SCHEMA}.{table_name}" if SCHEMA else table_name

    with engine.begin() as con:
        if SCHEMA:
            con.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))

        if inspect(con).has_table(table_name=table_name, schema=SCHEMA):
            con.execute(text(f"TRUNCATE TABLE {target}"))
        else:
            # Create the empty table structure first (0 rows)
            df.head(0).to_sql(
                name=table_name,
                con=con,
                schema=SCHEMA,
                if_exists="append",
                index=False,
            )

        # Stream the DataFrame in-memory as CSV using Postgres's COPY ... FROM STDIN
        # protocol via psycopg2's copy_expert (unlike psql's client-side \copy, this
        # sends the stream directly from Python to the server). It bypasses SQL
        # statement parsing and planning, making 1.5M+ row loads orders of magnitude
        # faster than df.to_sql()'s row-by-row/batch INSERT statements.
        buffer = io.StringIO()
        df.to_csv(buffer, index=False, header=False)
        buffer.seek(0)

        raw_conn = con.connection.driver_connection
        with raw_conn.cursor() as cursor:
            cols = ", ".join(df.columns)
            # Postgres native copy command \copy
            cursor.copy_expert(
                f"COPY {target} ({cols}) FROM STDIN WITH (FORMAT CSV, NULL '')",
                buffer,
            )
        db_row_count = con.execute(text(f"select count(*) from {target}")).scalar_one()

        if db_row_count != csv_row_count:
            raise ValueError(
                f"Row count mismatch for {target}: CSV had {csv_row_count:,}, DB has {db_row_count:,}"
            )

    elapsed = time.time() - start_time
    print(f"[OK] {target:<38} | CSV: {csv_row_count:>9,} | DB: {db_row_count:>9,} | {elapsed:.2f}s")
    return csv_row_count, db_row_count


def main():
    table_map = {
        "olist_customers_dataset.csv": "customers",
        "olist_geolocation_dataset.csv": "geolocation",
        "olist_order_items_dataset.csv": "order_items",
        "olist_order_payments_dataset.csv": "order_payments",
        "olist_order_reviews_dataset.csv": "order_reviews",
        "olist_orders_dataset.csv": "orders",
        "olist_products_dataset.csv": "products",
        "olist_sellers_dataset.csv": "sellers",
        "product_category_name_translation.csv": "product_category_name_translation",
    }

    total_start = time.time()
    for csv_file, table in table_map.items():
        ingest_db(csv_name=csv_file, table_name=table)

    print(f"\nAll 9 tables ingested in {time.time() - total_start:.2f}s!")


if __name__ == "__main__":
    main()
