from google.cloud import bigquery
import pandas as pd
from reader.pg_pull import PgPull
import os
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "")


def test_customers_stream():
    pg = PgPull(schema="raw")
    try:
        expected_count = pg.get_row_count("product_category_name_translation")
        streamed_count = 0
        chunk_count = 0

        for df_chunk in pg.stream_table_chunks("product_category_name_translation", chunk=1000):
            streamed_count += len(df_chunk)
            chunk_count += 1

        print(f"Chunks read: {chunk_count}")
        print(f"Expected rows (Postgres): {expected_count}")
        print(f"Streamed rows (Python):   {streamed_count}")

        assert streamed_count == expected_count, (
            f"Row mismatch! Expected {expected_count}, got {streamed_count}"
        )
        print("PASS: Streamed row count matches Postgres!")
    finally:
        pg.close()


if __name__ == "__main__":
    test_customers_stream()
