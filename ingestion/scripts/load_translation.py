import os
from google.cloud import bigquery
from reader.pg_pull import PgPull
from dotenv import load_dotenv
from reader.schema import RAW_SCHEMAS

load_dotenv()

def load_category_translation():
    project_id = os.getenv('GCP_PROJECT_ID', '')
    if not project_id:
        raise ValueError("GCP_PROJECT_ID must be set in your .env file.")
    dataset_id = "olist_raw"
    table_name = "product_category_name_translation"
    table_id = f"{project_id}.{dataset_id}.{table_name}"

    pg = PgPull()
    bq_client = bigquery.Client(project=project_id)

    try:
        pg_count = pg.get_row_count(table_name=table_name)
        print(f"Postgres row count for {table_name}: {pg_count}")

        chunks = list(pg.stream_table_chunks(table_name=table_name, chunk=1000))
        if len(chunks) != 1:
            raise ValueError(f"Expected 1 chunk for {table_name}, got {len(chunks)}")
        records = chunks[0]

        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=RAW_SCHEMAS[table_name],
        )

        print(f"Loading {len(records)} rows into {table_name}...")

        load_job = bq_client.load_table_from_json(
            json_rows=records,
            destination=table_id,
            job_config=job_config,
        )

        load_job.result()

        count_query = f'SELECT COUNT(*) AS total FROM `{table_id}`'
        bq_count = list(bq_client.query(count_query).result())[0]["total"]
        print(f"BigQuery row count for {table_name}: {bq_count}")

        if bq_count != pg_count:
            raise RuntimeError(
                f"Row count mismatch! Postgres has {pg_count}, BigQuery has {bq_count}."
            )
        print(f"PASS: Loaded and verified {bq_count} rows in {table_name}.")


    finally:
        pg.close()

if __name__ == "__main__":
    load_category_translation()