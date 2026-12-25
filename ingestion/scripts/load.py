from reader.pg_pull import PgPull
import sys
from reader.schema import RAW_SCHEMAS
from google.cloud import bigquery
import os
from dotenv import load_dotenv

load_dotenv()

def load_table(table_name: str) -> None:
    project_id = os.getenv('GCP_PROJECT_ID', '')
    dataset_id = os.getenv('DATASET_ID', '')
    if not project_id or not dataset_id:
        raise ValueError("GCP_PROJECT_ID and DATASET_ID must be set in your .env file.")
    table_id = f"{project_id}.{dataset_id}.{table_name}"

    bq_client = bigquery.Client(project=project_id)
    pg = PgPull()

    try:
        # Check the column mismatch
        pg_cols = set(pg.get_column_name(table_name=table_name))
        expected_cols = {field.name for field in RAW_SCHEMAS[table_name]}
        missing_cols = expected_cols - pg_cols
        extra_cols = pg_cols - expected_cols

        if missing_cols or extra_cols:
            raise ValueError(
                f"Column mismatch for {table_name} | Missing in Postgres: {missing_cols} | Extra in Postgres: {extra_cols}"
            )
        # Fetch the table from postgres
        pg_count = pg.get_row_count(table_name=table_name)
        chunks = pg.stream_table_chunks(table_name=table_name)
        records = []
        for chunk in chunks:
            records.extend(chunk)

        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=RAW_SCHEMAS[table_name]
        )
        print(f"Loading {len(records)} rows into {table_name}...")

        load_job = bq_client.load_table_from_json(
            json_rows=records,
            destination=table_id,
            job_config=job_config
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


def main() -> None:
    failed_dict: dict[str, str] = {}
    succeeded_tables: list[str] = []

    for table_name in RAW_SCHEMAS:
        try:
            load_table(table_name=table_name)
            succeeded_tables.append(table_name)
        except Exception as e:
            # Record the error message instead of crashing the whole loop
            failed_dict[table_name] = str(e)
            print(f"FAIL: {table_name} -> {e}")

    # Summary after trying all tables
    print("\n--- Load Summary ---")
    print(f"Succeeded ({len(succeeded_tables)}): {succeeded_tables}")
    print(f"Failed ({len(failed_dict)}): {list(failed_dict.keys())}")

    # Exit non-zero so schedulers (Airflow, GitHub Actions) know the run wasn't 100% clean
    if failed_dict:
        sys.exit(1)

if __name__ == '__main__':
    main()