### 1. Bulk Ingestion via `COPY ... FROM STDIN`
- **Context:** Loading ~1.55M rows across 9 CSVs with `df.to_sql()` generated individual `INSERT` batches that took several minutes to run.
- **Decision:** Switched to streaming an in-memory CSV buffer using PostgreSQL's `COPY ... FROM STDIN` protocol via `psycopg2`'s `copy_expert`.
- **Consequence:** Bypasses SQL statement parsing and query planning, dropping full-dataset ingestion time to 7.55 seconds.
- **Trade-off:** Ties the ingestion script specifically to PostgreSQL's `psycopg2` driver rather than remaining database-agnostic.

### 2. Store All Raw Columns as `TEXT` (`dtype=str`)
- **Context:** `pandas.read_csv()` infers numeric types by default, turning 5-digit Brazilian ZIP prefixes (like `01310`) into integers and stripping leading zeros.
- **Decision:** Pass `dtype=str` when reading CSVs so every column in the `raw` schema is created and stored as `TEXT`.
- **Consequence:** Preserves source values verbatim in the raw layer without silent data corruption.
- **Trade-off:** Type casting and schema validation are deferred to downstream dbt staging models.

### 3. Map Empty CSV Fields to SQL `NULL` (`NULL ''`)
- **Context:** Sparse text fields such as `review_comment_title` and `review_comment_message` contain blank values in the source CSVs.
- **Decision:** Configured `COPY ... WITH (FORMAT CSV, NULL '')` so empty strings in CSV fields load as `NULL` in PostgreSQL.
- **Consequence:** Standardizes missing values across all raw tables and avoids mixing `NULL` and empty strings (`''`) in downstream analytics.
- **Trade-off:** Cannot distinguish between an explicitly empty string and a missing field in the raw layer.

### 4. Rebuild Tables via `CREATE OR REPLACE TABLE ... AS SELECT`
- **Context:** Running an INSERT statement in the BigQuery sandbox was rejected because DML operations require an active billing account.
- **Decision:** Replaced INSERT and MERGE statements with full table rebuilds using `CREATE OR REPLACE TABLE ... AS SELECT`, since the sandbox allows DDL and `SELECT`.
- **Consequence:** Allows creating and updating tables in the BigQuery sandbox without linking a billing account.
- **Trade-off:** Full table replacement prevents incremental updates. *(Update: Load jobs from Python work in the sandbox, verified with the 71-row `product_category_name_translation` table.)*

### 5. Install `google-cloud-bigquery-storage` and Set `pandas` to 2.3.3
- **Context:** The first run of `bq_check.py` warned that the BigQuery Storage module was missing (falling back to the slower REST endpoint), and a VS Code notebook run threw `AttributeError: module 'pandas' has no attribute 'core'`.
- **Decision:** Installed `google-cloud-bigquery-storage` 2.44.0 and set `pandas` to 2.3.3 in the virtual environment.
- **Consequence:** Eliminated the storage warning and verified that `bq_check.py` runs cleanly in the terminal.
- **Trade-off:** Unsure why the `pandas` error occurred or whether the 2.3.3 pin is actually required since both changes were made at once; to check later, test the newest pandas with the same packages in a throwaway virtual environment against `bq_check.py` and remove the pin if it works.

### 6. Define Explicit `STRING` Schemas for Raw BigQuery Load Jobs
- **Context:** Relying on `autodetect=True` during BigQuery load jobs can misinfer types (e.g., stripping leading zeros from ZIP prefixes or failing across chunks with sparse nulls).
- **Decision:** Explicitly pass `schema=[bigquery.SchemaField(..., "STRING")]` to `LoadJobConfig` instead of using `autodetect`, matching the Postgres raw layer convention.
- **Consequence:** Guarantees every column in `olist_raw` lands as `STRING` with zero type drift across runs.
- **Trade-off:** Requires defining explicit `SchemaField` lists for each of the 9 Olist tables in Python before loading.

### 7. Buffer Full Tables in Memory for Single-Job JSON Loads (`geolocation` Benchmark)
- **Context:** Streaming 1,000,163 rows from `raw.geolocation` (~60 MB CSV on disk) into a single Python `list[dict]` and serializing it for `load_table_from_json()` was predicted to peak around ~200 MB, raising the risk of memory spikes or slow uploads.
- **Decision:** Flattened yielded chunks via `list.extend()` into one runtime list per table so each table loads in a single `WRITE_TRUNCATE` BigQuery job rather than firing 1,000+ separate load jobs.
- **Consequence:** Verified on `geolocation` (1,000,163 rows) with an actual peak working set of ~1.04 GB (1,062 MB)—roughly 17× the raw CSV size due to Python dict overhead and JSON string serialization—completing cleanly on the local machine without crashing.
- **Trade-off:** Trades higher peak RAM and slower single-threaded JSON upload latency on million-row tables for simpler single-job `WRITE_TRUNCATE` idempotency; tables significantly larger than ~1M rows would require multi-chunk `WRITE_APPEND` batching or file-based staging.

### 8. Isolate Per-Table Failures and Exit Non-Zero on Partial Failure
- **Context:** Loading all 9 Olist tables in a single sequential loop means an error on one table (such as a schema mismatch or row-count discrepancy) would abort the entire script if left unhandled, leaving healthy tables unloaded.
- **Decision:** Wrapped `load_table()` inside a `try / except Exception as e` block in `main()` to log failed table names and error messages into a dictionary while continuing the remaining tables, then called `sys.exit(1)` after the loop if any table failed.
- **Consequence:** Healthy tables finish loading independently during a partial outage, while external schedulers (such as GitHub Actions or Airflow) still receive a non-zero exit code so downstream `dbt` models do not run on incomplete data.
- **Trade-off:** Requires reviewing the end-of-run failure summary or scheduler logs to identify which specific tables failed and re-run them.

## Backlog / Future Checks
- **Benchmark DataFrame vs. JSON Load on `geolocation`:** Compare loading the DataFrame directly (`load_table_from_dataframe` with `SourceFormat.CSV` or an unblocked `pyarrow` environment) against the current `list[dict]` / `load_table_from_json` path on the 1,000,163-row `geolocation` table, measuring peak memory and runtime—expecting lower memory usage by avoiding 1M Python dictionary allocations.
- **Retry the failed table:** Add retry (with a wait) for transient network errors only, not for column or row-count mismatches. Needed before scheduling.