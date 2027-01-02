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

## dbt test cases
- **Consequence:** The all important columns unique and not null test are completed with PASS sign.

## `order_reviews` distinct checks
- **Consequence:** There are total 99224 no of rows in `order_reviews` table but there are 98673 distinct order_id presents. Which means some order_ids have multiple reviews.

## `stg_orders` Transformation Decisions
- **Grain & Row Count:** Built `stg_orders` at the grain of **1 row per `order_id`** (`99,441` rows matching raw `orders`), passing both `unique` and `not_null` tests on `order_id`.
- **Timestamp vs. Date Types (Midnight Check):** Checked all 5 raw date/time string columns for non-midnight timestamps (`NOT ENDS_WITH(..., '00:00:00')`). `order_estimated_delivery_date` had **0** non-midnight rows (100% end in `00:00:00`), proving `DATE` loses zero precision; the other 4 columns (`order_purchase_timestamp`, `order_approved_at`, `order_delivered_carrier_date`, `order_delivered_customer_date`) contain real clock times (`99,440`, `99,281`, `97,657`, and `96,476` non-midnight rows) and were cast to `DATETIME`.
- **Two-Step `DATE` Conversion (Bad-Cast Check):** Direct `SAFE_CAST(order_estimated_delivery_date AS DATE)` initially failed on all `99,441` rows (returning `NULL`) because the raw string included a `00:00:00` time portion. Fixed by parsing as `DATETIME` first and wrapping with `DATE(SAFE_CAST(... AS DATETIME))`, reducing bad casts to **0** across all 5 columns.
- **Text & Key Normalization:** Cleaned `order_id`, `customer_id`, and `order_status` with `NULLIF(TRIM(LOWER(col)), '')` so empty strings become true `NULL`s and casing/whitespace stays consistent for downstream joins.

## Join Key & Text Normalization Rule
- **Join Keys (`order_id`, `customer_id`, `customer_unique_id`, `product_id`, `seller_id`):** Always cleaned with `NULLIF(TRIM(LOWER(col)), '')` across every staging model so whitespace, empty strings, or casing differences never silently break downstream joins.
- **Descriptive Strings & Codes:** Cleaned with `NULLIF(TRIM(col), '')` plus domain-appropriate casing (`INITCAP` for city names, `UPPER` for 2-letter state codes, untouched for numeric-like string codes such as ZIP prefixes).

## `stg_customers` Transformation Decisions
- **Grain & Row Count:** Built `stg_customers` at the grain of **1 row per `customer_id`** (`99,441` rows matching raw `customers`), passing `unique` and `not_null` on `customer_id`, `not_null` on `customer_unique_id`, and `relationships` from `stg_orders.customer_id`.
- **ZIP Code Prefix Preservation:** Checked `COUNTIF(LENGTH(TRIM(customer_zip_code_prefix)) != 5)` in raw `customers` and found **0** rows with missing digits; kept `customer_zip_code_prefix` as `STRING` via `NULLIF(TRIM(customer_zip_code_prefix), '')` so leading zeros (e.g., `'01310'`) are never stripped.
- **State Code Validation:** Verified `27` distinct `customer_state` values (`UPPER(TRIM(...))`) matching Brazil's 26 states plus `DF`, and locked them into `_staging.yml` via an `accepted_values` test.
