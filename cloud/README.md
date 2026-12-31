# Cloud Serving Package · Offline BigQuery Preparation (`P2`)

> **Execution scope:** Offline preparation is complete. Live BigQuery execution status is **NOT_RUN** unless explicitly authorized with isolated credentials, target dataset, and spend cap.

This package demonstrates how verified local DuckDB marts export deterministically to Google BigQuery Standard SQL without adding cloud SDK dependencies to `pyproject.toml`, without storing credentials, and without running dbt remotely.

## 1. Local Offline Export Command (Zero Network Calls)

```powershell
uv run --locked --offline travel-dwh verify --dataset golden
uv run --locked --offline travel-dwh export --dataset golden --target bigquery
```

Exports land under `var/datasets/<dataset_id>/exports/bigquery/<release_id>/` (and `latest/`):
- `mart_booking_cohort_daily.parquet`
- `mart_cashflow_daily.parquet`
- `mart_payment_daily.parquet`
- `mart_flight_daily.parquet`
- `fact_payments_partition_example.parquet` (synthetic keys only; zero personal data)
- `export_manifest.json` (release ID, cutoff UTC, business digest, table SHA-256 digests, row counts, integer-cent sums, and explicit type map)

## 2. Explicit Type Mapping (`DuckDB -> BigQuery Standard SQL`)

| DuckDB Type | BigQuery Target Type | Notes |
|---|---|---|
| `DATE` | `DATE` | Separate calendar roles preserved (`booking_date_utc`, `transaction_date_utc`, `attempt_date_utc`, `flight_date_local`) |
| `TIMESTAMP WITH TIME ZONE` (`TIMESTAMPTZ`) | `TIMESTAMP` | Exact UTC microsecond instant |
| `BIGINT` / `INTEGER` | `INT64` | Exact integer USD cents and integer counts (zero float currency) |
| `VARCHAR` | `STRING` | Codes, keys, and enum labels |
| `BOOLEAN` | `BOOL` | Flags |

## 3. Sandbox Policy, Cost Cap & Authorization Gate

- **Sandbox constraints ([README.md](../README.md)):** BigQuery Sandbox disallows DML (`INSERT`/`UPDATE`/`DELETE`/`MERGE`) and expires tables automatically after **60 days**. All templates under `cloud/` use **isolated table reloads (`bq load --replace`) and `SELECT`-only queries**.
- **Paid production design note:** If independently authorized later on a billed project, affected day partitions can be replaced transactionally with explicit spend controls (`maximum_bytes_billed`). No billing activation, API enablement, or `MERGE` is assumed here.
- **Query cost ceiling:** Every remote dry-run and reconciliation query must enforce `--maximum_bytes_billed=104857600` (**100 MiB**, or lower if the authorized budget is lower). Abort immediately if any dry-run estimate exceeds the cap.
- **Authorization gate:** Do **not** execute the commands below without explicit operator approval naming the isolated `<PROJECT_ID>`, `<DATASET_ID>`, `<REGION>`, and budget ceiling.

## 4. Named Command Sheet for Optional Authorized Live Execution

Replace all `<PLACEHOLDERS>` strictly with approved isolated demo identifiers:

```bash
# 0) Export and verify local snapshot first
uv run --locked --offline travel-dwh export --dataset golden --target bigquery
uv run --locked --offline travel-dwh verify --dataset golden

# 1) Create isolated dataset with explicit 60-day table expiration (5184000 seconds)
bq --location=<REGION> mk --dataset --default_table_expiration 5184000 <PROJECT_ID>:<DATASET_ID>

# 2) Create DDL schemas (substitute ${PROJECT_ID} and ${DATASET_ID} in cloud/ddl/bigquery_serving_tables.sql first)
bq query --use_legacy_sql=false --location=<REGION> "<VALIDATED_DDL_SQL>"

# 3) Load verified local Parquet exports (isolated full table reload — zero DML)
for tbl in mart_booking_cohort_daily mart_cashflow_daily mart_payment_daily mart_flight_daily; do
  bq load --replace --source_format=PARQUET \
    "<PROJECT_ID>:<DATASET_ID>.${tbl}" \
    "<EXPORT_DIR>/${tbl}.parquet"
done

bq load --replace --source_format=PARQUET \
  "<PROJECT_ID>:<DATASET_ID>.fact_payments_unpartitioned" \
  "<EXPORT_DIR>/fact_payments_partition_example.parquet"

bq load --replace --source_format=PARQUET \
  "<PROJECT_ID>:<DATASET_ID>.fact_payments_partitioned" \
  "<EXPORT_DIR>/fact_payments_partition_example.parquet"

# 4) Compare dry-run byte estimates on equivalent bounded date predicates (pass entire SQL as one argument)
bq query --use_legacy_sql=false --dry_run --maximum_bytes_billed=104857600 "<VALIDATED_UNPARTITIONED_SQL>"
bq query --use_legacy_sql=false --dry_run --maximum_bytes_billed=104857600 "<VALIDATED_PARTITIONED_SQL>"

# 5) Reconcile per-day cents, negative cash, and totals (SELECT-only)
bq query --use_legacy_sql=false --maximum_bytes_billed=104857600 "<VALIDATED_RECONCILIATION_SQL>"
```

## 5. Cleanup & Expiration Guide

- **Automatic expiry:** Sandbox tables expire automatically after 60 days (`default_table_expiration = 5184000`).
- **Explicit manual removal (requires operator authority, demo dataset ONLY):**
  ```bash
  bq rm -r -f -d "<PROJECT_ID>:<DATASET_ID>"
  ```
- **Local vs remote evidence:** Offline Parquet round-trip and schema verification are tested locally. Remote BigQuery job statistics (`totalBytesProcessed`) and Looker Studio connector readings remain unrun until live validation is explicitly authorized.
