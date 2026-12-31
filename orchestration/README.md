# Orchestration · Isolated Linux Airflow Integration (`travel_dwh_daily`)

This directory contains the optional **P1** Apache Airflow integration for `travel-dwh`. The core warehouse CLI remains 100% independent of Airflow: Airflow runs in a **separate Linux virtual environment** and invokes the core `travel-dwh stage` executable on a shared local volume via explicit subprocess argument arrays.

## Design contract ([docs/runbook.md](../docs/runbook.md))

- **DAG ID:** `travel_dwh_daily`
- **Graph (6 sequential tasks):** `ingest >> validate >> build >> reconcile >> publish >> report`
- **Timetable:** Explicit UTC daily **data-interval** schedule (`DeltaDataIntervalTimetable(timedelta(days=1))`) starting `2025-01-12 00:00 UTC`.
  - Logical date `2025-01-12` maps `data_interval_end = 2025-01-13T00:00:00Z` to `--cutoff 2025-01-13T00:00:00Z` (Batch A).
  - Logical date `2025-01-13` maps `data_interval_end = 2025-01-14T00:00:00Z` to `--cutoff 2025-01-14T00:00:00Z` (Batch B).
  - Unsupplied historical dates are rejected deterministically (no silent execution-date guessing).
- **Concurrency & safety:** `catchup=False`, `max_active_runs=1`, `is_paused_upon_creation=True`, one-slot writer pool (`travel_dwh_writer`), zero top-level DB/CLI/network calls on DAG import.
- **Retry semantics (no stacked retries):**
  - Core CLI stage invocations perform **0** internal retries.
  - Airflow retries up to **2 times** (3 attempts total, fixed 5-second delay) **only** on transient exit code `4` (`EXIT_TRANSIENT_OR_LOCK`).
  - Deterministic exit codes `2` (usage/config), `3` (contract/business rejection such as Golden C `T10 OVER_REFUND`), and `5` (integrity/execution) immediately raise `AirflowFailException` (1 attempt, 0 retries).
- **Incident journaling & leaf status:** Every task attaches `on_failure_callback=record_incident_journal` while keeping the normal `all_success` trigger rule on `report`, so any upstream validation or business failure leaves the DAG run itself **FAILED**.
- **XCom discipline:** Only tiny relative receipt paths (`receipt_rel_path`), `run_id`, `step`, `status`, and `release_id` are returned to XCom — never row payloads.

## Explicit manifest mapping format

Point `TRAVEL_DWH_MANIFEST_MAP` to a JSON file mapping UTC cutoff dates (or full UTC midnight timestamps) to explicit batch IDs and fixture directories:

```json
{
  "2025-01-13": { "batch_id": "A", "fixture_root": "../tests/fixtures/golden" },
  "2025-01-14": { "batch_id": "B", "fixture_root": "../tests/fixtures/golden" }
}
```

## Isolated Linux installation (separate from `.venv` and `uv.lock`)

Do **not** install Airflow into the project's locked `.venv`. Create a separate Linux environment outside or ignored from the repository with official Python 3.11 constraints:

```bash
# Tested pinned Linux setup (verified in the isolated environment with apache-airflow==3.4.1)
AIRFLOW_VERSION="3.4.1"
PYTHON_VERSION="3.11"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

python3.11 -m venv /tmp/travel-dwh-airflow-venv
source /tmp/travel-dwh-airflow-venv/bin/activate
python -m pip install --upgrade pip
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
python -m pip install "pytest>=8,<10" --constraint "${CONSTRAINT_URL}"
python -m pip check
```

## Running the Airflow integration suite and single-day DAG test

```bash
export AIRFLOW_HOME="/tmp/travel-dwh-airflow-home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES="False"
export AIRFLOW__CORE__UNIT_TEST_MODE="False"

export TRAVEL_DWH_REPO_ROOT="$PWD"
export TRAVEL_DWH_CLI="$PWD/.venv/bin/travel-dwh"
export TRAVEL_DWH_DATA_ROOT="/tmp/travel-dwh-airflow-var"
export TRAVEL_DWH_DATASET="golden_airflow"
export TRAVEL_DWH_MANIFEST_MAP="/tmp/travel-dwh-airflow-manifest-map.json"

airflow db migrate
airflow pools set travel_dwh_writer 1 "Single-writer DuckDB serialization pool"

# 1) Dependency health check
python -m pip check

# 2) Airflow DAG integrity, retry, and failure-path tests
python -m pytest -q orchestration/tests

# 3) Single mapped interval execution (2025-01-12 -> cutoff 2025-01-13 -> Batch A)
airflow dags test travel_dwh_daily 2025-01-12
```

## Platform boundaries

- **Windows:** Airflow is Linux/POSIX-only; on Windows laptops, verify the six-stage protocol directly through `uv run --locked --offline pytest -q -m integration` and `travel-dwh stage`.
- **Production schedulers:** Do not start a persistent production Airflow scheduler or web server during portfolio evaluation; `airflow dags test` runs cleanly against a disposable local SQLite metadata store.
