"""Airflow daily orchestration DAG for Travel Booking & Flight Operations DWH.

Strict import hygiene:
- Zero top-level DB queries, network calls, CLI invocations, or scheduler startup at module import time.
- Explicit UTC daily data-interval timetable starting 2025-01-12 00:00 UTC, mapping each
  interval's `data_interval_end` (e.g. 2025-01-12 -> 2025-01-13T00:00:00Z) directly to `--cutoff`.
- Retries ONLY transient exit code 4 (up to 2 retries = 3 attempts total, fixed short delay);
  raises AirflowFailException immediately on deterministic exit codes 2, 3, or 5.
- Keeps default `all_success` on `report` leaf so any upstream data/gate failure fails the DAG run.
- Passes only tiny stage receipt paths/status strings in XCom (never data payloads).
"""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
from pathlib import Path
from typing import Any

# Pure constants and helpers (importable even outside an Airflow environment for static checks).
DAG_ID = "travel_dwh_daily"
WRITER_POOL = "travel_dwh_writer"
STAGE_STEPS: tuple[str, ...] = ("ingest", "validate", "build", "reconcile", "publish", "report")
EXIT_OK = 0
EXIT_TRANSIENT_OR_LOCK = 4
DETERMINISTIC_FAILURE_CODES: frozenset[int] = frozenset({2, 3, 5})


def resolve_stage_command(
    *,
    step: str,
    cutoff_utc: str,
    run_id: str,
    dataset_id: str | None = None,
    manifest_map: str | None = None,
    data_root: str | None = None,
    cli_executable: str | None = None,
    mart_strategy: str | None = None,
) -> list[str]:
    """Construct an explicit subprocess argument array invoking `travel-dwh stage` (no shell=True)."""
    repo_root = Path(os.environ.get("TRAVEL_DWH_REPO_ROOT", str(Path(__file__).resolve().parents[2])))
    cli = cli_executable or os.environ.get("TRAVEL_DWH_CLI") or str(repo_root / ".venv" / "bin" / "travel-dwh")
    ds = dataset_id or os.environ.get("TRAVEL_DWH_DATASET", "golden_scheduled")
    droot = data_root or os.environ.get("TRAVEL_DWH_DATA_ROOT")
    mmap = manifest_map or os.environ.get("TRAVEL_DWH_MANIFEST_MAP")
    mstrat = mart_strategy or os.environ.get("TRAVEL_DWH_MART_STRATEGY", "p0_full")

    cmd: list[str] = [cli]
    if droot:
        cmd.extend(["--data-root", str(droot)])
    cmd.extend(
        [
            "stage",
            "--dataset",
            ds,
            "--run-id",
            run_id,
            "--step",
            step,
            "--cutoff",
            cutoff_utc,
            "--mart-strategy",
            mstrat,
            "--json",
        ]
    )
    if mmap:
        cmd.extend(["--manifest-map", str(mmap)])
    return cmd


def sanitize_run_id(raw_run_id: str) -> str:
    """Normalize an Airflow dag_run.run_id into a safe stage run_id identifier."""
    cleaned = "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in raw_run_id)
    if not cleaned or not cleaned[0].isalnum():
        cleaned = f"af_{cleaned}"
    return cleaned[:120]


def format_interval_cutoff_utc(data_interval_end: dt.datetime) -> str:
    """Map an Airflow UTC data_interval_end directly to an exact ISO UTC midnight cutoff string."""
    utc_end = data_interval_end.astimezone(dt.UTC)
    return utc_end.strftime("%Y-%m-%dT%H:%M:%SZ")


def record_incident_journal(context: dict[str, Any]) -> str | None:
    """Failure callback writing a small redacted incident record without altering DAG leaf status."""
    data_root_str = os.environ.get("TRAVEL_DWH_DATA_ROOT")
    if not data_root_str:
        return None
    dataset_id = os.environ.get("TRAVEL_DWH_DATASET", "golden_scheduled")
    audit_dir = Path(data_root_str) / "datasets" / dataset_id / "audit"
    audit_dir.mkdir(parents=True, exist_ok=True)
    incident_file = audit_dir / "airflow_incidents.jsonl"

    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    record = {
        "recorded_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "dag_id": DAG_ID,
        "dag_run_id": getattr(dag_run, "run_id", None),
        "task_id": getattr(ti, "task_id", None),
        "try_number": getattr(ti, "try_number", None),
        "error_type": type(exc).__name__ if exc is not None else None,
        "error_summary": str(exc)[:400] if exc is not None else None,
    }
    with incident_file.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, sort_keys=True) + "\n")
    return str(incident_file)


ORCHESTRATOR_ONLY_ENV_VARS: frozenset[str] = frozenset(
    {
        "TRAVEL_DWH_REPO_ROOT",
        "TRAVEL_DWH_CLI",
        "TRAVEL_DWH_DATASET",
        "TRAVEL_DWH_MANIFEST_MAP",
        "TRAVEL_DWH_MART_STRATEGY",
    }
)


def resolve_cutoff_from_context(context: dict[str, Any]) -> str:
    """Resolve exact UTC midnight cutoff from Airflow data interval (handling Airflow 3.x manual dags test)."""
    logical_date = context.get("logical_date")
    data_interval_end = context.get("data_interval_end")
    if isinstance(data_interval_end, dt.datetime):
        end_utc = data_interval_end.astimezone(dt.UTC)
        if isinstance(logical_date, dt.datetime):
            log_utc = logical_date.astimezone(dt.UTC)
            # Scheduled data-interval runs already set data_interval_end = logical_date + 1 day.
            # Airflow 3.x manual `airflow dags test <dag> 2025-01-12` infers [2025-01-11, 2025-01-12],
            # so map the tested logical calendar day 2025-01-12 to its exclusive cutoff 2025-01-13T00:00:00Z.
            if end_utc <= log_utc:
                return format_interval_cutoff_utc(log_utc + dt.timedelta(days=1))
        return format_interval_cutoff_utc(end_utc)
    if isinstance(logical_date, dt.datetime):
        return format_interval_cutoff_utc(logical_date.astimezone(dt.UTC) + dt.timedelta(days=1))
    raise ValueError("Missing UTC data_interval_end / logical_date in Airflow task context.")


def run_stage_task(step: str, **context: Any) -> dict[str, Any]:
    """Execute one travel-dwh stage subprocess and classify exit codes for Airflow retry semantics."""
    # Import AirflowFailException lazily inside the task function (supports Airflow 3.x & 2.x).
    try:
        from airflow.sdk.exceptions import AirflowFailException
    except ImportError:  # pragma: no cover - Airflow 2.x or standalone unit test fallback
        try:
            from airflow.exceptions import AirflowFailException  # type: ignore[no-redef]
        except ImportError:
            class AirflowFailException(RuntimeError):  # type: ignore[no-redef]
                pass

    try:
        cutoff_utc = resolve_cutoff_from_context(context)
    except ValueError as exc:
        raise AirflowFailException(str(exc)) from exc

    dag_run = context.get("dag_run")
    raw_run_id = getattr(dag_run, "run_id", None) or f"scheduled_{cutoff_utc.replace(':', '').replace('-', '')}"
    run_id = sanitize_run_id(str(raw_run_id))

    cmd = resolve_stage_command(step=step, cutoff_utc=cutoff_utc, run_id=run_id)
    # Strip Airflow-orchestrator-only TRAVEL_DWH_* env vars so core travel-dwh strict config validation stays clean.
    child_env = {k: v for k, v in os.environ.items() if k not in ORCHESTRATOR_ONLY_ENV_VARS}
    proc = subprocess.run(
        cmd,
        env=child_env,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )

    parsed: dict[str, Any] = {}
    stdout_text = proc.stdout.strip()
    if stdout_text:
        try:
            parsed = json.loads(stdout_text)
        except json.JSONDecodeError:
            parsed = {}

    if proc.returncode == EXIT_OK:
        # Return ONLY tiny relative receipt path & status for XCom (zero data payloads!).
        return {
            "step": step,
            "status": str(parsed.get("status", "SUCCEEDED")),
            "run_id": run_id,
            "receipt_rel_path": parsed.get("receipt_rel_path"),
            "release_id": parsed.get("release_id"),
        }

    reason = parsed.get("reason_code") or f"EXIT_{proc.returncode}"
    detail = parsed.get("message") or proc.stderr.strip()[-300:] or stdout_text[-300:]
    summary = f"Stage '{step}' exited {proc.returncode} ({reason}): {detail}"

    if proc.returncode == EXIT_TRANSIENT_OR_LOCK:
        # Transient contention/I/O: raise standard exception so Airflow retries up to 2 times!
        raise RuntimeError(summary)

    # Deterministic contract/usage/integrity error (codes 2, 3, 5 or unexpected): fail immediately with 0 retries!
    raise AirflowFailException(summary)


# Define the Airflow DAG cleanly ONLY when Apache Airflow is installed in this interpreter.
try:
    from airflow import DAG
    from airflow.timetables.interval import DeltaDataIntervalTimetable

    try:
        # Airflow 3.x canonical path
        from airflow.providers.standard.operators.python import PythonOperator
    except ImportError:
        # Airflow 2.x canonical path
        from airflow.operators.python import PythonOperator  # type: ignore[no-redef]

    _AIRFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover
    _AIRFLOW_AVAILABLE = False


if _AIRFLOW_AVAILABLE:
    default_args: dict[str, Any] = {
        "owner": "travel-dwh",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": dt.timedelta(seconds=5),
        "retry_exponential_backoff": False,
        "on_failure_callback": record_incident_journal,
    }

    with DAG(
        dag_id=DAG_ID,
        description=(
            "Daily Travel Booking & Flight Operations DWH six-stage pipeline "
            "(ingest -> validate -> build -> reconcile -> publish -> report) invoking the core CLI."
        ),
        start_date=dt.datetime(2025, 1, 12, 0, 0, 0, tzinfo=dt.UTC),
        schedule=DeltaDataIntervalTimetable(dt.timedelta(days=1)),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        default_args=default_args,
        tags=["travel-dwh", "p1", "daily"],
    ) as dag:
        tasks: dict[str, Any] = {}
        for _step in STAGE_STEPS:
            tasks[_step] = PythonOperator(
                task_id=_step,
                python_callable=run_stage_task,
                op_kwargs={"step": _step},
                pool=WRITER_POOL,
                # Keep default trigger_rule='all_success' on every task including 'report' leaf!
            )

        (
            tasks["ingest"]
            >> tasks["validate"]
            >> tasks["build"]
            >> tasks["reconcile"]
            >> tasks["publish"]
            >> tasks["report"]
        )
