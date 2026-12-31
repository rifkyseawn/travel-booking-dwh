""" Airflow integration tests for the isolated Linux Airflow 3.4.1 environment."""

from __future__ import annotations

import datetime as dt
import json
import os
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

try:
    from airflow.dag_processing.dagbag import DagBag
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:  # Airflow 2.x fallback
    from airflow.exceptions import AirflowFailException  # type: ignore[no-redef]
    from airflow.models.dagbag import DagBag  # type: ignore[no-redef]

REPO_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO_ROOT / "orchestration" / "dags"
EXPECTED_CHAIN = ("ingest", "validate", "build", "reconcile", "publish", "report")

if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

import travel_dwh_daily as dag_mod  # noqa: E402


def _load_dag() -> Any:
    try:
        dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    except TypeError:
        dagbag = DagBag(dag_folder=str(DAGS_DIR))
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"
    assert "travel_dwh_daily" in dagbag.dags
    return dagbag.dags["travel_dwh_daily"]


def test_dag_import_graph_tasks_pool_and_retry_policy() -> None:
    """Verify exact 6-task DAG chain, writer pool, retry policy, paused default, and all_success leaf."""
    dag = _load_dag()

    assert set(dag.task_ids) == set(EXPECTED_CHAIN)
    assert len(dag.tasks) == 6
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation is True

    # Exact sequential dependency chain: ingest >> validate >> build >> reconcile >> publish >> report
    for idx, task_id in enumerate(EXPECTED_CHAIN):
        task = dag.get_task(task_id)
        expected_up = {EXPECTED_CHAIN[idx - 1]} if idx > 0 else set()
        expected_down = {EXPECTED_CHAIN[idx + 1]} if idx < len(EXPECTED_CHAIN) - 1 else set()
        assert task.upstream_task_ids == expected_up
        assert task.downstream_task_ids == expected_down
        assert task.pool == "travel_dwh_writer"
        assert task.retries == 2
        assert task.retry_delay == dt.timedelta(seconds=5)
        assert getattr(task.trigger_rule, "value", str(task.trigger_rule)) == "all_success"
        assert task.on_failure_callback is not None


def test_daily_data_interval_maps_2025_01_12_to_cutoff_2025_01_13() -> None:
    """Verify the explicit UTC daily data-interval timetable maps 2025-01-12 to cutoff 2025-01-13T00:00:00Z."""
    dag = _load_dag()
    start_utc = dt.datetime(2025, 1, 12, 0, 0, 0, tzinfo=dt.UTC)
    assert dag.start_date.astimezone(dt.UTC) == start_utc

    from airflow.timetables.base import TimeRestriction

    # Probe the first logical day deterministically (catchup=True avoids wall-clock dependency on today's date).
    info = dag.timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=dag.start_date, latest=None, catchup=True),
    )
    assert info is not None
    assert info.data_interval.start.astimezone(dt.UTC) == start_utc
    assert info.data_interval.end.astimezone(dt.UTC) == dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=dt.UTC)
    assert dag_mod.format_interval_cutoff_utc(info.data_interval.end) == "2025-01-13T00:00:00Z"


def test_transient_exit_4_succeeds_on_third_attempt_and_deterministic_exit_3_fails_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify exit-4 transient contention retries and passes on attempt 3; exit-3 fails immediately on attempt 1."""
    dag = _load_dag()
    task_ingest = dag.get_task("ingest")
    max_attempts = 1 + int(task_ingest.retries)  # 3 total attempts
    assert max_attempts == 3

    # 1) Real executable stub returning exit 4 on attempts 1 & 2, and exit 0 on attempt 3
    counter_file = tmp_path / "transient_counter.txt"
    transient_cli = tmp_path / "fake_transient_cli.py"
    transient_cli.write_text(
        f"""#!{sys.executable}
import json, sys
from pathlib import Path
p = Path({str(counter_file)!r})
n = int(p.read_text()) + 1 if p.exists() else 1
p.write_text(str(n))
if n < 3:
    print(json.dumps({{"reason_code": "WRITER_LOCKED", "message": f"Busy attempt {{n}}"}}))
    raise SystemExit(4)
print(json.dumps({{"status": "SUCCEEDED", "receipt_rel_path": "runs/r1/stages/ingest.json", "release_id": None}}))
raise SystemExit(0)
""",
        encoding="utf-8",
    )
    transient_cli.chmod(transient_cli.stat().st_mode | stat.S_IEXEC)

    monkeypatch.setenv("TRAVEL_DWH_CLI", str(transient_cli))
    monkeypatch.setenv("TRAVEL_DWH_DATA_ROOT", str(tmp_path / "var"))
    monkeypatch.setenv("TRAVEL_DWH_DATASET", "af_retry_test")

    interval_end = dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=dt.UTC)
    ctx = {"data_interval_end": interval_end, "dag_run": SimpleNamespace(run_id="manual__transient")}

    attempts = 0
    result = None
    for _ in range(max_attempts):
        attempts += 1
        try:
            result = dag_mod.run_stage_task("ingest", **ctx)
            break
        except AirflowFailException:
            pytest.fail("Transient exit 4 must NOT raise AirflowFailException!")
        except RuntimeError:
            continue

    assert attempts == 3
    assert result is not None and result["status"] == "SUCCEEDED"
    assert result["receipt_rel_path"] == "runs/r1/stages/ingest.json"

    # 2) Deterministic exit-3 CLI stub MUST raise AirflowFailException on attempt 1 (zero retries!)
    det_counter = tmp_path / "det_counter.txt"
    det_cli = tmp_path / "fake_det_cli.py"
    det_cli.write_text(
        f"""#!{sys.executable}
import json
from pathlib import Path
p = Path({str(det_counter)!r})
n = int(p.read_text()) + 1 if p.exists() else 1
p.write_text(str(n))
print(json.dumps({{"reason_code": "OVER_REFUND", "message": "P2 exceeds cap"}}))
raise SystemExit(3)
""",
        encoding="utf-8",
    )
    det_cli.chmod(det_cli.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("TRAVEL_DWH_CLI", str(det_cli))

    det_attempts = 0
    caught: Exception | None = None
    for _ in range(max_attempts):
        det_attempts += 1
        try:
            dag_mod.run_stage_task("build", **ctx)
            break
        except AirflowFailException as exc:
            caught = exc
            dag_mod.record_incident_journal(
                {
                    "task_instance": SimpleNamespace(task_id="build", try_number=det_attempts),
                    "dag_run": ctx["dag_run"],
                    "exception": exc,
                }
            )
            break
        except RuntimeError:
            continue

    assert det_attempts == 1
    assert isinstance(caught, AirflowFailException)
    assert int(det_counter.read_text()) == 1
    incident_log = tmp_path / "var" / "datasets" / "af_retry_test" / "audit" / "airflow_incidents.jsonl"
    assert incident_log.is_file()
    assert "OVER_REFUND" in incident_log.read_text(encoding="utf-8")


def test_airflow_dags_test_fails_cleanly_on_invalid_input_preserving_leaf_status(tmp_path: Path) -> None:
    """Running `airflow dags test` against an unmapped/invalid cutoff fails the DAG run without running report."""
    af_cli = Path(sys.executable).parent / "airflow"
    assert af_cli.is_file()

    af_home = tmp_path / "airflow_home"
    af_home.mkdir(parents=True, exist_ok=True)
    data_root = tmp_path / "var"
    # Manifest map intentionally omits 2025-01-20 so ingest fails deterministically (exit 3)!
    mmap = tmp_path / "manifest_map.json"
    mmap.write_text(json.dumps({"2025-01-13": {"batch_id": "A"}}), encoding="utf-8")

    env = os.environ.copy()
    env.update(
        {
            "AIRFLOW_HOME": str(af_home),
            "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS_DIR),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__CORE__SQL_ALCHEMY_CONN": f"sqlite:///{af_home}/airflow.db",
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{af_home}/airflow.db",
            "TRAVEL_DWH_REPO_ROOT": str(REPO_ROOT),
            "TRAVEL_DWH_CLI": str(REPO_ROOT / ".venv" / "bin" / "travel-dwh"),
            "TRAVEL_DWH_DATA_ROOT": str(data_root),
            "TRAVEL_DWH_DATASET": "af_invalid_day",
            "TRAVEL_DWH_MANIFEST_MAP": str(mmap),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DBT_VERSION_CHECK": "false",
        }
    )

    mig = subprocess.run([str(af_cli), "db", "migrate"], env=env, capture_output=True, text=True, check=False)
    assert mig.returncode == 0, mig.stderr

    pool = subprocess.run(
        [str(af_cli), "pools", "set", "travel_dwh_writer", "1", "Single writer"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert pool.returncode == 0, pool.stderr

    # Run logical date 2025-01-19 -> cutoff 2025-01-20 (unmapped -> deterministic exit 3!)
    run = subprocess.run(
        [str(af_cli), "dags", "test", "travel_dwh_daily", "2025-01-19"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    combined = run.stdout + "\n" + run.stderr
    assert "MISSING_MANIFEST_MAPPING" in combined or "AirflowFailException" in combined
    # Confirm report receipt was NEVER created and incident journal captured the failure!
    runs_dir = data_root / "datasets" / "af_invalid_day" / "runs"
    report_receipts = list(runs_dir.glob("*/stages/report.json")) if runs_dir.is_dir() else []
    assert report_receipts == []
    inc_file = data_root / "datasets" / "af_invalid_day" / "audit" / "airflow_incidents.jsonl"
    assert inc_file.is_file()
    assert "MISSING_MANIFEST_MAPPING" in inc_file.read_text(encoding="utf-8")
