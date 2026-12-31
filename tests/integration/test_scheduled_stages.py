"""Integration tests: six-stage scheduled CLI protocol, stale parent rejection, bad dates, and DAG import hygiene."""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from travel_dwh.batch.runner import run_golden_batch
from travel_dwh.batch.stages import STAGE_ORDER
from travel_dwh.cli import main as cli_main
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    EXIT_USAGE_OR_CONFIG,
    resolve_settings,
)
from travel_dwh.publish.pointer import resolve_active_release

REPO_ROOT = Path(__file__).resolve().parents[2]
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"
DAG_FILE = REPO_ROOT / "orchestration" / "dags" / "travel_dwh_daily.py"


def _load_dag_module() -> Any:
    spec = importlib.util.spec_from_file_location("travel_dwh_daily_testmod", DAG_FILE)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _invoke_stage(
    *,
    data_root: Path,
    dataset_id: str,
    run_id: str,
    step: str,
    cutoff: str,
    manifest_map: Path | None = None,
    batch_id: str | None = None,
    capsys: pytest.CaptureFixture[str],
) -> tuple[int, dict[str, Any]]:
    argv = [
        "--data-root",
        str(data_root),
        "stage",
        "--dataset",
        dataset_id,
        "--run-id",
        run_id,
        "--step",
        step,
        "--cutoff",
        cutoff,
        "--json",
    ]
    if manifest_map is not None:
        argv.extend(["--manifest-map", str(manifest_map)])
    if batch_id is not None:
        argv.extend(["--batch", batch_id])
    code = cli_main(argv, repo_root=REPO_ROOT)
    captured = capsys.readouterr()
    payload = json.loads(captured.out.strip()) if captured.out.strip() else {}
    return code, payload


@pytest.mark.integration
def test_six_stage_protocol_replays_golden_ab_noop_c_and_post_commit_report_repair(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fake executor runs all six stages across A, B, replay B (NO_OP), post-commit report repair, and rejected C."""
    data_root = tmp_path / "var"
    manifest_map = tmp_path / "manifest_map.json"
    manifest_map.write_text(
        json.dumps(
            {
                "2025-01-13": {"batch_id": "A", "fixture_root": str(GOLDEN_DIR)},
                "2025-01-14": {"batch_id": "B", "fixture_root": str(GOLDEN_DIR)},
                "2025-01-15": {"batch_id": "C", "fixture_root": str(GOLDEN_DIR)},
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    # 1) Day 1 (logical 2025-01-12 -> cutoff 2025-01-13 -> Batch A)
    for step in STAGE_ORDER:
        code, res = _invoke_stage(
            data_root=data_root,
            dataset_id="golden_sched",
            run_id="sched_2025_01_12",
            step=step,
            cutoff="2025-01-13T00:00:00Z",
            manifest_map=manifest_map,
            capsys=capsys,
        )
        assert code == EXIT_OK, res
        assert res["ok"] is True and res["step"] == step
        assert res["receipt_rel_path"] == f"runs/sched_2025_01_12/stages/{step}.json"

    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(data_root)})
    active_a = resolve_active_release(settings.dataset_dir("golden_sched"))
    assert active_a is not None and active_a[0].generation == 1

    # 2) Day 2 (logical 2025-01-13 -> cutoff 2025-01-14 -> Batch B)
    for step in STAGE_ORDER:
        code, res = _invoke_stage(
            data_root=data_root,
            dataset_id="golden_sched",
            run_id="sched_2025_01_13",
            step=step,
            cutoff="2025-01-14T00:00:00Z",
            manifest_map=manifest_map,
            capsys=capsys,
        )
        assert code == EXIT_OK, res
        assert res["ok"] is True

    active_b = resolve_active_release(settings.dataset_dir("golden_sched"))
    assert active_b is not None and active_b[0].generation == 2
    assert (
        active_b[1].release_manifest["business_digest"]
        == "7f2ad24830954dcb7642202827b78721714ef3e253e6b3be46f9f8be85a25458"
    )

    # 3) Post-commit report repair retry on same committed run_id MUST succeed without advancing generation!
    code_rep, res_rep = _invoke_stage(
        data_root=data_root,
        dataset_id="golden_sched",
        run_id="sched_2025_01_13",
        step="report",
        cutoff="2025-01-14T00:00:00Z",
        manifest_map=manifest_map,
        capsys=capsys,
    )
    assert code_rep == EXIT_OK and res_rep["release_id"] == active_b[0].release_id
    assert resolve_active_release(settings.dataset_dir("golden_sched"))[0].generation == 2  # type: ignore[index]

    # 4) Exact NO_OP replay of Batch B under a new scheduled run_id preserves generation 2!
    for step in STAGE_ORDER:
        code, res = _invoke_stage(
            data_root=data_root,
            dataset_id="golden_sched",
            run_id="sched_2025_01_13_replay",
            step=step,
            cutoff="2025-01-14T00:00:00Z",
            manifest_map=manifest_map,
            capsys=capsys,
        )
        assert code == EXIT_OK and res["status"] == "NO_OP"
    assert resolve_active_release(settings.dataset_dir("golden_sched"))[0].generation == 2  # type: ignore[index]

    # 5) Day 3 (Batch C) passes ingest + validate, then FAILS deterministically at build with exit 3 OVER_REFUND!
    for step in ("ingest", "validate"):
        code, res = _invoke_stage(
            data_root=data_root,
            dataset_id="golden_sched",
            run_id="sched_2025_01_14_c",
            step=step,
            cutoff="2025-01-15T00:00:00Z",
            manifest_map=manifest_map,
            capsys=capsys,
        )
        assert code == EXIT_OK, res

    code_c, res_c = _invoke_stage(
        data_root=data_root,
        dataset_id="golden_sched",
        run_id="sched_2025_01_14_c",
        step="build",
        cutoff="2025-01-15T00:00:00Z",
        manifest_map=manifest_map,
        capsys=capsys,
    )
    assert code_c == EXIT_CONTRACT_OR_BUSINESS
    assert res_c["reason_code"] == "OVER_REFUND"
    # Active B remains completely unchanged!
    active_after_c = resolve_active_release(settings.dataset_dir("golden_sched"))
    assert active_after_c is not None and active_after_c[0].release_id == active_b[0].release_id


@pytest.mark.integration
def test_stage_rejects_stale_parent_between_stages_and_bad_logical_dates(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Reject stale parent generation if another publisher advances between stages, plus malformed/unsupplied dates."""
    data_root = tmp_path / "var"
    manifest_map = tmp_path / "manifest_map.json"
    manifest_map.write_text(
        json.dumps(
            {
                "2025-01-13": {"batch_id": "A", "fixture_root": str(GOLDEN_DIR)},
                "2025-01-14": {"batch_id": "B", "fixture_root": str(GOLDEN_DIR)},
                "2025-01-16": {"batch_id": "A", "fixture_root": str(GOLDEN_DIR)},  # mismatched cutoff!
            }
        ),
        encoding="utf-8",
    )

    # 1) Bad logical dates & unsupplied historical days
    code_bad_ts, res_bad_ts = _invoke_stage(
        data_root=data_root,
        dataset_id="sched_neg",
        run_id="bad_ts",
        step="ingest",
        cutoff="2025-01-13T06:30:00Z",  # not UTC midnight!
        manifest_map=manifest_map,
        capsys=capsys,
    )
    assert code_bad_ts == EXIT_USAGE_OR_CONFIG and res_bad_ts["reason_code"] == "INVALID_CUTOFF"

    code_missing, res_missing = _invoke_stage(
        data_root=data_root,
        dataset_id="sched_neg",
        run_id="missing_day",
        step="ingest",
        cutoff="2025-01-20",
        manifest_map=manifest_map,
        capsys=capsys,
    )
    assert code_missing == EXIT_CONTRACT_OR_BUSINESS and res_missing["reason_code"] == "MISSING_MANIFEST_MAPPING"

    code_mismatch, res_mismatch = _invoke_stage(
        data_root=data_root,
        dataset_id="sched_neg",
        run_id="mismatch_day",
        step="ingest",
        cutoff="2025-01-16",
        manifest_map=manifest_map,
        capsys=capsys,
    )
    assert code_mismatch == EXIT_CONTRACT_OR_BUSINESS and res_mismatch["reason_code"] == "CUTOFF_MISMATCH"

    # 2) Stale parent generation injected between `ingest` and `validate`!
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(data_root)})
    # Bootstrap A directly -> generation 1
    r_a = run_golden_batch(dataset_id="sched_stale", batch_id="A", settings=settings)
    assert r_a.ok

    # Stage `ingest` for B pins expected_parent_generation = 1
    code_ing, res_ing = _invoke_stage(
        data_root=data_root,
        dataset_id="sched_stale",
        run_id="stale_run_b",
        step="ingest",
        cutoff="2025-01-14",
        manifest_map=manifest_map,
        capsys=capsys,
    )
    assert code_ing == EXIT_OK and res_ing["status"] == "SUCCEEDED"

    # Concurrent publisher commits B -> pointer advances to generation 2!
    r_b = run_golden_batch(dataset_id="sched_stale", batch_id="B", settings=settings)
    assert r_b.ok and r_b.active_generation == 2

    # Next stage `validate` for stale_run_b MUST reject stale parent generation with exit 5!
    code_val, res_val = _invoke_stage(
        data_root=data_root,
        dataset_id="sched_stale",
        run_id="stale_run_b",
        step="validate",
        cutoff="2025-01-14",
        manifest_map=manifest_map,
        capsys=capsys,
    )
    assert code_val == EXIT_EXECUTION_OR_INTEGRITY
    assert res_val["reason_code"] == "STALE_PARENT_GENERATION"


@pytest.mark.integration
def test_dag_module_import_has_zero_side_effects_and_classifies_exits(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Importing orchestration/dags/travel_dwh_daily.py triggers no CLI/DB calls and classifies exit 4 vs exit 3 cleanly."""
    calls: list[list[str]] = []

    def _forbidden_run(*args: Any, **kwargs: Any) -> Any:
        calls.append(list(args[0]) if args else [])
        raise AssertionError("subprocess.run must never execute during DAG module import!")

    monkeypatch.setattr(subprocess, "run", _forbidden_run)
    dag_mod = _load_dag_module()
    assert calls == []
    assert dag_mod.DAG_ID == "travel_dwh_daily"
    assert dag_mod.STAGE_STEPS == STAGE_ORDER

    # Verify 2025-01-12 daily interval end maps to exact cutoff 2025-01-13T00:00:00Z
    interval_end = dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=dt.UTC)
    assert dag_mod.format_interval_cutoff_utc(interval_end) == "2025-01-13T00:00:00Z"

    # Verify explicit subprocess argv array and exit-code retry classification (exit 4 -> RuntimeError, exit 3 -> AirflowFailException)
    monkeypatch.setenv("TRAVEL_DWH_DATA_ROOT", str(tmp_path / "var"))
    monkeypatch.setenv("TRAVEL_DWH_DATASET", "golden_dag")

    def _fake_exit_4(*args: Any, **kwargs: Any) -> Any:
        return SimpleNamespace(
            returncode=EXIT_TRANSIENT_OR_LOCK,
            stdout=json.dumps({"reason_code": "WRITER_LOCKED", "message": "Busy"}),
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_exit_4)
    with pytest.raises(RuntimeError, match="WRITER_LOCKED") as exc_info_4:
        dag_mod.run_stage_task("ingest", data_interval_end=interval_end, dag_run=SimpleNamespace(run_id="manual__1"))
    assert type(exc_info_4.value) is RuntimeError  # retryable standard exception, NOT AirflowFailException!

    def _fake_exit_3(*args: Any, **kwargs: Any) -> Any:
        return SimpleNamespace(
            returncode=EXIT_CONTRACT_OR_BUSINESS,
            stdout=json.dumps({"reason_code": "OVER_REFUND", "message": "Cap exceeded"}),
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_exit_3)
    with pytest.raises(Exception, match="OVER_REFUND") as exc_info_3:
        dag_mod.run_stage_task("build", data_interval_end=interval_end, dag_run=SimpleNamespace(run_id="manual__2"))
    assert type(exc_info_3.value).__name__ == "AirflowFailException"

    # Verify incident callback writes redacted JSONL record
    inc_file = dag_mod.record_incident_journal(
        {
            "task_instance": SimpleNamespace(task_id="build", try_number=1),
            "dag_run": SimpleNamespace(run_id="manual__2"),
            "exception": exc_info_3.value,
        }
    )
    assert inc_file is not None and Path(inc_file).is_file()
    assert "OVER_REFUND" in Path(inc_file).read_text(encoding="utf-8")
