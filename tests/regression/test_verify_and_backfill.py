"""Regression tests for public test suite (verify --compare-full, bounded backfill 1-10 Jan, outside-window deps, corruption & CLI)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.backfill import run_backfill, verify_active_release
from travel_dwh.batch.context import read_current_pointer
from travel_dwh.batch.retry import execute_sealed_batch
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_USAGE_OR_CONFIG,
    resolve_repo_root,
    resolve_settings,
)
from travel_dwh.identity import sha256_bytes
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import (
    atomic_write_json,
    build_identity_document,
    compute_golden_base_digest,
)
from travel_dwh.publish.gate import RenderOutput

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _test_renderer(candidate_db: Path, ctx: dict) -> RenderOutput:
    html = f"<!doctype html><html><body> Snapshot {ctx.get('batch_id')}</body></html>".encode()
    return RenderOutput(
        html_bytes=html,
        payload_digest=sha256_bytes(html),
        t27_passed=True,
        t28_passed=True,
        t27_detail="isolated  test harness",
        t28_detail="isolated  test harness",
    )


def _run_cli(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "travel_dwh.cli", *args],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
@pytest.mark.regression
def test_verify_compare_full_excludes_c_and_backfill_1_to_10_jan_with_outside_deps_and_cli(
    tmp_path: Path,
) -> None:
    """Prove verify --compare-full (excluding rejected C), 1-10 Jan backfill expanding Jan 11 dep, corruption block, bad ranges, and CLI."""
    data_root = tmp_path / "var root"
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(data_root), "disk_floor_gib": 0.0},
    )
    dataset_id = "golden_verify"
    dataset_dir = settings.dataset_dir(dataset_id)
    identity = build_identity_document(
        dataset_id=dataset_id,
        mode="golden",
        base_digest=compute_golden_base_digest(GOLDEN_DIR),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed = {
        bid: seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=load_golden_batch_delivery(GOLDEN_DIR, bid),
            settings=settings,
        )
        for bid in ("A", "B", "C")
    }

    # Build A -> B -> rejected C so B is active while rejected C exists on disk!
    res_a = execute_sealed_batch(dataset_id=dataset_id, sealed_batch=sealed["A"], settings=settings, renderer=_test_renderer)
    assert res_a.exit_code == EXIT_OK and res_a.frozen_release is not None
    res_b = execute_sealed_batch(dataset_id=dataset_id, sealed_batch=sealed["B"], settings=settings, renderer=_test_renderer)
    assert res_b.exit_code == EXIT_OK and res_b.pointer is not None and res_b.frozen_release is not None
    res_c = execute_sealed_batch(dataset_id=dataset_id, sealed_batch=sealed["C"], settings=settings, renderer=_test_renderer)
    assert res_c.exit_code == EXIT_CONTRACT_OR_BUSINESS and res_c.reason_code == "OVER_REFUND"

    b_ptr = res_b.pointer
    b_digest = res_b.frozen_release.release_manifest["business_digest"]

    # 1) CLI `verify --dataset golden_verify --compare-full --json`: must exclude rejected C, prove T22 parity, never repoint!
    cli_ver = _run_cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "verify",
            "--dataset",
            dataset_id,
            "--compare-full",
            "--json",
        ]
    )
    assert cli_ver.returncode == EXIT_OK, cli_ver.stderr
    ver_payload = json.loads(cli_ver.stdout)
    assert ver_payload["ok"] is True
    assert ver_payload["accepted_batches"] == ["A", "B"]
    assert ver_payload["parity_ok"] is True
    assert ver_payload["business_digest"] == b_digest
    assert read_current_pointer(dataset_dir) == b_ptr

    # 2) CLI `backfill --dataset golden_verify --from 2025-01-01 --to 2025-01-10 --json`:
    #    - Must expand outside-window dependencies (e.g. B3 booked Jan 2 -> R2 resolved Jan 11 cashflow_day & F2 flight_day Jan 11!).
    #    - Must pass T22 parity and record NO_OP without changing pointer, active release, or cutoff!
    cli_bf = _run_cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "backfill",
            "--dataset",
            dataset_id,
            "--from",
            "2025-01-01",
            "--to",
            "2025-01-10",
            "--json",
        ]
    )
    assert cli_bf.returncode == EXIT_OK, cli_bf.stderr
    bf_payload = json.loads(cli_bf.stdout)
    assert bf_payload["status"] == "NO_OP"
    assert bf_payload["parity_ok"] is True
    assert bf_payload["cutoff_utc"] == "2025-01-14T00:00:00.000000Z"
    assert bf_payload["business_digest"] == b_digest
    # Outside-window transitive dependency check: Jan 11 cashflow (R2 refund for B3 booked Jan 2)!
    assert "2025-01-11" in bf_payload["outside_window_dependencies"].get("cashflow_days", [])
    assert read_current_pointer(dataset_dir) == b_ptr

    # 3) Identical rerun of backfill is also verified NO_OP with identical active digest & pointer!
    bf_rerun = run_backfill(
        dataset_id=dataset_id,
        from_date_str="2025-01-01",
        to_date_str="2025-01-10",
        settings=settings,
    )
    assert bf_rerun.exit_code == EXIT_OK and bf_rerun.status == "NO_OP"
    assert read_current_pointer(dataset_dir) == b_ptr

    # 4) Corrupted backfill candidate MUST be caught by reconciliation/T22 parity and never repoint!
    def _corrupt_mart(candidate_db: Path) -> None:
        conn = duckdb.connect(str(candidate_db))
        try:
            conn.execute(
                "UPDATE marts.mart_booking_cohort_daily SET net_cents = net_cents + 1 "
                "WHERE booking_date_utc = DATE '2025-01-01'"
            )
            conn.execute("CHECKPOINT")
        finally:
            conn.close()

    bf_bad = run_backfill(
        dataset_id=dataset_id,
        from_date_str="2025-01-01",
        to_date_str="2025-01-10",
        settings=settings,
        corrupt_candidate_hook=_corrupt_mart,
    )
    assert bf_bad.exit_code == EXIT_EXECUTION_OR_INTEGRITY
    assert bf_bad.status == "FAILED"
    assert bf_bad.reason_code == "PARITY_MISMATCH"
    assert bf_bad.parity is not None and not bf_bad.parity.ok
    assert any(d.relation == "marts.mart_booking_cohort_daily" for d in bf_bad.parity.diffs)
    assert read_current_pointer(dataset_dir) == b_ptr

    # 5) Invalid date range rejected with exit code 2!
    cli_bad_range = _run_cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "backfill",
            "--dataset",
            dataset_id,
            "--from",
            "2025-01-10",
            "--to",
            "2025-01-01",
        ]
    )
    assert cli_bad_range.returncode == EXIT_USAGE_OR_CONFIG

    # 6) CLI `rollback` to A succeeds under lock and advances generation to 3!
    cli_rb = _run_cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "rollback",
            "--dataset",
            dataset_id,
            "--release",
            res_a.frozen_release.release_id,
            "--reason",
            " CLI rollback verification",
            "--json",
        ]
    )
    assert cli_rb.returncode == EXIT_OK, cli_rb.stderr
    rb_payload = json.loads(cli_rb.stdout)
    assert rb_payload["restored_release"] == res_a.frozen_release.release_id
    assert rb_payload["new_generation"] == 3

    # 7) Incompatible transform_hash rejected on verify --compare-full and backfill!
    # Modify release.json's transform_hash and update pointer release_hash cleanly on an isolated check:
    a_manifest_path = res_a.frozen_release.release_manifest_path
    a_doc = json.loads(a_manifest_path.read_text(encoding="utf-8"))
    a_doc["transform_hash"] = "0" * 64
    atomic_write_json(a_manifest_path, a_doc)
    from travel_dwh.identity import sha256_file

    ptr_path = dataset_dir / "current.json"
    ptr_doc = json.loads(ptr_path.read_text(encoding="utf-8"))
    ptr_doc["release_hash"] = sha256_file(a_manifest_path)
    atomic_write_json(ptr_path, ptr_doc)

    ver_incompat = verify_active_release(dataset_id=dataset_id, settings=settings, compare_full=True)
    assert ver_incompat.exit_code == EXIT_EXECUTION_OR_INTEGRITY
    assert ver_incompat.reason_code == "TRANSFORM_INCOMPATIBLE"

    bf_incompat = run_backfill(
        dataset_id=dataset_id,
        from_date_str="2025-01-01",
        to_date_str="2025-01-10",
        settings=settings,
    )
    assert bf_incompat.exit_code == EXIT_EXECUTION_OR_INTEGRITY
    assert bf_incompat.reason_code == "TRANSFORM_INCOMPATIBLE"
