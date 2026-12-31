"""Regression tests for public test suite (exact NO_OP replay, C rejection, C2 net 25000, rollback to B 32000, crash repair, retry budget)."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.context import read_current_pointer
from travel_dwh.batch.journal import find_interrupted_runs
from travel_dwh.batch.retry import execute_sealed_batch, retry_sealed_batch
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_OK,
    resolve_repo_root,
    resolve_settings,
)
from travel_dwh.identity import sha256_bytes
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest
from travel_dwh.publish.gate import RenderOutput
from travel_dwh.publish.pointer import PointerCommitError, resolve_active_release
from travel_dwh.publish.recovery import reconcile_interrupted_runs, rollback_to_release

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


def _read_net_cents(db_path: Path) -> int:
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        return int(conn.execute("SELECT COALESCE(SUM(net_cents), 0) FROM marts.mart_booking_cohort_daily").fetchone()[0])
    finally:
        conn.close()
@pytest.mark.regression
def test_full_lifecycle_a_b_replay_c_c2_rollback_and_forward_replay(tmp_path: Path) -> None:
    """Prove A(33000) -> B(32000) -> NO_OP B -> C(rejected T10) -> C2(25000) -> rollback B(32000) -> pinned reader safe -> forward C2(25000)."""
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_dir = settings.dataset_dir("golden_recovery")
    identity = build_identity_document(
        dataset_id="golden_recovery",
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
        for bid in ("A", "B", "C", "C2")
    }

    # 1) Run A -> net 33000, generation 1
    res_a = execute_sealed_batch(dataset_id="golden_recovery", sealed_batch=sealed["A"], settings=settings, renderer=_test_renderer)
    assert res_a.exit_code == EXIT_OK and res_a.status == "SUCCEEDED"
    assert res_a.pointer is not None and res_a.pointer.generation == 1
    assert res_a.frozen_release is not None
    assert _read_net_cents(res_a.frozen_release.release_dir / "warehouse.duckdb") == 33000

    # 2) Run B -> net 32000, generation 2
    res_b = execute_sealed_batch(dataset_id="golden_recovery", sealed_batch=sealed["B"], settings=settings, renderer=_test_renderer)
    assert res_b.exit_code == EXIT_OK and res_b.status == "SUCCEEDED"
    assert res_b.pointer is not None and res_b.pointer.generation == 2
    assert res_b.frozen_release is not None
    b_rel_id = res_b.frozen_release.release_id
    b_digest = res_b.frozen_release.release_manifest["business_digest"]
    b_rel_hash = res_b.frozen_release.release_hash
    assert _read_net_cents(res_b.frozen_release.release_dir / "warehouse.duckdb") == 32000

    # 3) Exact replay of B -> NO_OP, same generation 2, same business digest! (T21)
    res_b_replay = execute_sealed_batch(dataset_id="golden_recovery", sealed_batch=sealed["B"], settings=settings, renderer=_test_renderer)
    assert res_b_replay.exit_code == EXIT_OK and res_b_replay.status == "NO_OP"
    assert read_current_pointer(dataset_dir) == res_b.pointer

    # 4) Run C -> deterministic exit 3 T10 OVER_REFUND, pointer still at B gen 2! (T23)
    res_c = execute_sealed_batch(dataset_id="golden_recovery", sealed_batch=sealed["C"], settings=settings, renderer=_test_renderer)
    assert res_c.exit_code == EXIT_CONTRACT_OR_BUSINESS and res_c.status == "FAILED"
    assert res_c.check_id == "T10" and res_c.reason_code == "OVER_REFUND"
    assert read_current_pointer(dataset_dir) == res_b.pointer

    # Retry on deterministic rejection C must NOT silently retry 3 times or return NO_OP!
    retry_c, c_attempts = retry_sealed_batch(
        dataset_id="golden_recovery", batch_id="C", settings=settings, renderer=_test_renderer,
        max_attempts=3, backoff_seconds=(0.01, 0.01),
    )
    assert c_attempts == 1
    assert retry_c.exit_code == EXIT_CONTRACT_OR_BUSINESS and retry_c.reason_code == "OVER_REFUND"

    # 5) Run C2 replacing rejected C while holding a pinned read-only DuckDB connection on B!
    pinned_reader = duckdb.connect(str(res_b.frozen_release.release_dir / "warehouse.duckdb"), read_only=True)
    try:
        res_c2 = execute_sealed_batch(dataset_id="golden_recovery", sealed_batch=sealed["C2"], settings=settings, renderer=_test_renderer)
        assert res_c2.exit_code == EXIT_OK and res_c2.status == "SUCCEEDED"
        assert res_c2.pointer is not None and res_c2.pointer.generation == 3
        assert res_c2.frozen_release is not None
        assert _read_net_cents(res_c2.frozen_release.release_dir / "warehouse.duckdb") == 25000
        # Pinned reader on B still sees 32000 uninterrupted!
        assert int(pinned_reader.execute("SELECT SUM(net_cents) FROM marts.mart_booking_cohort_daily").fetchone()[0]) == 32000
    finally:
        pinned_reader.close()

    # 6) Rollback from C2 to B -> generation advances to 4 while selecting B's exact release_hash and 32000 net! (T24)
    rb = rollback_to_release(
        dataset_id="golden_recovery",
        target_release_id=b_rel_id,
        reason="Rehearsing rollback after isolated C2 test",
        settings=settings,
    )
    assert rb.new_pointer.generation == 4
    assert rb.new_pointer.release_id == b_rel_id
    assert rb.new_pointer.release_hash == b_rel_hash
    assert rb.restored_release.release_manifest["business_digest"] == b_digest
    assert _read_net_cents(rb.restored_release.release_dir / "warehouse.duckdb") == 32000

    # 7) Explicit forward replay of C2 after rollback restores 25000 at generation 5!
    res_c2_fwd = execute_sealed_batch(dataset_id="golden_recovery", sealed_batch=sealed["C2"], settings=settings, renderer=_test_renderer)
    assert res_c2_fwd.exit_code == EXIT_OK and res_c2_fwd.status == "SUCCEEDED"
    assert res_c2_fwd.pointer is not None and res_c2_fwd.pointer.generation == 5
    assert res_c2_fwd.frozen_release is not None
    assert _read_net_cents(res_c2_fwd.frozen_release.release_dir / "warehouse.duckdb") == 25000
@pytest.mark.regression
def test_post_commit_crash_repairs_once_and_transient_retry_budget(tmp_path: Path) -> None:
    """Prove post-commit crash reconciles missing audit without double load, and transient failures retry up to 3 attempts."""
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_dir = settings.dataset_dir("golden_crash")
    identity = build_identity_document(
        dataset_id="golden_crash",
        mode="golden",
        base_digest=compute_golden_base_digest(GOLDEN_DIR),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed_a = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "A"), settings=settings,
    )
    seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "B"), settings=settings,
    )

    # 1) Simulate crash IMMEDIATELY AFTER atomic pointer replace on A -> pointer committed, terminal journal missing!
    with pytest.raises(RuntimeError, match="Simulated post-commit crash"):
        execute_sealed_batch(
            dataset_id="golden_crash", sealed_batch=sealed_a, settings=settings,
            renderer=_test_renderer, simulate_crash_after_replace=True,
        )
    active = resolve_active_release(dataset_dir)
    assert active is not None and active[0].generation == 1
    assert len(find_interrupted_runs(dataset_dir)) == 1

    # Reconciling repairs audit ONCE without advancing generation or re-loading!
    repairs = reconcile_interrupted_runs(dataset_dir, settings, dataset_id="golden_crash")
    assert len(repairs) == 1
    assert repairs[0].kind == "POST_COMMIT_REPAIRED"
    assert find_interrupted_runs(dataset_dir) == []
    assert read_current_pointer(dataset_dir) == active[0]

    # 2) Bounded transient retry: fails twice with transient PointerCommitError (code 4), succeeds on 3rd attempt!
    def _fail_twice(attempt: int) -> None:
        if attempt < 3:
            raise PointerCommitError(f"Transient I/O failure on attempt {attempt}", transient=True)

    res_b, attempts = retry_sealed_batch(
        dataset_id="golden_crash", batch_id="B", settings=settings,
        renderer=_test_renderer, max_attempts=3, backoff_seconds=(0.01, 0.01),
        transient_hook=_fail_twice,
    )
    assert attempts == 3
    assert res_b.exit_code == EXIT_OK and res_b.status == "SUCCEEDED"
    assert res_b.pointer is not None and res_b.pointer.generation == 2
