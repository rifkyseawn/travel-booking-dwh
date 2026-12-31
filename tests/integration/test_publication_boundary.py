"""Integration tests for public test suite (publication gate, freeze, atomic pointer, stale gen, corruption, crash)."""

from __future__ import annotations

import datetime as dt
import os
from pathlib import Path

import pytest

from travel_dwh.batch.context import StaleGenerationError, create_run_context, read_current_pointer
from travel_dwh.batch.dbt import generate_run_profile, invoke_dbt, prepare_candidate_db
from travel_dwh.batch.lock import DatasetLock
from travel_dwh.checks.reconcile import reconcile_candidate_against_raw
from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.identity import UTC, sha256_bytes
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.freshness import validate_batch_timing_and_freshness
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest
from travel_dwh.publish.freeze import (
    ReleaseIntegrityError,
    freeze_release,
    verify_release_integrity,
)
from travel_dwh.publish.gate import RenderOutput, evaluate_release_gate
from travel_dwh.publish.pointer import (
    PointerCommitError,
    commit_release_pointer,
    resolve_active_release,
)

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _isolated_test_renderer(candidate_db: Path, ctx: dict) -> RenderOutput:
    """Isolated  test-only renderer harness (real HTML renderer replaces this in )."""
    html = f"<!doctype html><html><body>Test Snapshot {ctx.get('cutoff_utc')}</body></html>".encode()
    return RenderOutput(
        html_bytes=html,
        payload_digest=sha256_bytes(html),
        t27_passed=True,
        t28_passed=True,
        t27_detail="isolated  test harness",
        t28_detail="isolated  test harness",
    )


def _prepare_candidate_for_batches(tmp_path: Path, dataset_id: str, batches: list[str], cutoff_utc: str, parent_cutoff: dt.datetime | None, run_name: str):
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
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
    sealed = [
        seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=load_golden_batch_delivery(GOLDEN_DIR, bid),
            settings=settings,
        )
        for bid in batches
    ]
    adm = classify_sealed_batches(sealed, settings)
    timing = validate_batch_timing_and_freshness(
        incoming_batch=sealed[-1],
        admission_result=adm,
        parent_cutoff_utc=parent_cutoff,
        accepted_batches=sealed[:-1],
    )
    ctx = create_run_context(dataset_id=dataset_id, operation="run", settings=settings, run_id=run_name)
    candidate_db, _ = prepare_candidate_db(
        run_dir=ctx.run_dir,
        sealed_batches=sealed,
        dispositions=adm.dispositions,
        settings=settings,
    )
    profiles = generate_run_profile(run_dir=ctx.run_dir, candidate_db=candidate_db, settings=settings)
    dbt_vars = {
        "cutoff_utc": cutoff_utc,
        "dataset_mode": "golden",
        "incremental_mode": False,
        "calendar_start": "2025-01-01",
        "calendar_end": "2025-01-14",
    }
    parse_res = invoke_dbt(
        subcommand=["parse"], invocation_name="01_parse",
        run_dir=ctx.run_dir, profiles_dir=profiles.parent, settings=settings, dbt_vars=dbt_vars,
    )
    build_res = invoke_dbt(
        subcommand=["build"], invocation_name="02_build",
        run_dir=ctx.run_dir, profiles_dir=profiles.parent, settings=settings, dbt_vars=dbt_vars,
    )
    rec = None
    if build_res.returncode == 0:
        rec, _ = reconcile_candidate_against_raw(
            candidate_db=candidate_db, sealed_batches=sealed, settings=settings
        )
    return settings, identity, sealed, adm, timing, ctx, candidate_db, parse_res, build_res, rec
@pytest.mark.integration
def test_publication_boundary_blocks_absent_renderer_c_crash_stale_gen_and_tamper(tmp_path: Path) -> None:
    """Exercise missing renderer, golden A promotion, C T10 block, pre-replace crash, stale generation, sharing contention, and tamper."""
    # 1) Build Golden A
    settings, identity, sealed_a, adm_a, timing_a, ctx_a, db_a, parse_a, build_a, rec_a = _prepare_candidate_for_batches(
        tmp_path, "golden", ["A"], "2025-01-13T00:00:00Z", None, "run_publication_a"
    )

    # Absent renderer MUST block publication (production requires  renderer!)
    gate_no_renderer = evaluate_release_gate(
        run_id=ctx_a.run_id, dataset_id="golden", batch_id="A", candidate_db=db_a,
        admission=adm_a, timing=timing_a, dbt_parse=parse_a, dbt_build=build_a,
        reconciliation=rec_a, renderer=None, render_context={"cutoff_utc": "2025-01-13T00:00:00Z"},
    )
    assert not gate_no_renderer.passed
    assert gate_no_renderer.primary_reason_code == "RENDERER_UNAVAILABLE"

    # With isolated test renderer, A passes all gates and commits to generation 1
    gate_a = evaluate_release_gate(
        run_id=ctx_a.run_id, dataset_id="golden", batch_id="A", candidate_db=db_a,
        admission=adm_a, timing=timing_a, dbt_parse=parse_a, dbt_build=build_a,
        reconciliation=rec_a, renderer=_isolated_test_renderer, render_context={"cutoff_utc": "2025-01-13T00:00:00Z"},
    )
    assert gate_a.passed, gate_a.blocking_checks
    assert rec_a is not None

    with DatasetLock(ctx_a.dataset_dir, run_id=ctx_a.run_id, operation="run"):
        frozen_a = freeze_release(
            dataset_dir=ctx_a.dataset_dir, dataset_id="golden", run_id=ctx_a.run_id,
            identity_hash=identity["identity_hash"], transform_hash=ctx_a.transform_hash,
            parent_release=None, cutoff_utc="2025-01-13T00:00:00Z",
            accepted_batches=sealed_a, candidate_db=db_a, gate=gate_a,
            reconciliation=rec_a, settings=settings,
        )
        ptr_a = commit_release_pointer(
            dataset_dir=ctx_a.dataset_dir, dataset_id="golden", frozen=frozen_a, expected_parent=None,
        )
    assert ptr_a.generation == 1
    resolved_a = resolve_active_release(ctx_a.dataset_dir)
    assert resolved_a is not None
    assert resolved_a[1].release_manifest["business_digest"] == frozen_a.release_manifest["business_digest"]

    # 2) Build Golden B and simulate crash BEFORE atomic replace -> A stays active! (T23)
    _, _, sealed_ab, adm_ab, timing_ab, ctx_b, db_b, parse_b, build_b, rec_b = _prepare_candidate_for_batches(
        tmp_path, "golden", ["A", "B"], "2025-01-14T00:00:00Z", dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=UTC), "run_publication_b"
    )
    gate_b = evaluate_release_gate(
        run_id=ctx_b.run_id, dataset_id="golden", batch_id="B", candidate_db=db_b,
        admission=adm_ab, timing=timing_ab, dbt_parse=parse_b, dbt_build=build_b,
        reconciliation=rec_b, renderer=_isolated_test_renderer, render_context={"cutoff_utc": "2025-01-14T00:00:00Z"},
    )
    assert gate_b.passed
    assert rec_b is not None

    with DatasetLock(ctx_b.dataset_dir, run_id=ctx_b.run_id, operation="run"):
        frozen_b = freeze_release(
            dataset_dir=ctx_b.dataset_dir, dataset_id="golden", run_id=ctx_b.run_id,
            identity_hash=identity["identity_hash"], transform_hash=ctx_b.transform_hash,
            parent_release=ptr_a.release_id, cutoff_utc="2025-01-14T00:00:00Z",
            accepted_batches=sealed_ab, candidate_db=db_b, gate=gate_b,
            reconciliation=rec_b, settings=settings,
        )
        with pytest.raises(RuntimeError, match="Simulated crash"):
            commit_release_pointer(
                dataset_dir=ctx_b.dataset_dir, dataset_id="golden", frozen=frozen_b,
                expected_parent=ptr_a, simulate_crash_before_replace=True,
            )
        # Pointer still strictly at A (generation 1)!
        assert read_current_pointer(ctx_b.dataset_dir) == ptr_a

        # Simulated sharing conflict (PermissionError on first attempt, succeeds on second!)
        attempts = {"n": 0}

        def _flaky_replace(src: Path, dst: Path) -> None:
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise PermissionError("Simulated Windows reader holding current.json")
            os.replace(src, dst)

        ptr_b = commit_release_pointer(
            dataset_dir=ctx_b.dataset_dir, dataset_id="golden", frozen=frozen_b,
            expected_parent=ptr_a, replace_fn=_flaky_replace, retry_delay_seconds=0.01,
        )
        assert attempts["n"] == 2
        assert ptr_b.generation == 2

        # Persistent sharing denial raises transient PointerCommitError (exit 4) leaving B intact!
        def _always_denied(src: Path, dst: Path) -> None:
            raise PermissionError("Locked destination")

        with pytest.raises(PointerCommitError) as p_err:
            commit_release_pointer(
                dataset_dir=ctx_b.dataset_dir, dataset_id="golden", frozen=frozen_b,
                expected_parent=ptr_b, replace_fn=_always_denied, max_transient_attempts=2, retry_delay_seconds=0.01,
            )
        assert p_err.value.transient and p_err.value.exit_code == 4

        # Stale parent generation (passing ptr_a when ptr_b is active) MUST raise StaleGenerationError!
        with pytest.raises(StaleGenerationError):
            commit_release_pointer(
                dataset_dir=ctx_b.dataset_dir, dataset_id="golden", frozen=frozen_b,
                expected_parent=ptr_a,
            )

    # 3) Golden C fails T10 OVER_REFUND and cannot freeze or move pointer from B (generation 2)!
    _, _, sealed_abc, adm_abc, timing_abc, ctx_c, db_c, parse_c, build_c, rec_c = _prepare_candidate_for_batches(
        tmp_path, "golden", ["A", "B", "C"], "2025-01-15T00:00:00Z", dt.datetime(2025, 1, 14, 0, 0, 0, tzinfo=UTC), "run_publication_c"
    )
    gate_c = evaluate_release_gate(
        run_id=ctx_c.run_id, dataset_id="golden", batch_id="C", candidate_db=db_c,
        admission=adm_abc, timing=timing_abc, dbt_parse=parse_c, dbt_build=build_c,
        reconciliation=rec_c, renderer=_isolated_test_renderer, render_context={"cutoff_utc": "2025-01-15T00:00:00Z"},
    )
    assert not gate_c.passed
    assert gate_c.primary_check_id == "T10"
    assert gate_c.primary_reason_code == "OVER_REFUND"
    assert read_current_pointer(ctx_c.dataset_dir) == ptr_b

    # 4) Corrupting an artifact inside frozen_a is immediately detected by verify_release_integrity!
    (frozen_a.release_dir / "index.html").write_bytes(b"tampered")
    with pytest.raises(ReleaseIntegrityError, match="byte mismatch|SHA-256 mismatch"):
        verify_release_integrity(frozen_a.release_dir)
