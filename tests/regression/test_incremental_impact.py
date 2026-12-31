"""Regression tests for public test suite (impact-driven incremental loads, late tier, flight change, empty delta, T20/T22)."""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.dbt import generate_run_profile, invoke_dbt, prepare_candidate_db
from travel_dwh.batch.impact import compute_delta_impact_plan
from travel_dwh.checks.parity import compare_warehouses_parity, compute_business_digest
from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _seal_all(tmp_path: Path, fixture_root: Path, batches: list[str]):
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_dir = settings.dataset_dir("golden")
    identity = build_identity_document(
        dataset_id="golden",
        mode="golden",
        base_digest=compute_golden_base_digest(fixture_root),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed = [
        seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=load_golden_batch_delivery(fixture_root, bid),
            settings=settings,
        )
        for bid in batches
    ]
    return settings, dataset_dir, sealed


def _run_dbt_build(
    *,
    run_dir: Path,
    candidate_db: Path,
    settings,
    cutoff_utc: str,
    incremental_mode: bool,
    full_refresh: bool = False,
):
    profiles = generate_run_profile(run_dir=run_dir, candidate_db=candidate_db, settings=settings)
    res = invoke_dbt(
        subcommand=["build"],
        invocation_name="build",
        run_dir=run_dir,
        profiles_dir=profiles.parent,
        settings=settings,
        dbt_vars={
            "cutoff_utc": cutoff_utc,
            "dataset_mode": "golden",
            "incremental_mode": incremental_mode,
            "calendar_start": "2025-01-01",
            "calendar_end": "2025-01-13",
        },
        full_refresh=full_refresh,
    )
    assert res.returncode == 0, res.stdout + res.stderr
    assert res.skipped_nodes == ()
    assert res.failed_nodes == ()
    return res
@pytest.mark.regression
def test_incremental_a_to_b_matches_fresh_full_build_and_handles_empty_delta(tmp_path: Path) -> None:
    """Prove A->B incremental restates 1 Jan cohort and 10 Jan cash, leaves unrelated keys untouched, and matches full build."""
    settings, dataset_dir, sealed = _seal_all(tmp_path, GOLDEN_DIR, ["A", "B"])
    sealed_a, sealed_b = sealed

    # 1) Build parent A from empty (first run with incremental_mode=True must still build full A!)
    adm_a = classify_sealed_batches([sealed_a], settings)
    assert adm_a.ok
    run_a = dataset_dir / "runs" / "run_a"
    db_a, _ = prepare_candidate_db(
        run_dir=run_a, sealed_batches=[sealed_a], dispositions=adm_a.dispositions, settings=settings
    )
    _run_dbt_build(run_dir=run_a, candidate_db=db_a, settings=settings, cutoff_utc="2025-01-13T00:00:00Z", incremental_mode=True)
    digest_a = compute_business_digest(db_a, settings)

    # 2) Incremental B starting from closed copy of parent A
    adm_ab = classify_sealed_batches([sealed_a, sealed_b], settings)
    assert adm_ab.ok
    plan_b = compute_delta_impact_plan(
        run_id="run_b_inc", parent_db=db_a, admission=adm_ab, delta_batch_ids=["B"]
    )
    # R3 impacts ONLY B1, P1/P2, R1/R3, B1-1/B1-2, and zero flights!
    assert plan_b.impacted_bookings == {"B1"}
    assert plan_b.impacted_payments == {"P1", "P2"}
    assert plan_b.impacted_refunds == {"R1", "R3"}
    assert plan_b.impacted_flights == set()
    assert "2025-01-01" in plan_b.impacted_cohort_days
    assert "2025-01-10" in plan_b.impacted_cashflow_days

    run_b_inc = dataset_dir / "runs" / "run_b_inc"
    db_b_inc, _ = prepare_candidate_db(
        run_dir=run_b_inc,
        sealed_batches=[sealed_a, sealed_b],
        dispositions=adm_ab.dispositions,
        settings=settings,
        parent_release_db=db_a,
        append_batches_only=[sealed_b],
        impact_rows=plan_b.rows,
    )
    _run_dbt_build(run_dir=run_b_inc, candidate_db=db_b_inc, settings=settings, cutoff_utc="2025-01-14T00:00:00Z", incremental_mode=True)

    # 3) Fresh full build of A+B from empty
    run_b_full = dataset_dir / "runs" / "run_b_full"
    db_b_full, _ = prepare_candidate_db(
        run_dir=run_b_full, sealed_batches=[sealed_a, sealed_b], dispositions=adm_ab.dispositions, settings=settings
    )
    _run_dbt_build(run_dir=run_b_full, candidate_db=db_b_full, settings=settings, cutoff_utc="2025-01-14T00:00:00Z", incremental_mode=False, full_refresh=True)

    # 4) Exact bidirectional EXCEPT ALL multiset parity across all 19 business relations!
    parity = compare_warehouses_parity(left_db=db_b_inc, right_db=db_b_full, settings=settings)
    assert parity.ok, parity.diffs
    assert parity.left_digest != digest_a.business_digest

    # 5) Empty delta incremental run on B preserves exact business digest with zero changed keys!
    empty_plan = compute_delta_impact_plan(
        run_id="run_b_empty", parent_db=db_b_inc, admission=adm_ab, delta_batch_ids=[]
    )
    assert empty_plan.total_changed_keys == 0
    run_empty = dataset_dir / "runs" / "run_b_empty"
    db_empty, _ = prepare_candidate_db(
        run_dir=run_empty,
        sealed_batches=[sealed_a, sealed_b],
        dispositions=adm_ab.dispositions,
        settings=settings,
        parent_release_db=db_b_inc,
        append_batches_only=[],
        impact_rows=empty_plan.rows,
    )
    _run_dbt_build(run_dir=run_empty, candidate_db=db_empty, settings=settings, cutoff_utc="2025-01-14T00:00:00Z", incremental_mode=True)
    parity_empty = compare_warehouses_parity(left_db=db_empty, right_db=db_b_inc, settings=settings)
    assert parity_empty.ok, parity_empty.diffs
@pytest.mark.regression
def test_incremental_late_customer_tier_rekeys_b1_and_matches_full_build(tmp_path: Path) -> None:
    """Deliver a retroactive Dec 15 GOLD version for C1 in B -> incremental re-keys B1 to GOLD, B5 unchanged, exact parity."""
    late_tier_root = tmp_path / "late_tier_fixture"
    shutil.copytree(GOLDEN_DIR, late_tier_root)
    # Add retroactive C1 GOLD effective 2024-12-15T00:00:00Z in batch B!
    (late_tier_root / "B" / "customer_versions.csv").write_text(
        "customer_id,effective_from_utc,tier,home_market\n"
        "C1,2024-12-15T00:00:00Z,GOLD,US\n",
        encoding="utf-8",
    )

    settings, dataset_dir, sealed = _seal_all(tmp_path / "work", late_tier_root, ["A", "B"])
    sealed_a, sealed_b = sealed

    adm_a = classify_sealed_batches([sealed_a], settings)
    run_a = dataset_dir / "runs" / "run_a"
    db_a, _ = prepare_candidate_db(
        run_dir=run_a, sealed_batches=[sealed_a], dispositions=adm_a.dispositions, settings=settings
    )
    _run_dbt_build(run_dir=run_a, candidate_db=db_a, settings=settings, cutoff_utc="2025-01-13T00:00:00Z", incremental_mode=True)

    # Confirm A still shows B1 as BASIC
    conn_a = duckdb.connect(str(db_a), read_only=True)
    try:
        tier_a = conn_a.execute(
            "SELECT c.tier FROM facts.fact_bookings b JOIN dimensions.dim_customer c ON b.customer_sk = c.customer_sk WHERE b.booking_id = 'B1'"
        ).fetchone()[0]
        assert tier_a == "BASIC"
    finally:
        conn_a.close()

    # Incremental B expands C1 -> BOTH B1 and B5!
    adm_ab = classify_sealed_batches([sealed_a, sealed_b], settings)
    plan_b = compute_delta_impact_plan(
        run_id="run_b_tier", parent_db=db_a, admission=adm_ab, delta_batch_ids=["B"]
    )
    assert plan_b.impacted_bookings == {"B1", "B5"}

    run_inc = dataset_dir / "runs" / "run_b_tier_inc"
    db_inc, _ = prepare_candidate_db(
        run_dir=run_inc,
        sealed_batches=[sealed_a, sealed_b],
        dispositions=adm_ab.dispositions,
        settings=settings,
        parent_release_db=db_a,
        append_batches_only=[sealed_b],
        impact_rows=plan_b.rows,
    )
    _run_dbt_build(run_dir=run_inc, candidate_db=db_inc, settings=settings, cutoff_utc="2025-01-14T00:00:00Z", incremental_mode=True)

    run_full = dataset_dir / "runs" / "run_b_tier_full"
    db_full, _ = prepare_candidate_db(
        run_dir=run_full, sealed_batches=[sealed_a, sealed_b], dispositions=adm_ab.dispositions, settings=settings
    )
    _run_dbt_build(run_dir=run_full, candidate_db=db_full, settings=settings, cutoff_utc="2025-01-14T00:00:00Z", incremental_mode=False, full_refresh=True)

    # Confirm B1 now points to GOLD version (2024-12-15) and matches full build identically!
    conn_inc = duckdb.connect(str(db_inc), read_only=True)
    try:
        rows = conn_inc.execute(
            "SELECT b.booking_id, c.tier, CAST(c.valid_from_utc AS VARCHAR) "
            "FROM facts.fact_bookings b JOIN dimensions.dim_customer c ON b.customer_sk = c.customer_sk "
            "WHERE b.booking_id IN ('B1', 'B5') ORDER BY b.booking_id"
        ).fetchall()
        assert rows[0][0] == "B1" and rows[0][1] == "GOLD" and "2024-12-15" in rows[0][2]
        assert rows[1][0] == "B5" and rows[1][1] == "GOLD" and "2025-01-03" in rows[1][2]
    finally:
        conn_inc.close()

    parity = compare_warehouses_parity(left_db=db_inc, right_db=db_full, settings=settings)
    assert parity.ok, parity.diffs
