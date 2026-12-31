""" regression tests: P1 whole affected day-partition replacement and disappearing-group cleanup."""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.dbt import (
    generate_run_profile,
    invoke_dbt,
    prepare_candidate_db,
)
from travel_dwh.batch.impact import compute_delta_impact_plan
from travel_dwh.batch.runner import run_golden_batch
from travel_dwh.checks.parity import compare_warehouses_parity
from travel_dwh.config import EXIT_CONTRACT_OR_BUSINESS, EXIT_OK, resolve_settings
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import (
    build_identity_document,
    compute_golden_base_digest,
    sha256_file,
)
from travel_dwh.publish.pointer import resolve_active_release

REPO_ROOT = Path(__file__).resolve().parents[2]
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


@pytest.mark.regression
def test_p1_partition_replace_golden_ab_matches_p0_and_full_and_preserves_active_on_c_failure(
    tmp_path: Path,
) -> None:
    """Golden A->B under p1_partition_replace matches p0_full and fresh full rebuild identically; C failure preserves B."""
    settings_p0 = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var_p0")})
    settings_p1 = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var_p1")})

    # Build golden A -> B under p0_full
    r_p0_a = run_golden_batch(dataset_id="golden", batch_id="A", settings=settings_p0, mart_strategy="p0_full")
    assert r_p0_a.ok and r_p0_a.exit_code == EXIT_OK
    r_p0_b = run_golden_batch(dataset_id="golden", batch_id="B", settings=settings_p0, mart_strategy="p0_full")
    assert r_p0_b.ok and r_p0_b.exit_code == EXIT_OK

    # Build golden A -> B under p1_partition_replace
    r_p1_a = run_golden_batch(
        dataset_id="golden", batch_id="A", settings=settings_p1, mart_strategy="p1_partition_replace"
    )
    assert r_p1_a.ok and r_p1_a.exit_code == EXIT_OK
    r_p1_b = run_golden_batch(
        dataset_id="golden", batch_id="B", settings=settings_p1, mart_strategy="p1_partition_replace"
    )
    assert r_p1_b.ok and r_p1_b.exit_code == EXIT_OK

    assert r_p1_b.business_digest == r_p0_b.business_digest

    active_p0 = resolve_active_release(settings_p0.dataset_dir("golden"))
    active_p1 = resolve_active_release(settings_p1.dataset_dir("golden"))
    assert active_p0 is not None and active_p1 is not None

    p0_db = active_p0[1].release_dir / "warehouse.duckdb"
    p1_db = active_p1[1].release_dir / "warehouse.duckdb"

    # Exact T22 bidirectional multiset parity between p0_full and p1_partition_replace across all 19 relations
    parity = compare_warehouses_parity(
        left_db=p0_db,
        right_db=p1_db,
        settings=settings_p1,
    )
    assert parity.ok and parity.diffs == []

    # Verify active B DB hash & business_digest remain untouched when batch C fails midway under p1_partition_replace
    db_hash_before = sha256_file(p1_db)
    r_p1_c = run_golden_batch(
        dataset_id="golden", batch_id="C", settings=settings_p1, mart_strategy="p1_partition_replace"
    )
    assert not r_p1_c.ok and r_p1_c.exit_code == EXIT_CONTRACT_OR_BUSINESS
    active_after_c = resolve_active_release(settings_p1.dataset_dir("golden"))
    assert active_after_c is not None
    assert active_after_c[0].release_id == active_p1[0].release_id
    assert active_after_c[0].generation == active_p1[0].generation
    assert sha256_file(active_after_c[1].release_dir / "warehouse.duckdb") == db_hash_before


@pytest.mark.regression
def test_p1_partition_replace_removes_vanished_sole_group_preserves_peers_and_handles_empty_recomputation(
    tmp_path: Path,
) -> None:
    """Move a sole flight off a day, preserve same-day peers, and handle 0-row empty partition deletion with exact T22 parity."""
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var")})

    # Prepare an isolated golden A copy with 4 extra unbooked legs:
    # - F_SOLE on 2025-01-05 (ONLY leg on 2025-01-05!)
    # - F_PEER_1 & F_PEER_2 on 2025-01-06 (two distinct carrier/route groups sharing 2025-01-06)
    # - F_UNTOUCHED on 2025-01-07 (must remain completely untouched)
    base_fx = tmp_path / "fx_base"
    shutil.copytree(GOLDEN_DIR, base_fx)
    flights_csv = base_fx / "A" / "flights.csv"
    base_flights_text = flights_csv.read_text(encoding="utf-8")
    extra_rows = (
        "F_SOLE,2025-01-05,AA,901,BOS,MIA,0800,false,false,0,false\n"
        "F_PEER_1,2025-01-06,AA,902,JFK,LAX,0900,false,false,5,false\n"
        "F_PEER_2,2025-01-06,UA,903,SFO,ORD,1000,false,false,25,true\n"
        "F_UNTOUCHED,2025-01-07,UA,904,ORD,JFK,1100,false,false,-2,false\n"
    )
    flights_csv.write_text(base_flights_text + extra_rows, encoding="utf-8")

    # 1) Build parent DB (state 1) from base_fx/A
    ds_parent = tmp_path / "ds_parent"
    id_parent = build_identity_document(
        dataset_id="parent",
        mode="golden",
        base_digest=compute_golden_base_digest(base_fx),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed_parent = seal_batch_delivery(
        dataset_dir=ds_parent,
        identity_doc=id_parent,
        delivery=load_golden_batch_delivery(base_fx, "A"),
        settings=settings,
    )
    adm_parent = classify_sealed_batches([sealed_parent], settings)

    parent_run_dir = tmp_path / "run_parent"
    parent_db, _ = prepare_candidate_db(
        run_dir=parent_run_dir,
        sealed_batches=[sealed_parent],
        dispositions=adm_parent.dispositions,
        settings=settings,
    )
    profile_parent = generate_run_profile(run_dir=parent_run_dir, candidate_db=parent_db, settings=settings)
    dbt_vars_full = {
        "cutoff_utc": "2025-01-13T00:00:00Z",
        "dataset_mode": "golden",
        "incremental_mode": False,
        "mart_strategy": "p1_partition_replace",
        "calendar_start": "2025-01-01",
        "calendar_end": "2025-01-13",
    }
    res_parent = invoke_dbt(
        subcommand=["build"],
        invocation_name="01_parent",
        run_dir=parent_run_dir,
        profiles_dir=profile_parent.parent,
        settings=settings,
        dbt_vars=dbt_vars_full,
        full_refresh=True,
    )
    assert res_parent.returncode == 0, res_parent.stdout + res_parent.stderr
    assert res_parent.failed_nodes == () and res_parent.skipped_nodes == ()
    parent_hash_before = sha256_file(parent_db)

    # 2) Case A: Move F_SOLE from 2025-01-05 -> 2025-01-06
    moved_fx = tmp_path / "fx_moved"
    shutil.copytree(base_fx, moved_fx)
    moved_flights_csv = moved_fx / "A" / "flights.csv"
    moved_flights_csv.write_text(
        moved_flights_csv.read_text(encoding="utf-8").replace(
            "F_SOLE,2025-01-05,AA,901,BOS,MIA,0800",
            "F_SOLE,2025-01-06,AA,901,BOS,MIA,0800",
        ),
        encoding="utf-8",
    )
    ds_moved = tmp_path / "ds_moved"
    id_moved = build_identity_document(
        dataset_id="moved",
        mode="golden",
        base_digest=compute_golden_base_digest(moved_fx),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed_moved = seal_batch_delivery(
        dataset_dir=ds_moved,
        identity_doc=id_moved,
        delivery=load_golden_batch_delivery(moved_fx, "A"),
        settings=settings,
    )
    adm_moved = classify_sealed_batches([sealed_moved], settings)
    plan_moved = compute_delta_impact_plan(
        run_id="run_moved",
        parent_db=parent_db,
        admission=adm_moved,
        delta_batch_ids=[],  # Auto-detected from old_state vs admission!
    )
    assert "F_SOLE" in plan_moved.impacted_flights
    assert plan_moved.impacted_flight_days == {"2025-01-05", "2025-01-06"}

    inc_moved_dir = tmp_path / "run_inc_moved"
    inc_moved_db, _ = prepare_candidate_db(
        run_dir=inc_moved_dir,
        sealed_batches=[sealed_moved],
        dispositions=adm_moved.dispositions,
        settings=settings,
        parent_release_db=parent_db,
        impact_rows=plan_moved.rows,
    )
    prof_inc_moved = generate_run_profile(run_dir=inc_moved_dir, candidate_db=inc_moved_db, settings=settings)
    dbt_vars_inc = {
        **dbt_vars_full,
        "incremental_mode": True,
        "mart_strategy": "p1_partition_replace",
    }
    res_inc_moved = invoke_dbt(
        subcommand=["build"],
        invocation_name="02_inc_moved",
        run_dir=inc_moved_dir,
        profiles_dir=prof_inc_moved.parent,
        settings=settings,
        dbt_vars=dbt_vars_inc,
        full_refresh=False,
    )
    assert res_inc_moved.returncode == 0, res_inc_moved.stdout + res_inc_moved.stderr
    assert res_inc_moved.failed_nodes == () and res_inc_moved.skipped_nodes == ()

    # Build fresh full reference for moved_fx and assert exact bidirectional T22 parity
    full_moved_dir = tmp_path / "run_full_moved"
    full_moved_db, _ = prepare_candidate_db(
        run_dir=full_moved_dir,
        sealed_batches=[sealed_moved],
        dispositions=adm_moved.dispositions,
        settings=settings,
    )
    prof_full_moved = generate_run_profile(run_dir=full_moved_dir, candidate_db=full_moved_db, settings=settings)
    res_full_moved = invoke_dbt(
        subcommand=["build"],
        invocation_name="03_full_moved",
        run_dir=full_moved_dir,
        profiles_dir=prof_full_moved.parent,
        settings=settings,
        dbt_vars=dbt_vars_full,
        full_refresh=True,
    )
    assert res_full_moved.returncode == 0, res_full_moved.stdout + res_full_moved.stderr

    parity_moved = compare_warehouses_parity(left_db=full_moved_db, right_db=inc_moved_db, settings=settings)
    assert parity_moved.ok and parity_moved.diffs == []

    # Inspect mart_flight_daily directly: 2025-01-05 vanished (0 rows), 2025-01-06 has all 3 groups, 2025-01-07 intact!
    conn = duckdb.connect(str(inc_moved_db), read_only=True)
    try:
        jan05_cnt = conn.execute(
            "SELECT COUNT(*) FROM marts.mart_flight_daily WHERE flight_date_local = DATE '2025-01-05'"
        ).fetchone()[0]
        jan06_routes = conn.execute(
            "SELECT origin, destination, airline_code, flight_count FROM marts.mart_flight_daily "
            "WHERE flight_date_local = DATE '2025-01-06' ORDER BY origin, destination"
        ).fetchall()
        jan07_cnt = conn.execute(
            "SELECT COUNT(*) FROM marts.mart_flight_daily WHERE flight_date_local = DATE '2025-01-07'"
        ).fetchone()[0]
    finally:
        conn.close()
    assert jan05_cnt == 0
    assert jan06_routes == [("BOS", "MIA", "AA", 1), ("JFK", "LAX", "AA", 1), ("SFO", "ORD", "UA", 1)]
    assert jan07_cnt == 1

    # 3) Case B: Pure empty recomputation — remove F_SOLE completely so impacted flight_days={'2025-01-05'} produces 0 rows!
    removed_fx = tmp_path / "fx_removed"
    shutil.copytree(base_fx, removed_fx)
    rem_csv = removed_fx / "A" / "flights.csv"
    rem_lines = [ln for ln in rem_csv.read_text(encoding="utf-8").splitlines() if not ln.startswith("F_SOLE,")]
    rem_csv.write_text("\n".join(rem_lines) + "\n", encoding="utf-8")

    ds_removed = tmp_path / "ds_removed"
    id_removed = build_identity_document(
        dataset_id="removed",
        mode="golden",
        base_digest=compute_golden_base_digest(removed_fx),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed_removed = seal_batch_delivery(
        dataset_dir=ds_removed,
        identity_doc=id_removed,
        delivery=load_golden_batch_delivery(removed_fx, "A"),
        settings=settings,
    )
    adm_removed = classify_sealed_batches([sealed_removed], settings)
    plan_removed = compute_delta_impact_plan(
        run_id="run_removed",
        parent_db=parent_db,
        admission=adm_removed,
        delta_batch_ids=[],
    )
    assert plan_removed.impacted_flight_days == {"2025-01-05"}

    inc_rem_dir = tmp_path / "run_inc_removed"
    inc_rem_db, _ = prepare_candidate_db(
        run_dir=inc_rem_dir,
        sealed_batches=[sealed_removed],
        dispositions=adm_removed.dispositions,
        settings=settings,
        parent_release_db=parent_db,
        impact_rows=plan_removed.rows,
    )
    # Remove F_SOLE from candidate fact_flight_operations before mart partition replace (0-row recomputation!)
    c_edit = duckdb.connect(str(inc_rem_db))
    try:
        c_edit.execute("DELETE FROM facts.fact_flight_operations WHERE flight_id = 'F_SOLE'")
    finally:
        c_edit.close()

    prof_inc_rem = generate_run_profile(run_dir=inc_rem_dir, candidate_db=inc_rem_db, settings=settings)
    res_inc_rem = invoke_dbt(
        subcommand=["build"],
        invocation_name="04_inc_removed",
        run_dir=inc_rem_dir,
        profiles_dir=prof_inc_rem.parent,
        settings=settings,
        dbt_vars=dbt_vars_inc,
        full_refresh=False,
    )
    assert res_inc_rem.returncode == 0, res_inc_rem.stdout + res_inc_rem.stderr
    assert res_inc_rem.failed_nodes == () and res_inc_rem.skipped_nodes == ()

    full_rem_dir = tmp_path / "run_full_removed"
    full_rem_db, _ = prepare_candidate_db(
        run_dir=full_rem_dir,
        sealed_batches=[sealed_removed],
        dispositions=adm_removed.dispositions,
        settings=settings,
    )
    prof_full_rem = generate_run_profile(run_dir=full_rem_dir, candidate_db=full_rem_db, settings=settings)
    res_full_rem = invoke_dbt(
        subcommand=["build"],
        invocation_name="05_full_removed",
        run_dir=full_rem_dir,
        profiles_dir=prof_full_rem.parent,
        settings=settings,
        dbt_vars=dbt_vars_full,
        full_refresh=True,
    )
    assert res_full_rem.returncode == 0, res_full_rem.stdout + res_full_rem.stderr

    parity_rem = compare_warehouses_parity(left_db=full_rem_db, right_db=inc_rem_db, settings=settings)
    assert parity_rem.ok and parity_rem.diffs == []

    # Active parent DB byte-identical throughout (never mutated!)
    assert sha256_file(parent_db) == parent_hash_before
