"""Regression tests for public test suite (independent reconciliation, fan-out 600 vs 500, and equal-amount T18)."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.dbt import generate_run_profile, invoke_dbt, prepare_candidate_db
from travel_dwh.checks.reconcile import evaluate_fanout_demo, reconcile_candidate_against_raw
from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"
EXPECTED_DIR = REPO_ROOT / "tests" / "expected"


def _build_full_candidate(tmp_path: Path, fixture_root: Path, batches: list[str], cutoff_utc: str, run_name: str):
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
    adm = classify_sealed_batches(sealed, settings)
    assert adm.ok, adm.issues

    run_dir = dataset_dir / "runs" / run_name
    candidate_db, _ = prepare_candidate_db(
        run_dir=run_dir,
        sealed_batches=sealed,
        dispositions=adm.dispositions,
        settings=settings,
    )
    profiles_path = generate_run_profile(
        run_dir=run_dir,
        candidate_db=candidate_db,
        settings=settings,
    )
    dbt_vars = {
        "cutoff_utc": cutoff_utc,
        "dataset_mode": "golden",
        "incremental_mode": False,
        "calendar_start": "2025-01-01",
        "calendar_end": "2025-01-13",
    }
    build_res = invoke_dbt(
        subcommand=["build"],
        invocation_name=f"build_{run_name}",
        run_dir=run_dir,
        profiles_dir=profiles_path.parent,
        settings=settings,
        dbt_vars=dbt_vars,
    )
    assert build_res.returncode == 0, build_res.stdout + build_res.stderr
    assert build_res.skipped_nodes == ()
    return settings, sealed, run_dir, profiles_path.parent, candidate_db, dbt_vars
@pytest.mark.regression
def test_reconciliation_fanout_600_vs_500_exposures_and_perturbations(tmp_path: Path) -> None:
    """Prove full B reconciliation passes, fanout_demo yields 60000 vs 50000, and group perturbations are caught."""
    # Confirm fanout_demo lives exclusively under warehouse/analyses/, never under warehouse/models/.
    assert (REPO_ROOT / "warehouse" / "analyses" / "fanout_demo.sql").is_file()
    assert not list((REPO_ROOT / "warehouse" / "models").rglob("*fanout*"))

    settings, sealed, run_dir, profiles_dir, candidate_db, dbt_vars = _build_full_candidate(
        tmp_path / "run_b", GOLDEN_DIR, ["A", "B"], "2025-01-14T00:00:00Z", "reconcile_b"
    )

    # 1) Full independent reconciliation passes with zero discrepancies
    rec, _ = reconcile_candidate_against_raw(
        candidate_db=candidate_db, sealed_batches=sealed, settings=settings
    )
    assert rec.ok, rec.discrepancies
    assert rec.totals["oracle_paid_cents"] == 50000
    assert rec.totals["oracle_refund_cents"] == 18000
    assert rec.totals["oracle_net_cents"] == 32000

    # 2) Fan-out demonstration on B: bad LEFT JOIN = 60000 vs correct = 50000 (+10000 inflation!)
    fanout = evaluate_fanout_demo(candidate_db, settings)
    exp_b = json.loads((EXPECTED_DIR / "golden_B.json").read_text(encoding="utf-8"))
    assert fanout["bad_left_join_capture_cents"] == exp_b["fanout_demo"]["bad_left_join_capture_cents"] == 60000
    assert fanout["correct_capture_cents"] == exp_b["fanout_demo"]["correct_capture_cents"] == 50000
    assert fanout["inflation_cents"] == 10000
    assert fanout["correct_net_cents"] == 32000

    # 3) dbt docs generate resolves exposures and full lineage cleanly
    docs_res = invoke_dbt(
        subcommand=["docs", "generate"],
        invocation_name="docs_reconcile_b",
        run_dir=run_dir,
        profiles_dir=profiles_dir,
        settings=settings,
        dbt_vars=dbt_vars,
    )
    assert docs_res.returncode == 0, docs_res.stdout + docs_res.stderr
    assert docs_res.manifest_path is not None
    manifest = json.loads(docs_res.manifest_path.read_text(encoding="utf-8"))
    exposure_names = {v["name"] for v in manifest.get("exposures", {}).values()}
    assert exposure_names == {
        "dashboard_overview_tab",
        "dashboard_payments_refunds_tab",
        "dashboard_flight_operations_tab",
    }

    # 4) Perturbation A: swap 1000 cents between two cohort rows (leaving grand total 32000 unchanged!) -> caught!
    perturbed_db_1 = tmp_path / "perturbed_swap.duckdb"
    shutil.copyfile(candidate_db, perturbed_db_1)
    conn = duckdb.connect(str(perturbed_db_1))
    try:
        conn.execute(
            "UPDATE marts.mart_booking_cohort_daily SET net_cents = net_cents - 1000 WHERE booking_date_utc = DATE '2025-01-01'"
        )
        conn.execute(
            "UPDATE marts.mart_booking_cohort_daily SET net_cents = net_cents + 1000 WHERE booking_date_utc = DATE '2025-01-03'"
        )
        conn.execute("CHECKPOINT")
    finally:
        conn.close()
    rec_swap, _ = reconcile_candidate_against_raw(
        candidate_db=perturbed_db_1, sealed_batches=sealed, settings=settings
    )
    assert not rec_swap.ok
    swap_cohort_diffs = [d for d in rec_swap.discrepancies if d.relation == "mart_booking_cohort_daily"]
    assert len(swap_cohort_diffs) == 2
    assert {d.delta for d in swap_cohort_diffs} == {-1000, 1000}

    # 5) Perturbation B: remove one cashflow group -> caught as MISSING_IN_ACTUAL!
    perturbed_db_2 = tmp_path / "perturbed_delete.duckdb"
    shutil.copyfile(candidate_db, perturbed_db_2)
    conn2 = duckdb.connect(str(perturbed_db_2))
    try:
        conn2.execute("DELETE FROM marts.mart_cashflow_daily WHERE transaction_date_utc = DATE '2025-01-10'")
        conn2.execute("CHECKPOINT")
    finally:
        conn2.close()
    rec_del, _ = reconcile_candidate_against_raw(
        candidate_db=perturbed_db_2, sealed_batches=sealed, settings=settings
    )
    assert not rec_del.ok
    assert any(
        d.relation == "mart_cashflow_daily" and d.kind == "MISSING_IN_ACTUAL" and d.group_key == ("2025-01-10", "CARD")
        for d in rec_del.discrepancies
    )
@pytest.mark.regression
def test_t18_equal_amount_counterexample_proves_sum_distinct_is_wrong(tmp_path: Path) -> None:
    """Two distinct 10000-cent captures yield correct 20000 cents vs broken SUM(DISTINCT) 10000 cents."""
    eq_root = tmp_path / "eq_fixture"
    a_dir = eq_root / "A"
    a_dir.mkdir(parents=True)
    (a_dir / "delivery.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "batch_id": "A",
                "source_system": "GOLDEN",
                "cutoff_utc": "2025-01-13T00:00:00Z",
                "scheduled_at_utc": "2025-01-13T00:00:00Z",
                "delivered_at_utc": "2025-01-13T00:00:00Z",
                "received_at_utc": "2025-01-12T23:00:00Z",
                "period_start": "2025-01-01",
                "period_end": "2025-01-12",
                "replaces_batch_id": None,
            }
        ),
        encoding="utf-8",
    )
    (a_dir / "flights.csv").write_text(
        "flight_id,flight_date_local,airline_code,flight_no,origin,destination,scheduled_dep_hhmm,cancelled,diverted,arr_delay_min,arr_del15\n"
        "F1,2025-01-10,AX,0101,JFK,ORD,0900,false,false,0,false\n",
        encoding="utf-8",
    )
    (a_dir / "customer_versions.csv").write_text(
        "customer_id,effective_from_utc,tier,home_market\n"
        "C1,2024-12-01T00:00:00Z,BASIC,US\n"
        "C2,2024-12-01T00:00:00Z,BASIC,US\n",
        encoding="utf-8",
    )
    (a_dir / "promotions.csv").write_text("promo_id,promo_code,valid_from_utc,valid_to_utc\n", encoding="utf-8")
    (a_dir / "bookings.csv").write_text(
        "booking_id,customer_id,flight_id,promo_id,booked_at_utc,list_cents,discount_cents,payable_cents,currency\n"
        "B1,C1,F1,,2025-01-01T09:00:00Z,10000,0,10000,USD\n"
        "B6,C2,F1,,2025-01-01T09:05:00Z,10000,0,10000,USD\n",
        encoding="utf-8",
    )
    (a_dir / "payments.csv").write_text(
        "payment_id,booking_id,method,attempted_at_utc,status,requested_cents,captured_cents\n"
        "P2,B1,CARD,2025-01-01T09:01:00Z,SUCCEEDED,10000,10000\n"
        "P7,B6,CARD,2025-01-01T09:06:00Z,SUCCEEDED,10000,10000\n",
        encoding="utf-8",
    )
    (a_dir / "refunds.csv").write_text(
        "refund_id,payment_id,requested_at_utc,resolved_at_utc,status,amount_cents\n", encoding="utf-8"
    )
    (a_dir / "booking_events.csv").write_text(
        "event_id,booking_id,occurred_at_utc,event_type,sequence_no\n"
        "B1-1,B1,2025-01-01T09:00:00Z,CREATED,1\n"
        "B1-2,B1,2025-01-01T09:01:00Z,PAID,2\n"
        "B6-1,B6,2025-01-01T09:05:00Z,CREATED,1\n"
        "B6-2,B6,2025-01-01T09:06:00Z,PAID,2\n",
        encoding="utf-8",
    )

    settings, sealed, _, _, candidate_db, _ = _build_full_candidate(
        tmp_path / "run_eq", eq_root, ["A"], "2025-01-13T00:00:00Z", "reconcile_eq"
    )
    rec, _ = reconcile_candidate_against_raw(
        candidate_db=candidate_db, sealed_batches=sealed, settings=settings
    )
    assert rec.ok, rec.discrepancies
    fanout = evaluate_fanout_demo(candidate_db, settings)
    edge = json.loads((EXPECTED_DIR / "edge_cases.json").read_text(encoding="utf-8"))
    assert fanout["correct_capture_cents"] == edge["equal_amount_counterexample"]["correct_capture_cents"] == 20000
    assert fanout["incorrect_sum_distinct_capture_cents"] == edge["equal_amount_counterexample"]["incorrect_sum_distinct_cents"] == 10000
