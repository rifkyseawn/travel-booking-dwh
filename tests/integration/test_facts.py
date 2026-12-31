"""Integration tests for public test suite (five atomic facts, unbooked leg, and C OVER_REFUND failure)."""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.dbt import generate_run_profile, invoke_dbt, prepare_candidate_db
from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _build_facts(tmp_path: Path, fixture_root: Path, batches: list[str], cutoff_utc: str, run_name: str):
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
        "calendar_end": "2025-01-14",
    }
    res = invoke_dbt(
        subcommand=["build"],
        invocation_name=f"build_{run_name}",
        run_dir=run_dir,
        profiles_dir=profiles_path.parent,
        settings=settings,
        dbt_vars=dbt_vars,
        select="staging dimensions facts",
    )
    return candidate_db, res
@pytest.mark.integration
def test_atomic_facts_golden_a_and_unbooked_leg_with_delay_edges(tmp_path: Path) -> None:
    """Confirm A fact counts match oracle, plus unbooked legs and delay boundary values (-5, 14, 15, diverted, null)."""
    copy_root = tmp_path / "golden_plus_legs"
    shutil.copytree(GOLDEN_DIR, copy_root)
    # Add unbooked legs exercising -5 (early), 14 (on-time boundary), 15 (delayed boundary), diverted, unknown null delay.
    flt_csv = copy_root / "A" / "flights.csv"
    flt_csv.write_text(
        flt_csv.read_text(encoding="utf-8")
        + "F4,2025-01-12,BY,0202,SEA,LAX,1500,false,false,-5,false\n"
        + "F5,2025-01-12,BY,0203,SEA,LAX,1600,false,false,14,false\n"
        + "F6,2025-01-12,BY,0204,SEA,LAX,1700,false,false,15,true\n"
        + "F7,2025-01-12,BY,0205,SEA,LAX,1800,false,true,,\n"
        + "F8,2025-01-12,BY,0206,SEA,LAX,1900,false,false,,\n",
        encoding="utf-8",
    )

    candidate_db, res = _build_facts(tmp_path / "run_ok", copy_root, ["A"], "2025-01-13T00:00:00Z", "facts_a")
    assert res.returncode == 0, res.stdout + res.stderr
    assert res.skipped_nodes == ()
    assert res.failed_nodes == ()

    conn = duckdb.connect(str(candidate_db), read_only=True)
    try:
        assert conn.execute("SELECT count(*) FROM facts.fact_flight_operations").fetchone()[0] == 8
        assert conn.execute("SELECT count(*) FROM facts.fact_bookings").fetchone()[0] == 5
        assert conn.execute("SELECT count(*) FROM facts.fact_payments").fetchone()[0] == 6
        assert conn.execute("SELECT count(*) FROM facts.fact_refunds").fetchone()[0] == 3
        assert conn.execute("SELECT count(*) FROM facts.fact_booking_status_events").fetchone()[0] == 11

        outcomes = dict(
            conn.execute(
                "SELECT flight_id, (outcome, eligible_arrival, delayed_arrival) "
                "FROM facts.fact_flight_operations ORDER BY flight_id"
            ).fetchall()
        )
        assert outcomes["F1"] == ("DELAYED", True, True)
        assert outcomes["F2"] == ("CANCELLED", False, False)
        assert outcomes["F3"] == ("ON_TIME", True, False)
        assert outcomes["F4"] == ("ON_TIME", True, False)  # -5 min early
        assert outcomes["F5"] == ("ON_TIME", True, False)  # 14 min boundary
        assert outcomes["F6"] == ("DELAYED", True, True)   # 15 min boundary
        assert outcomes["F7"] == ("DIVERTED", False, False)
        assert outcomes["F8"] == ("UNKNOWN", False, False)

        # Verify failed refund R_FAIL has effective_refund_cents=0 while preserving amount_cents=500
        r_fail = conn.execute(
            "SELECT status, amount_cents, effective_refund_cents, resolution_seconds "
            "FROM facts.fact_refunds WHERE refund_id = 'R_FAIL'"
        ).fetchone()
        assert r_fail == ("FAILED", 500, 0, 3600)
    finally:
        conn.close()
@pytest.mark.integration
def test_isolated_golden_c_stops_on_t10_over_refund_with_traceable_p2(tmp_path: Path) -> None:
    """Confirm isolated A+B+C fails exclusively on test_t10_over_refund_cap identifying P2 (11000 vs 10000)."""
    candidate_db, res = _build_facts(
        tmp_path / "run_c", GOLDEN_DIR, ["A", "B", "C"], "2025-01-15T00:00:00Z", "facts_c"
    )
    assert res.returncode != 0
    assert any("test_t10_over_refund_cap" in n for n in res.failed_nodes)
    assert len(res.failed_nodes) == 1

    conn = duckdb.connect(str(candidate_db), read_only=True)
    try:
        row = conn.execute(
            """
            SELECT p.payment_id, p.captured_cents, SUM(r.effective_refund_cents)
            FROM facts.fact_refunds r
            JOIN facts.fact_payments p ON r.payment_id = p.payment_id
            WHERE r.status = 'SUCCEEDED'
            GROUP BY p.payment_id, p.captured_cents
            HAVING SUM(r.effective_refund_cents) > p.captured_cents
            """
        ).fetchone()
        assert row == ("P2", 10000, 11000)
    finally:
        conn.close()
@pytest.mark.integration
def test_malformed_state_and_inconsistent_flight_flag_caught_by_t06_t14(tmp_path: Path) -> None:
    """Confirm reversed event state fails T06 and inconsistent arr_del15 fails T14."""
    bad_root = tmp_path / "bad_t06_t14"
    shutil.copytree(GOLDEN_DIR, bad_root)

    # Corrupt F1 arr_del15 from true to false despite arr_delay_min=30 -> T14
    f_csv = bad_root / "A" / "flights.csv"
    f_csv.write_text(f_csv.read_text(encoding="utf-8").replace(",30,true", ",30,false"), encoding="utf-8")

    # Add duplicate PAID event on B2 -> T06
    e_csv = bad_root / "A" / "booking_events.csv"
    e_csv.write_text(
        e_csv.read_text(encoding="utf-8") + "B2-3,B2,2025-01-01T10:02:00Z,PAID,3\n",
        encoding="utf-8",
    )

    _, res = _build_facts(tmp_path / "run_bad", bad_root, ["A"], "2025-01-13T00:00:00Z", "facts_bad")
    assert res.returncode != 0
    assert any("test_t06_booking_event_state_machine" in n for n in res.failed_nodes)
    assert any("test_t14_flight_operation_rules" in n for n in res.failed_nodes)
