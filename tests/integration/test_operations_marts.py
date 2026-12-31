"""Integration tests for public test suite (operations and impact marts: flight_daily and refund_impact)."""

from __future__ import annotations

import json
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
EXPECTED_DIR = REPO_ROOT / "tests" / "expected"


def _build_marts_from_root(tmp_path: Path, fixture_root: Path, batches: list[str], cutoff_utc: str, run_name: str):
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
    res = invoke_dbt(
        subcommand=["build"],
        invocation_name=f"build_{run_name}",
        run_dir=run_dir,
        profiles_dir=profiles_path.parent,
        settings=settings,
        dbt_vars={
            "cutoff_utc": cutoff_utc,
            "dataset_mode": "golden",
            "incremental_mode": False,
            "calendar_start": "2025-01-01",
            "calendar_end": "2025-01-13",
        },
    )
    return candidate_db, res
@pytest.mark.integration
def test_operations_and_impact_marts_golden_b_exact_and_repeat_c1(tmp_path: Path) -> None:
    """Confirm 3 golden legs, 4 impact rows, eligible=2, delayed=1, cancelled=1, and repeat customer C1=1/3."""
    expected = json.loads((EXPECTED_DIR / "golden_B.json").read_text(encoding="utf-8"))
    db, res = _build_marts_from_root(tmp_path / "run_b", GOLDEN_DIR, ["A", "B"], "2025-01-14T00:00:00Z", "operations_b")
    assert res.returncode == 0, res.stdout + res.stderr

    conn = duckdb.connect(str(db), read_only=True)
    try:
        flt_rows = conn.execute(
            """
            SELECT CAST(flight_date_local AS VARCHAR), origin, destination, airline_code,
                   flight_count, cancelled_count, diverted_count, eligible_count, delayed_count
            FROM marts.mart_flight_daily
            ORDER BY flight_date_local, origin, destination, airline_code
            """
        ).fetchall()
        flt_cols = [
            "flight_date_local", "origin", "destination", "airline_code",
            "flight_count", "cancelled_count", "diverted_count", "eligible_count", "delayed_count",
        ]
        assert [dict(zip(flt_cols, r, strict=True)) for r in flt_rows] == expected["mart_flight_daily"]

        imp_rows = conn.execute(
            """
            SELECT booking_id, customer_id, flight_id,
                   CAST(booking_date_utc AS VARCHAR), CAST(flight_date_local AS VARCHAR),
                   origin, destination, airline_code, outcome, paid_cents, refund_cents, has_refund
            FROM marts.mart_refund_impact
            ORDER BY booking_id
            """
        ).fetchall()
        imp_cols = [
            "booking_id", "customer_id", "flight_id", "booking_date_utc", "flight_date_local",
            "origin", "destination", "airline_code", "outcome", "paid_cents", "refund_cents", "has_refund",
        ]
        assert [dict(zip(imp_cols, r, strict=True)) for r in imp_rows] == expected["mart_refund_impact"]

        # Repeat customer rate K11 recomputed from stable customer_id on mart_refund_impact: 1/3 overall, 0/2 on Jan 1
        repeat_all = conn.execute(
            """
            WITH c AS (SELECT customer_id, COUNT(*) AS n FROM marts.mart_refund_impact GROUP BY customer_id)
            SELECT SUM(CASE WHEN n >= 2 THEN 1 ELSE 0 END), COUNT(*) FROM c
            """
        ).fetchone()
        assert repeat_all == (1, 3)

        repeat_jan1 = conn.execute(
            """
            WITH c AS (
                SELECT customer_id, COUNT(*) AS n
                FROM marts.mart_refund_impact
                WHERE booking_date_utc = DATE '2025-01-01'
                GROUP BY customer_id
            )
            SELECT SUM(CASE WHEN n >= 2 THEN 1 ELSE 0 END), COUNT(*) FROM c
            """
        ).fetchone()
        assert repeat_jan1 == (0, 2)
    finally:
        conn.close()
@pytest.mark.integration
def test_unbooked_cancelled_flight_and_zero_denominator_delay_rate(tmp_path: Path) -> None:
    """Confirm unbooked cancelled/diverted/unknown legs appear in mart_flight_daily and zero eligible yields NULL ratio (T15, T19)."""
    copy_root = tmp_path / "unbooked_ops"
    shutil.copytree(GOLDEN_DIR, copy_root)
    f_csv = copy_root / "A" / "flights.csv"
    f_csv.write_text(
        f_csv.read_text(encoding="utf-8")
        + "F_UNBOOKED_CANCEL,2025-01-13,BY,0999,BOS,JFK,1000,true,false,,\n"
        + "F_UNBOOKED_DIVERT,2025-01-13,BY,0998,BOS,JFK,1100,false,true,,\n"
        + "F_UNBOOKED_UNKNOWN,2025-01-13,BY,0997,BOS,JFK,1200,false,false,,\n",
        encoding="utf-8",
    )

    db, res = _build_marts_from_root(tmp_path / "run_u", copy_root, ["A"], "2025-01-13T00:00:00Z", "operations_unbooked")
    assert res.returncode == 0, res.stdout + res.stderr

    conn = duckdb.connect(str(db), read_only=True)
    try:
        # 2025-01-13 has 3 unbooked legs (1 cancelled, 1 diverted, 1 unknown) -> eligible_count = 0 -> delay rate NULL (T19!)
        row = conn.execute(
            """
            SELECT flight_count, cancelled_count, diverted_count, eligible_count, delayed_count,
                   CASE WHEN eligible_count = 0 THEN NULL ELSE CAST(delayed_count AS DOUBLE) / eligible_count END
            FROM marts.mart_flight_daily
            WHERE flight_date_local = DATE '2025-01-13'
            """
        ).fetchone()
        assert row == (3, 1, 1, 0, 0, None)
        # Paid impact rows still strictly 4 (unbooked legs never inflate impact)
        assert conn.execute("SELECT count(*) FROM marts.mart_refund_impact").fetchone()[0] == 4
    finally:
        conn.close()
