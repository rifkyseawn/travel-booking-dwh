"""Integration tests for public test suite (conformed dimensions, SCD2 boundary, sentinel, and negative gates)."""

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


def _build_dimensions_for_fixture(tmp_path: Path, fixture_root: Path, run_name: str):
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
    sealed_a = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity,
        delivery=load_golden_batch_delivery(fixture_root, "A"),
        settings=settings,
    )
    adm = classify_sealed_batches([sealed_a], settings)
    assert adm.ok, adm.issues

    run_dir = dataset_dir / "runs" / run_name
    candidate_db, _ = prepare_candidate_db(
        run_dir=run_dir,
        sealed_batches=[sealed_a],
        dispositions=adm.dispositions,
        settings=settings,
    )
    profiles_path = generate_run_profile(
        run_dir=run_dir,
        candidate_db=candidate_db,
        settings=settings,
    )
    dbt_vars = {
        "cutoff_utc": "2025-01-13T00:00:00Z",
        "dataset_mode": "golden",
        "incremental_mode": False,
        "calendar_start": "2025-01-01",
        "calendar_end": "2025-01-12",
    }
    res = invoke_dbt(
        subcommand=["build"],
        invocation_name="build_dims",
        run_dir=run_dir,
        profiles_dir=profiles_path.parent,
        settings=settings,
        dbt_vars=dbt_vars,
        select="staging dimensions test_t05_date_spine_continuity test_t12_customer_scd2_intervals test_t12_booking_asof_customer_coverage test_t13_promotion_validity_and_coverage",
    )
    return candidate_db, res
@pytest.mark.integration
def test_conformed_dimensions_golden_a_scd2_boundary_and_sentinel(tmp_path: Path) -> None:
    """Confirm all six dimensions build cleanly, B1 maps BASIC, B5 maps GOLD, and NO_PROMO sentinel exists."""
    candidate_db, res = _build_dimensions_for_fixture(tmp_path, GOLDEN_DIR, "run_dimensions_ok")
    assert res.returncode == 0, res.stdout + res.stderr
    assert res.skipped_nodes == ()
    assert res.failed_nodes == ()

    conn = duckdb.connect(str(candidate_db), read_only=True)
    try:
        conn.execute("SET TimeZone = 'UTC'")
        assert conn.execute("SELECT count(*) FROM dimensions.dim_customer").fetchone()[0] == 5
        assert conn.execute("SELECT count(DISTINCT customer_id) FROM dimensions.dim_customer").fetchone()[0] == 4
        assert conn.execute("SELECT count(*) FROM dimensions.dim_airline").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM dimensions.dim_airport").fetchone()[0] == 5
        assert conn.execute("SELECT count(*) FROM dimensions.dim_promotion").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM dimensions.dim_payment_method").fetchone()[0] == 2

        # Verify exact boundary lookup for B1 (BASIC) and B5 (GOLD at exact 2025-01-03 09:00:00Z)
        # plus 1 microsecond before C1 transition -> BASIC!
        rows = conn.execute(
            """
            SELECT b.booking_id, c.tier
            FROM staging.src_bookings b
            JOIN dimensions.dim_customer c
              ON b.customer_id = c.customer_id
             AND b.booked_at_utc >= c.valid_from_utc
             AND (c.valid_to_utc IS NULL OR b.booked_at_utc < c.valid_to_utc)
            WHERE b.booking_id IN ('B1', 'B5')
            ORDER BY b.booking_id
            """
        ).fetchall()
        assert rows == [("B1", "BASIC"), ("B5", "GOLD")]

        pre_boundary = conn.execute(
            """
            SELECT tier FROM dimensions.dim_customer
            WHERE customer_id = 'C1'
              AND TIMESTAMPTZ '2025-01-03 08:59:59.999999+00' >= valid_from_utc
              AND (valid_to_utc IS NULL OR TIMESTAMPTZ '2025-01-03 08:59:59.999999+00' < valid_to_utc)
            """
        ).fetchall()
        assert pre_boundary == [("BASIC",)]

        # Verify sentinel NO_PROMO has null bounds
        sentinel = conn.execute(
            "SELECT promo_id, promo_code, valid_from_utc, valid_to_utc "
            "FROM dimensions.dim_promotion WHERE promo_id = 'NO_PROMO'"
        ).fetchone()
        assert sentinel == ("NO_PROMO", "NO_PROMO", None, None)

        # Verify continuous date spine covers Dec 1 2024 through Jan 12 2025 without gaps (43 days)
        date_count, min_d, max_d = conn.execute(
            "SELECT count(*), min(date_day), max(date_day) FROM dimensions.dim_date"
        ).fetchone()
        assert str(min_d) == "2024-12-01"
        assert str(max_d) == "2025-01-12"
        assert date_count == 43
    finally:
        conn.close()
@pytest.mark.integration
def test_missing_customer_predecessor_and_orphan_promo_block_t12_t13(tmp_path: Path) -> None:
    """Confirm missing initial C1 version fails T12 and expired/orphan promo fails T13."""
    # 1) Missing predecessor for C1 (remove 2024-12-01 BASIC version -> B1 on Jan 1 has 0 matches!)
    no_pred_root = tmp_path / "no_predecessor"
    shutil.copytree(GOLDEN_DIR, no_pred_root)
    (no_pred_root / "A" / "customer_versions.csv").write_text(
        "customer_id,effective_from_utc,tier,home_market\n"
        "C1,2025-01-03T09:00:00Z,GOLD,US\n"
        "C2,2024-12-01T00:00:00Z,BASIC,US\n"
        "C3,2024-12-01T00:00:00Z,BASIC,US\n"
        "C4,2024-12-01T00:00:00Z,BASIC,US\n",
        encoding="utf-8",
    )
    _, res_pred = _build_dimensions_for_fixture(tmp_path / "run_pred", no_pred_root, "run_dimensions_no_pred")
    assert res_pred.returncode != 0
    assert any("test_t12_booking_asof_customer_coverage" in n for n in res_pred.failed_nodes)

    # 2) Orphan/expired promo on B1 (change PR1 to nonexistent PR999)
    orphan_promo_root = tmp_path / "orphan_promo"
    shutil.copytree(GOLDEN_DIR, orphan_promo_root)
    b_csv = orphan_promo_root / "A" / "bookings.csv"
    b_csv.write_text(b_csv.read_text(encoding="utf-8").replace(",PR1,", ",PR999,"), encoding="utf-8")
    _, res_promo = _build_dimensions_for_fixture(tmp_path / "run_promo", orphan_promo_root, "run_dimensions_orphan_promo")
    assert res_promo.returncode != 0
    assert any("test_t13_promotion_validity_and_coverage" in n for n in res_promo.failed_nodes)
