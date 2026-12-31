"""Integration tests for public test suite (booking economics, zero-attempt bookings, multiple refunds, and SCD2)."""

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


def _build_intermediate(tmp_path: Path, fixture_root: Path, batches: list[str], cutoff_utc: str, run_name: str):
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
        select="staging dimensions facts intermediate",
    )
    return candidate_db, res
@pytest.mark.integration
def test_booking_economics_golden_a_and_b_match_expected_literals(tmp_path: Path) -> None:
    """Confirm 5 economics rows on A (net 33000) and B (net 32000 with multiple refunds on B1), B4 retained, SCD2 exact."""
    exp_a = json.loads((EXPECTED_DIR / "golden_A.json").read_text(encoding="utf-8"))
    db_a, res_a = _build_intermediate(tmp_path / "run_a", GOLDEN_DIR, ["A"], "2025-01-13T00:00:00Z", "economics_a")
    assert res_a.returncode == 0, res_a.stdout + res_a.stderr
    assert res_a.skipped_nodes == ()

    conn = duckdb.connect(str(db_a), read_only=True)
    try:
        rows = conn.execute(
            """
            SELECT
                e.booking_id, e.paid_cents, e.refund_cents, e.net_cents,
                e.attempt_count, e.success_count, e.refund_count, e.resolution_seconds,
                e.paid_flag, e.has_refund, e.last_event_type, c.tier, p.promo_code
            FROM intermediate.int_booking_economics e
            JOIN facts.fact_bookings b ON e.booking_id = b.booking_id
            JOIN dimensions.dim_customer c ON b.customer_sk = c.customer_sk
            JOIN dimensions.dim_promotion p ON b.promo_sk = p.promo_sk
            ORDER BY e.booking_id
            """
        ).fetchall()
    finally:
        conn.close()

    assert len(rows) == 5
    cols = [
        "booking_id", "paid_cents", "refund_cents", "net_cents",
        "attempt_count", "success_count", "refund_count", "resolution_seconds",
        "paid_flag", "has_refund", "last_event_type", "tier_at_booking", "promo_code",
    ]
    actual_a = [dict(zip(cols, r, strict=True)) for r in rows]
    assert actual_a == exp_a["booking_economics"]
    assert sum(r["net_cents"] for r in actual_a) == 33000

    # Also verify B (multiple refunds R1 + R3 on B1 -> capture stays 10000, refund 3000, net 7000, total 32000)
    exp_b = json.loads((EXPECTED_DIR / "golden_B.json").read_text(encoding="utf-8"))
    db_b, res_b = _build_intermediate(tmp_path / "run_b", GOLDEN_DIR, ["A", "B"], "2025-01-14T00:00:00Z", "economics_b")
    assert res_b.returncode == 0, res_b.stdout + res_b.stderr
    conn_b = duckdb.connect(str(db_b), read_only=True)
    try:
        rows_b = conn_b.execute(
            """
            SELECT
                e.booking_id, e.paid_cents, e.refund_cents, e.net_cents,
                e.attempt_count, e.success_count, e.refund_count, e.resolution_seconds,
                e.paid_flag, e.has_refund, e.last_event_type, c.tier, p.promo_code
            FROM intermediate.int_booking_economics e
            JOIN facts.fact_bookings b ON e.booking_id = b.booking_id
            JOIN dimensions.dim_customer c ON b.customer_sk = c.customer_sk
            JOIN dimensions.dim_promotion p ON b.promo_sk = p.promo_sk
            ORDER BY e.booking_id
            """
        ).fetchall()
    finally:
        conn_b.close()
    actual_b = [dict(zip(cols, r, strict=True)) for r in rows_b]
    assert actual_b == exp_b["booking_economics"]
    assert sum(r["paid_cents"] for r in actual_b) == 50000
    assert sum(r["net_cents"] for r in actual_b) == 32000
@pytest.mark.integration
def test_booking_with_zero_attempts_retained_with_zeros(tmp_path: Path) -> None:
    """Confirm an EXPIRED booking with zero payment attempts survives in int_booking_economics with zero values."""
    zero_att_root = tmp_path / "zero_attempts"
    shutil.copytree(GOLDEN_DIR, zero_att_root)
    (zero_att_root / "A" / "bookings.csv").write_text(
        (zero_att_root / "A" / "bookings.csv").read_text(encoding="utf-8")
        + "B6,C4,F3,,2025-01-03T10:00:00Z,8000,0,8000,USD\n",
        encoding="utf-8",
    )
    (zero_att_root / "A" / "booking_events.csv").write_text(
        (zero_att_root / "A" / "booking_events.csv").read_text(encoding="utf-8")
        + "B6-1,B6,2025-01-03T10:00:00Z,CREATED,1\n"
        + "B6-2,B6,2025-01-03T10:10:00Z,EXPIRED,2\n",
        encoding="utf-8",
    )

    db, res = _build_intermediate(tmp_path / "run_z", zero_att_root, ["A"], "2025-01-13T00:00:00Z", "economics_zero")
    assert res.returncode == 0, res.stdout + res.stderr
    conn = duckdb.connect(str(db), read_only=True)
    try:
        b6 = conn.execute(
            "SELECT paid_cents, refund_cents, net_cents, attempt_count, success_count, paid_flag, has_refund, last_event_type "
            "FROM intermediate.int_booking_economics WHERE booking_id = 'B6'"
        ).fetchone()
        assert b6 == (0, 0, 0, 0, 0, False, False, "EXPIRED")
    finally:
        conn.close()
