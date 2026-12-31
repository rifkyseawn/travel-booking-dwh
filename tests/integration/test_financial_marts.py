"""Integration tests for public test suite (financial serving marts: cohort, cashflow, and payment daily)."""

from __future__ import annotations

import json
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


def _build_all_marts(tmp_path: Path, batches: list[str], cutoff_utc: str, run_name: str):
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_dir = settings.dataset_dir("golden")
    identity = build_identity_document(
        dataset_id="golden",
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
def test_financial_marts_match_golden_a_and_b_literals_exactly(tmp_path: Path) -> None:
    """Verify cohort, cashflow (including negative 10 Jan, no 13 Jan receipt row), and payment marts on A and B."""
    for scenario, batches, cutoff, expected_file in [
        ("A", ["A"], "2025-01-13T00:00:00Z", "golden_A.json"),
        ("B", ["A", "B"], "2025-01-14T00:00:00Z", "golden_B.json"),
    ]:
        expected = json.loads((EXPECTED_DIR / expected_file).read_text(encoding="utf-8"))
        db, res = _build_all_marts(tmp_path / f"run_{scenario}", batches, cutoff, f"financial_{scenario}")
        assert res.returncode == 0, res.stdout + res.stderr
        assert res.skipped_nodes == ()
        assert res.failed_nodes == ()

        conn = duckdb.connect(str(db), read_only=True)
        try:
            cohort_rows = conn.execute(
                """
                SELECT CAST(booking_date_utc AS VARCHAR), origin, destination, airline_code,
                       booking_count, paid_count, paid_cents, refund_cents, net_cents, refunded_paid_count
                FROM marts.mart_booking_cohort_daily
                ORDER BY booking_date_utc, origin, destination, airline_code
                """
            ).fetchall()
            cohort_cols = [
                "booking_date_utc", "origin", "destination", "airline_code",
                "booking_count", "paid_count", "paid_cents", "refund_cents", "net_cents", "refunded_paid_count",
            ]
            assert [dict(zip(cohort_cols, r, strict=True)) for r in cohort_rows] == expected["mart_booking_cohort_daily"]

            cash_rows = conn.execute(
                """
                SELECT CAST(transaction_date_utc AS VARCHAR), method,
                       capture_cents, refund_cents, net_flow_cents, successful_refund_count, resolution_seconds
                FROM marts.mart_cashflow_daily
                ORDER BY transaction_date_utc, method
                """
            ).fetchall()
            cash_cols = [
                "transaction_date_utc", "method",
                "capture_cents", "refund_cents", "net_flow_cents", "successful_refund_count", "resolution_seconds",
            ]
            actual_cash = [dict(zip(cash_cols, r, strict=True)) for r in cash_rows]
            assert actual_cash == expected["mart_cashflow_daily"]
            # Confirm zero cashflow rows on receipt date 2025-01-13
            assert all(r["transaction_date_utc"] != "2025-01-13" for r in actual_cash)

            pay_rows = conn.execute(
                """
                SELECT CAST(attempt_date_utc AS VARCHAR), method,
                       attempt_count, success_count, failed_count, captured_cents
                FROM marts.mart_payment_daily
                ORDER BY attempt_date_utc, method
                """
            ).fetchall()
            pay_cols = ["attempt_date_utc", "method", "attempt_count", "success_count", "failed_count", "captured_cents"]
            assert [dict(zip(pay_cols, r, strict=True)) for r in pay_rows] == expected["mart_payment_daily"]
        finally:
            conn.close()
