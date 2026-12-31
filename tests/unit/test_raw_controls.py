"""Unit tests for public test suite (independent raw controls against hand-authored literals)."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from travel_dwh.checks.raw import (
    compare_group_maps,
    compute_raw_controls_from_directories,
)
from travel_dwh.config import resolve_repo_root

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"
EXPECTED_DIR = REPO_ROOT / "tests" / "expected"


def _load_expected(filename: str) -> dict[str, object]:
    return json.loads((EXPECTED_DIR / filename).read_text(encoding="utf-8"))
@pytest.mark.unit
def test_raw_controls_match_golden_a_literals() -> None:
    """Verify independent raw controls recover every literal figure and group table for A."""
    expected = _load_expected("golden_A.json")
    report = compute_raw_controls_from_directories([("A", GOLDEN_DIR / "A")])
    assert report.ok, report.findings

    exp_summary = expected["summary"]
    assert isinstance(exp_summary, dict)
    for key, exp_val in exp_summary.items():
        assert report.summary[key] == exp_val, f"Mismatch on A summary.{key}"

    assert report.dimension_counts == expected["dimension_counts"]

    # Booking economics exact match
    exp_econ = {r["booking_id"]: r for r in expected["booking_economics"]}  # type: ignore[index]
    assert compare_group_maps(
        {(k,): v for k, v in exp_econ.items()},
        {(k,): v for k, v in report.booking_economics.items()},
        relation="int_booking_economics",
    ) == []

    # Serving mart group maps exact bidirectional match
    exp_cohort = {
        (r["booking_date_utc"], r["origin"], r["destination"], r["airline_code"]): {
            k: r[k] for k in ("booking_count", "paid_count", "paid_cents", "refund_cents", "net_cents", "refunded_paid_count")
        }
        for r in expected["mart_booking_cohort_daily"]  # type: ignore[index]
    }
    assert compare_group_maps(exp_cohort, report.cohort_daily, relation="mart_booking_cohort_daily") == []

    exp_cash = {
        (r["transaction_date_utc"], r["method"]): {
            k: r[k] for k in ("capture_cents", "refund_cents", "net_flow_cents", "successful_refund_count", "resolution_seconds")
        }
        for r in expected["mart_cashflow_daily"]  # type: ignore[index]
    }
    assert compare_group_maps(exp_cash, report.cashflow_daily, relation="mart_cashflow_daily") == []

    exp_pay = {
        (r["attempt_date_utc"], r["method"]): {
            k: r[k] for k in ("attempt_count", "success_count", "failed_count", "captured_cents")
        }
        for r in expected["mart_payment_daily"]  # type: ignore[index]
    }
    assert compare_group_maps(exp_pay, report.payment_daily, relation="mart_payment_daily") == []

    exp_flt = {
        (r["flight_date_local"], r["origin"], r["destination"], r["airline_code"]): {
            k: r[k] for k in ("flight_count", "cancelled_count", "diverted_count", "eligible_count", "delayed_count")
        }
        for r in expected["mart_flight_daily"]  # type: ignore[index]
    }
    assert compare_group_maps(exp_flt, report.flight_daily, relation="mart_flight_daily") == []

    exp_impact = {(r["booking_id"],): r for r in expected["mart_refund_impact"]}  # type: ignore[index]
    assert compare_group_maps(
        exp_impact,
        {(k,): v for k, v in report.refund_impact.items()},
        relation="mart_refund_impact",
    ) == []
@pytest.mark.unit
def test_raw_controls_match_golden_b_with_p2_replay_and_late_r3() -> None:
    """Verify B keeps P2 counted once, applies late R3 to 1 Jan cohort and 10 Jan cashflow."""
    expected = _load_expected("golden_B.json")
    report = compute_raw_controls_from_directories([("A", GOLDEN_DIR / "A"), ("B", GOLDEN_DIR / "B")])
    assert report.ok, report.findings

    b_pay = report.accounting[("B", "payments")]
    assert (b_pay.physical_rows, b_pay.accepted_unique, b_pay.replay_rows, b_pay.conflict_rows) == (1, 0, 1, 0)
    b_ref = report.accounting[("B", "refunds")]
    assert (b_ref.physical_rows, b_ref.accepted_unique, b_ref.replay_rows, b_ref.conflict_rows) == (1, 1, 0, 0)

    exp_summary = expected["summary"]
    assert isinstance(exp_summary, dict)
    for key, exp_val in exp_summary.items():
        if key == "method_attempts":
            continue
        assert report.summary[key] == exp_val, f"Mismatch on B summary.{key}"

    # Verify zero cashflow row on receipt date 2025-01-13
    assert all(day != "2025-01-13" for day, _ in report.cashflow_daily)

    exp_cash = {
        (r["transaction_date_utc"], r["method"]): {
            k: r[k] for k in ("capture_cents", "refund_cents", "net_flow_cents", "successful_refund_count", "resolution_seconds")
        }
        for r in expected["mart_cashflow_daily"]  # type: ignore[index]
    }
    assert compare_group_maps(exp_cash, report.cashflow_daily, relation="mart_cashflow_daily") == []
@pytest.mark.unit
def test_raw_controls_catch_c_over_refund_and_accept_c2_exact_cap() -> None:
    """Verify C fails exclusively with T10 OVER_REFUND on P2, while C2 passes at net 25000."""
    exp_c = _load_expected("golden_C.json")
    report_c = compute_raw_controls_from_directories(
        [("A", GOLDEN_DIR / "A"), ("B", GOLDEN_DIR / "B"), ("C", GOLDEN_DIR / "C")]
    )
    assert not report_c.ok
    assert len(report_c.findings) == 1
    finding = report_c.findings[0]
    assert finding.check_id == exp_c["check_id"]
    assert finding.reason_code == exp_c["reason_code"]
    assert finding.key == exp_c["offending_payment_id"]
    assert finding.expected == exp_c["captured_cents"]
    assert finding.observed == exp_c["attempted_cumulative_refund_cents"]

    exp_c2 = _load_expected("golden_C2.json")
    report_c2 = compute_raw_controls_from_directories(
        [("A", GOLDEN_DIR / "A"), ("B", GOLDEN_DIR / "B"), ("C2", GOLDEN_DIR / "C2")]
    )
    assert report_c2.ok, report_c2.findings
    assert report_c2.summary["k02_net_cents"] == exp_c2["summary"]["k02_net_cents"]  # type: ignore[index]
    assert report_c2.summary["effective_refund_cents"] == exp_c2["summary"]["effective_refund_cents"]  # type: ignore[index]
    assert report_c2.booking_economics["B1"]["net_cents"] == 0
    assert report_c2.summary["k08_hours"] == 2.5
    assert report_c2.cashflow_daily[("2025-01-14", "CARD")]["net_flow_cents"] == -7000
@pytest.mark.unit
def test_swapped_group_mutation_caught_despite_identical_grand_total() -> None:
    """Prove grouped controls catch misallocation between days even when portfolio total is unchanged."""
    report = compute_raw_controls_from_directories([("A", GOLDEN_DIR / "A"), ("B", GOLDEN_DIR / "B")])
    mutated = {k: dict(v) for k, v in report.cohort_daily.items()}
    key_jan1 = ("2025-01-01", "JFK", "ORD", "AX")
    key_jan3 = ("2025-01-03", "LAX", "SEA", "BY")
    mutated[key_jan1]["net_cents"] -= 1000
    mutated[key_jan3]["net_cents"] += 1000

    # Portfolio grand totals are still identical (32000 == 32000)
    assert sum(v["net_cents"] for v in mutated.values()) == sum(v["net_cents"] for v in report.cohort_daily.values())

    diffs = compare_group_maps(report.cohort_daily, mutated, relation="mart_booking_cohort_daily")
    assert len(diffs) == 2
    assert {d.group_key for d in diffs} == {key_jan1, key_jan3}
    assert {d.delta for d in diffs} == {-1000, 1000}
@pytest.mark.unit
def test_identical_amounts_and_r3_1500_isolated_mutation(tmp_path: Path) -> None:
    """Verify two equal-value payments sum to 20000 cents and isolated R3=1500 gives net 31500."""
    edge = _load_expected("edge_cases.json")

    # 1) Equal-amount counterexample (T18): two distinct bookings capturing 10000 cents each
    eq_dir = tmp_path / "equal_amounts"
    eq_dir.mkdir()
    (eq_dir / "flights.csv").write_text(
        "flight_id,flight_date_local,airline_code,flight_no,origin,destination,scheduled_dep_hhmm,cancelled,diverted,arr_delay_min,arr_del15\n"
        "F1,2025-01-10,AX,0101,JFK,ORD,0900,false,false,0,false\n",
        encoding="utf-8",
    )
    (eq_dir / "customer_versions.csv").write_text(
        "customer_id,effective_from_utc,tier,home_market\n"
        "C1,2024-12-01T00:00:00Z,BASIC,US\n"
        "C2,2024-12-01T00:00:00Z,BASIC,US\n",
        encoding="utf-8",
    )
    (eq_dir / "promotions.csv").write_text("promo_id,promo_code,valid_from_utc,valid_to_utc\n", encoding="utf-8")
    (eq_dir / "bookings.csv").write_text(
        "booking_id,customer_id,flight_id,promo_id,booked_at_utc,list_cents,discount_cents,payable_cents,currency\n"
        "B1,C1,F1,,2025-01-01T09:00:00Z,10000,0,10000,USD\n"
        "B6,C2,F1,,2025-01-01T09:05:00Z,10000,0,10000,USD\n",
        encoding="utf-8",
    )
    (eq_dir / "payments.csv").write_text(
        "payment_id,booking_id,method,attempted_at_utc,status,requested_cents,captured_cents\n"
        "P2,B1,CARD,2025-01-01T09:01:00Z,SUCCEEDED,10000,10000\n"
        "P7,B6,CARD,2025-01-01T09:06:00Z,SUCCEEDED,10000,10000\n",
        encoding="utf-8",
    )
    (eq_dir / "refunds.csv").write_text(
        "refund_id,payment_id,requested_at_utc,resolved_at_utc,status,amount_cents\n", encoding="utf-8"
    )
    (eq_dir / "booking_events.csv").write_text(
        "event_id,booking_id,occurred_at_utc,event_type,sequence_no\n"
        "B1-1,B1,2025-01-01T09:00:00Z,CREATED,1\n"
        "B1-2,B1,2025-01-01T09:01:00Z,PAID,2\n"
        "B6-1,B6,2025-01-01T09:05:00Z,CREATED,1\n"
        "B6-2,B6,2025-01-01T09:06:00Z,PAID,2\n",
        encoding="utf-8",
    )
    eq_report = compute_raw_controls_from_directories([("EQ", eq_dir)])
    assert eq_report.ok, eq_report.findings
    assert eq_report.summary["k01_paid_cents"] == edge["equal_amount_counterexample"]["correct_capture_cents"]  # type: ignore[index]

    # 2) Isolated practice exercise copy: R3 changed from 1000 to 1500 cents
    copy_a = tmp_path / "practice" / "A"
    copy_b = tmp_path / "practice" / "B"
    shutil.copytree(GOLDEN_DIR / "A", copy_a)
    shutil.copytree(GOLDEN_DIR / "B", copy_b)
    (copy_b / "refunds.csv").write_text(
        "refund_id,payment_id,requested_at_utc,resolved_at_utc,status,amount_cents\n"
        "R3,P2,2025-01-10T19:00:00Z,2025-01-10T22:00:00Z,SUCCEEDED,1500\n",
        encoding="utf-8",
    )
    practice_report = compute_raw_controls_from_directories([("A", copy_a), ("B", copy_b)])
    assert practice_report.ok, practice_report.findings
    exp_prac = edge["independent_r3_1500_practice"]
    assert isinstance(exp_prac, dict)
    assert practice_report.summary["effective_refund_cents"] == exp_prac["effective_refund_cents"]
    assert practice_report.summary["k02_net_cents"] == exp_prac["k02_net_cents"]
    assert practice_report.summary["cohort_net_by_day"]["2025-01-01"] == exp_prac["cohort_jan01_net_cents"]
    assert practice_report.summary["k03_jan10_net_flow_cents"] == exp_prac["k03_jan10_net_flow_cents"]
