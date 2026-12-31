""" regression tests: benchmark protocol guards (no-op, parity, predicate, incomplete) + end-to-end smoke."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from travel_dwh.benchmark import (
    BenchmarkProtocolError,
    TrialRecord,
    _summarize_pair,
    run_benchmark_suite,
    verify_arm_parity,
    verify_predicate_equivalence,
    verify_q2_state_not_noop,
)
from travel_dwh.config import EXIT_OK, resolve_settings

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.regression
def test_benchmark_protocol_guards_reject_noop_parity_predicate_and_incomplete_trials() -> None:
    """Verify benchmark controls: reject no-op Q2, reject mismatched parity/predicates, flag <3 measured runs incomplete."""
    # 1) No-op detection on Q2
    with pytest.raises(BenchmarkProtocolError, match="no-op") as e_noop_zero:
        verify_q2_state_not_noop(active_a_digest="aaa", full_b_digest="bbb", changed_keys=0)
    assert e_noop_zero.value.reason_code == "NO_OP_TRIAL"

    with pytest.raises(BenchmarkProtocolError) as e_noop_same:
        verify_q2_state_not_noop(active_a_digest="aaa", full_b_digest="aaa", changed_keys=10)
    assert e_noop_same.value.reason_code == "NO_OP_TRIAL"

    # 2) Parity mismatch blocks any speedup claim
    with pytest.raises(BenchmarkProtocolError) as e_par:
        verify_arm_parity(
            pair="Q1",
            baseline_rows=100,
            baseline_digest="abc123",
            candidate_rows=100,
            candidate_digest="def456",
        )
    assert e_par.value.reason_code == "PARITY_MISMATCH"

    # 3) Predicate mismatch blocks timing
    with pytest.raises(BenchmarkProtocolError) as e_pred:
        verify_predicate_equivalence(
            pair="Q3",
            baseline_window=("2025-01-01", "2025-01-07"),
            candidate_window=("2025-01-01", "2025-01-08"),
        )
    assert e_pred.value.reason_code == "PREDICATE_MISMATCH"

    # 4) Fewer than 3 measured runs per arm marks summary incomplete
    two_trials = [
        TrialRecord("Q1", "baseline", 1, "AB", 10.0, None, 50, "h1", None, 0, "PASS"),
        TrialRecord("Q1", "candidate", 1, "AB", 2.0, None, 50, "h1", None, 0, "PASS"),
        TrialRecord("Q1", "baseline", 2, "BA", 11.0, None, 50, "h1", None, 0, "PASS"),
        TrialRecord("Q1", "candidate", 2, "BA", 2.5, None, 50, "h1", None, 0, "PASS"),
    ]
    summary_inc = _summarize_pair(
        pair="Q1", window_start="2025-01-01", window_end="2025-01-31", trials=two_trials, min_measured=3
    )
    assert summary_inc.complete is False
    assert summary_inc.reason_code == "INCOMPLETE_TRIALS"


@pytest.mark.regression
def test_benchmark_suite_end_to_end_smoke_with_three_pairs_plans_and_parity(tmp_path: Path) -> None:
    """Run all three pairs (Q1, Q2, Q3) with 1 warm-up + 3 alternating trials on bounded synthetic bundle and inspect artifacts."""
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var")})
    res = run_benchmark_suite(
        preset="small",
        seed=42,
        settings=settings,
        repetitions=3,
        mart_strategy="p1_partition_replace",
        booking_target_override=300,
        customer_pool_override=60,
        synthetic_legs_override=40,
    )
    assert res.ok and res.complete and res.exit_code == EXIT_OK

    # Inspect persisted artifact tree under latest/
    for rel in (
        "environment.json",
        "trials.csv",
        "parity.json",
        "summary.md",
        "plans/q1_baseline.txt",
        "plans/q1_mart.txt",
        "plans/q3_unpartitioned.txt",
        "plans/q3_partitioned.txt",
    ):
        assert (res.latest_dir / rel).is_file(), f"Missing benchmark artifact: {rel}"

    env_doc = json.loads((res.latest_dir / "environment.json").read_text(encoding="utf-8"))
    assert "uncontrolled warm" in env_doc["cache_caveat"].lower()
    assert env_doc["entity_counts"]["bookings"] == 300

    parity_doc = json.loads((res.latest_dir / "parity.json").read_text(encoding="utf-8"))
    assert parity_doc["complete"] is True and parity_doc["all_valid"] is True
    for pair in ("Q1", "Q2", "Q3"):
        pinfo = parity_doc["pairs"][pair]
        assert pinfo["parity_ok"] is True
        assert pinfo["complete"] is True
        assert pinfo["baseline_median_ms"] > 0
        assert pinfo["candidate_median_ms"] > 0
        assert pinfo["speedup_ratio"] > 0

    # Confirm trials.csv has exact header and 3 pairs * (2 warm-ups + 6 measured) = 24 rows with alternating AB/BA/AB!
    with (res.latest_dir / "trials.csv").open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 24
    q1_orders = [r["order"] for r in rows if r["pair"] == "Q1" and r["variant"] == "baseline" and r["status"] == "PASS"]
    assert q1_orders == ["AB", "BA", "AB"]
