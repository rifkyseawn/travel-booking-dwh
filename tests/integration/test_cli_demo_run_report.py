"""Integration tests for public test suite (repeating demo, standalone C failure, practice fixture override, unowned export guard, report repair)."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_USAGE_OR_CONFIG,
    resolve_repo_root,
)
from travel_dwh.report.render import DASHBOARD_OWNERSHIP_MARKER, extract_embedded_payload

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _cli(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "travel_dwh.cli", *args],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
@pytest.mark.integration
def test_repeating_demo_unowned_export_guard_and_report_repair(tmp_path: Path) -> None:
    """Prove safe repeating demo, persistent release IDs, unowned export refusal, standalone C exit 3, and report repair."""
    data_root = tmp_path / "runtime_data"
    out_html = tmp_path / "demo_out" / "index.html"

    # 1) First demo invocation -> A -> B -> replay B (NO_OP) -> C rejected (T10 OVER_REFUND), B active!
    p1 = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "--output",
            str(out_html),
            "demo",
            "--json",
        ]
    )
    assert p1.returncode == EXIT_OK, p1.stderr
    d1 = json.loads(p1.stdout)
    assert d1["ok"] is True
    assert d1["repeat_demo_verified"] is False
    assert d1["active_generation"] == 2
    assert [s["batch_id"] for s in d1["steps"]] == ["A", "B", "B", "C"]
    assert d1["steps"][2]["status"] == "NO_OP"
    assert d1["steps"][3]["exit_code"] == EXIT_CONTRACT_OR_BUSINESS
    assert d1["steps"][3]["check_id"] == "T10"
    assert d1["steps"][3]["reason_code"] == "OVER_REFUND"
    assert out_html.is_file()
    b_release_id = d1["active_release_id"]
    b_digest = d1["business_digest"]

    # 2) Second demo invocation -> runs isolated temp rehearsal, proves digest equality, preserves owned release ID!
    p2 = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "--output",
            str(out_html),
            "demo",
            "--json",
        ]
    )
    assert p2.returncode == EXIT_OK, p2.stderr
    d2 = json.loads(p2.stdout)
    assert d2["ok"] is True
    assert d2["repeat_demo_verified"] is True
    assert d2["active_release_id"] == b_release_id
    assert d2["active_generation"] == 2
    assert d2["business_digest"] == b_digest

    # Embedded HTML must reference persistent owned B release ID, never a temporary rehearsal ID!
    payload = extract_embedded_payload(out_html.read_bytes())
    assert payload["active_release_id"] == b_release_id
    assert payload["health"]["latest_c_incident"]["batch_id"] == "C"
    assert payload["health"]["latest_c_incident"]["reason_code"] == "OVER_REFUND"

    # 3) Unowned / user-edited export file MUST NOT be overwritten!
    unowned_file = tmp_path / "user_edited.html"
    unowned_file.write_text("<html><body>User custom file without ownership marker</body></html>", encoding="utf-8")
    p_unowned = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "--output",
            str(unowned_file),
            "report",
            "--dataset",
            "golden",
            "--json",
        ]
    )
    assert p_unowned.returncode == EXIT_EXECUTION_OR_INTEGRITY
    assert "User custom file" in unowned_file.read_text(encoding="utf-8")

    # Even with marker present, manual user edit breaks recorded SHA-256 and must be refused!
    tampered_html = out_html.read_text(encoding="utf-8") + "\n<!-- manual user edit -->\n"
    out_html.write_text(tampered_html, encoding="utf-8")
    p_tamper = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "--output",
            str(out_html),
            "report",
            "--dataset",
            "golden",
        ]
    )
    assert p_tamper.returncode == EXIT_EXECUTION_OR_INTEGRITY
    assert "<!-- manual user edit -->" in out_html.read_text(encoding="utf-8")

    # 4) Report repair to a clean alternate path succeeds without rerunning inputs!
    repaired_html = tmp_path / "repaired" / "index.html"
    p_rep = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "--output",
            str(repaired_html),
            "report",
            "--dataset",
            "golden",
            "--json",
        ]
    )
    assert p_rep.returncode == EXIT_OK, p_rep.stderr
    assert repaired_html.is_file()
    assert DASHBOARD_OWNERSHIP_MARKER in repaired_html.read_text(encoding="utf-8")

    # 5) Standalone `run --mode golden --dataset golden --batch C` fails with exit code 3 T10 OVER_REFUND!
    p_c = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "run",
            "--mode",
            "golden",
            "--dataset",
            "golden",
            "--batch",
            "C",
            "--json",
        ]
    )
    assert p_c.returncode == EXIT_CONTRACT_OR_BUSINESS
    dc = json.loads(p_c.stdout)
    assert dc["steps"][0]["check_id"] == "T10"
    assert dc["steps"][0]["reason_code"] == "OVER_REFUND"
    assert dc["active_release_id"] == b_release_id
@pytest.mark.integration
def test_practice_fixture_override_guards_and_r3_1500_exercise(tmp_path: Path) -> None:
    """Prove --fixture-root refuses golden/original root and computes R3=1500 USD 315 net / USD 265 Jan 1 / -USD 35 Jan 10."""
    data_root = tmp_path / "var_practice"
    practice_fx = tmp_path / "golden_r3_1500"
    shutil.copytree(GOLDEN_DIR, practice_fx)
    b_refunds = practice_fx / "B" / "refunds.csv"
    b_refunds.write_text(
        b_refunds.read_text(encoding="utf-8").replace(",1000\n", ",1500\n"),
        encoding="utf-8",
    )

    # Guard 1: --fixture-root cannot target dataset 'golden'!
    p_bad_ds = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "run",
            "--mode",
            "golden",
            "--dataset",
            "golden",
            "--fixture-root",
            str(practice_fx),
            "--batch",
            "A",
        ]
    )
    assert p_bad_ds.returncode == EXIT_USAGE_OR_CONFIG

    # Guard 2: --fixture-root cannot point at the original tests/fixtures/golden directory!
    p_bad_orig = _cli(
        [
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "run",
            "--mode",
            "golden",
            "--dataset",
            "latihan15",
            "--fixture-root",
            str(GOLDEN_DIR),
            "--batch",
            "A",
        ]
    )
    assert p_bad_orig.returncode == EXIT_USAGE_OR_CONFIG

    # Run isolated practice exercise A then B -> net 31500, Jan 1 cohort 26500, Jan 10 cashflow -3500!
    for bid in ("A", "B"):
        proc = _cli(
            [
                "--data-root",
                str(data_root),
                "--disk-floor-gib",
                "0.0",
                "run",
                "--mode",
                "golden",
                "--dataset",
                "latihan15",
                "--fixture-root",
                str(practice_fx),
                "--batch",
                bid,
                "--json",
            ]
        )
        assert proc.returncode == EXIT_OK, proc.stderr

    lat_b = json.loads(proc.stdout)
    rel_db = data_root / "datasets" / "latihan15" / "releases" / lat_b["active_release_id"] / "warehouse.duckdb"
    conn = duckdb.connect(str(rel_db), read_only=True)
    try:
        net_all = int(conn.execute("SELECT SUM(net_cents) FROM marts.mart_booking_cohort_daily").fetchone()[0])
        ref_all = int(conn.execute("SELECT SUM(refund_cents) FROM marts.mart_booking_cohort_daily").fetchone()[0])
        jan1_net = int(
            conn.execute(
                "SELECT SUM(net_cents) FROM marts.mart_booking_cohort_daily WHERE booking_date_utc = DATE '2025-01-01'"
            ).fetchone()[0]
        )
        jan10_cash = int(
            conn.execute(
                "SELECT SUM(net_flow_cents) FROM marts.mart_cashflow_daily WHERE transaction_date_utc = DATE '2025-01-10'"
            ).fetchone()[0]
        )
    finally:
        conn.close()

    assert ref_all == 18500
    assert net_all == 31500
    assert jan1_net == 26500
    assert jan10_cash == -3500
