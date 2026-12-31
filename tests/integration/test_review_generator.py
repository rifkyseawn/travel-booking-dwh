"""Integration tests for public test suite (17-item automated review, missing benchmark/lineage NOT_RUN, and C incident FAIL)."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import pytest

from travel_dwh.config import EXIT_OK, resolve_repo_root, resolve_settings
from travel_dwh.report.review import generate_dataset_review

REPO_ROOT = resolve_repo_root()


def _parse_section_statuses(md_text: str) -> tuple[dict[str, str], dict[str, str]]:
    """Extract {item_id: status} maps for Section 1 (approved) and Section 2 (rejected)."""
    parts = md_text.split("## Section 2")
    assert len(parts) == 2, "Review markdown must contain both Section 1 and Section 2"
    row_re = re.compile(r"^\|\s*(\d{2})\s*\|[^|]+\|\s*\*\*([A-Z_]+)\*\*\s*\|", flags=re.MULTILINE)
    sec1 = {m.group(1): m.group(2) for m in row_re.finditer(parts[0])}
    sec2 = {m.group(1): m.group(2) for m in row_re.finditer(parts[1])}
    return sec1, sec2
@pytest.mark.integration
def test_17_item_review_detects_missing_lineage_and_benchmark_and_c_incident(tmp_path: Path) -> None:
    """Prove both sections contain IDs 01-17, missing benchmark/catalog -> NOT_RUN (never PASS), and C fails T10 OVER_REFUND."""
    data_root = tmp_path / "var_review"
    out_html = tmp_path / "out_review" / "index.html"

    # Run golden demo cleanly into isolated temp root.
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "travel_dwh.cli",
            "--data-root",
            str(data_root),
            "--disk-floor-gib",
            "0.0",
            "--output",
            str(out_html),
            "demo",
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == EXIT_OK, proc.stderr

    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(data_root), "disk_floor_gib": 0.0},
    )
    review_path = generate_dataset_review(
        dataset_id="golden",
        settings=settings,
        write_public_example=False,
    )
    md = review_path.read_text(encoding="utf-8")
    sec1, sec2 = _parse_section_statuses(md)

    expected_ids = {f"{i:02d}" for i in range(1, 18)}
    assert set(sec1.keys()) == expected_ids
    assert set(sec2.keys()) == expected_ids

    # Section 1 (approved A -> B): core technical gates PASS, item 02 MANUAL, item 15 NOT_RUN (no benchmark yet)!
    assert sec1["01"] == "PASS"
    assert sec1["02"] == "MANUAL"
    assert sec1["03"] == "PASS"
    assert sec1["04"] == "PASS"
    assert sec1["05"] == "PASS"
    assert sec1["06"] == "PASS"
    assert sec1["08"] == "PASS"
    assert sec1["13"] == "PASS"
    assert "paid_cents=50000, refund_cents=18000, net_cents=32000" in md
    assert sec1["15"] == "NOT_RUN"  # Missing benchmark MUST NOT be PASS!
    assert sec1["16"] == "NOT_RUN"  # verify --compare-full has not been run in this isolated tmp_root yet!

    # Section 2 (rejected C): items 01 and 13 MUST be FAIL with T10 OVER_REFUND evidence, and skipped downstream items NOT_RUN!
    assert sec2["01"] == "FAIL"
    assert sec2["05"] == "NOT_RUN"
    assert sec2["13"] == "FAIL"
    assert "OVER_REFUND" in md
    assert "T10" in md

    # Remove dbt catalog.json from active B run -> items 06 and 08 MUST turn NOT_RUN (NEVER PASS)!
    ds_dir = settings.dataset_dir("golden")
    catalogs = list((ds_dir / "runs").glob("*/evidence/dbt/03_docs/catalog.json"))
    assert len(catalogs) >= 1
    for c_file in catalogs:
        c_file.unlink()

    review_after = generate_dataset_review(
        dataset_id="golden",
        settings=settings,
        write_public_example=False,
    )
    sec1_after, _ = _parse_section_statuses(review_after.read_text(encoding="utf-8"))
    assert sec1_after["06"] == "NOT_RUN"
    assert sec1_after["08"] == "NOT_RUN"

    # Also ensure zero host absolute paths leaked into the generated review!
    assert "/home/" not in review_after.read_text(encoding="utf-8")
    assert "tmp/pytest" not in review_after.read_text(encoding="utf-8")
