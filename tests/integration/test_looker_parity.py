"""Integration tests: Looker Studio visual field map, separate date roles, K11 suppression, and golden B Parquet parity."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.runner import run_golden_batch
from travel_dwh.config import resolve_settings
from travel_dwh.report.cloud import export_bigquery_package

REPO_ROOT = Path(__file__).resolve().parents[2]
CLOUD_DIR = REPO_ROOT / "cloud"


@pytest.mark.cloud
def test_looker_parity_field_map_and_golden_b_checkpoints_resolve_against_exported_parquet(
    tmp_path: Path,
) -> None:
    """Validate every Looker Studio visual field, date role, ratio formula, and signed cash checkpoint against exported Parquet."""
    data_root = tmp_path / "var"
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(data_root)})
    assert run_golden_batch(dataset_id="golden", batch_id="A", settings=settings).ok
    assert run_golden_batch(dataset_id="golden", batch_id="B", settings=settings).ok

    export_res = export_bigquery_package(dataset_id="golden", settings=settings)
    assert export_res.ok and export_res.export_dir is not None

    manifest = json.loads(export_res.manifest_path.read_text(encoding="utf-8"))
    schema_by_table = {
        tbl["table"]: {col["name"]: col["bigquery_type"] for col in tbl["schema"]}
        for tbl in manifest["tables"]
    }

    parity_spec = json.loads(
        (CLOUD_DIR / "examples" / "looker_parity_golden_b.json").read_text(encoding="utf-8")
    )
    assert parity_spec["live_connector_status"] == "NOT_RUN"
    assert parity_spec["billing_account_required_for_live_connector"] is True
    suppressed_ids = {item["metric_id"] for item in parity_spec["suppressed_metrics"]}
    assert "K11" in suppressed_ids

    conn = duckdb.connect(":memory:")
    try:
        conn.execute("SET TimeZone = 'UTC'")

        # 1) Every visual's table, date_role, filter dimensions, and required fields must exist in exported Parquet!
        date_roles_seen: dict[str, set[str]] = {}
        for visual in parity_spec["visuals"]:
            tbl = visual["table"]
            assert tbl in schema_by_table, f"Unknown serving table {tbl}"
            tbl_cols = schema_by_table[tbl]

            date_role = visual["date_role"]
            assert date_role in tbl_cols and tbl_cols[date_role] == "DATE", (
                f"{visual['visual_id']} date_role {date_role} must be a DATE column on {tbl}"
            )
            date_roles_seen.setdefault(tbl, set()).add(date_role)

            for dim in visual["filter_dimensions"]:
                assert dim in tbl_cols, f"Filter dimension {dim} missing in {tbl}"
            for fld in visual["required_fields"]:
                assert fld in tbl_cols, f"Required field {fld} missing in {tbl}"

            pq_posix = (export_res.export_dir / f"{tbl}.parquet").as_posix()
            if "formula_sql" in visual:
                observed = int(
                    conn.execute(
                        f"SELECT {visual['formula_sql']} FROM read_parquet('{pq_posix}')"
                    ).fetchone()[0]
                )
                assert observed == visual["expected_golden_b"], (
                    f"{visual['visual_id']}: expected {visual['expected_golden_b']}, got {observed}"
                )
            elif "numerator_sql" in visual:
                num, den = conn.execute(
                    f"SELECT {visual['numerator_sql']}, {visual['denominator_sql']} "
                    f"FROM read_parquet('{pq_posix}')"
                ).fetchone()
                assert int(num) == visual["expected_golden_b_numerator"]
                assert int(den) == visual["expected_golden_b_denominator"]
            elif "expected_golden_b_top_route" in visual:
                top_row = conn.execute(
                    f"SELECT origin, destination, SUM(paid_cents) AS paid_cents "
                    f"FROM read_parquet('{pq_posix}') "
                    "GROUP BY origin, destination "
                    "ORDER BY paid_cents DESC, origin ASC, destination ASC LIMIT 1"
                ).fetchone()
                exp_top = visual["expected_golden_b_top_route"]
                assert (top_row[0], top_row[1], int(top_row[2])) == (
                    exp_top["origin"],
                    exp_top["destination"],
                    exp_top["paid_cents"],
                )

        # Confirm strictly one date role per table (no cross-date conflation!)
        assert date_roles_seen == {
            "mart_booking_cohort_daily": {"booking_date_utc"},
            "mart_cashflow_daily": {"transaction_date_utc"},
            "mart_payment_daily": {"attempt_date_utc"},
            "mart_flight_daily": {"flight_date_local"},
        }

        # 2) Evaluate all explicit golden B comparison points (K01=$500, K02=$320, K03 Jan 10 CARD=-$30, Jan 11 WALLET=-$150)
        assert len(parity_spec["golden_b_comparison_points"]) >= 3
        for cp in parity_spec["golden_b_comparison_points"]:
            pq_posix = (export_res.export_dir / f"{cp['table']}.parquet").as_posix()
            val = int(
                conn.execute(
                    f"SELECT {cp['expr_sql']} FROM read_parquet('{pq_posix}') WHERE {cp['where_sql']}"
                ).fetchone()[0]
            )
            assert val == cp["expected_cents"], f"{cp['checkpoint_id']}: expected {cp['expected_cents']}, got {val}"
    finally:
        conn.close()


@pytest.mark.cloud
def test_looker_spec_documents_billing_caveat_k11_suppression_and_manual_live_checklist() -> None:
    """Confirm cloud/looker.md enforces billing caveat, K11 suppression, no cross-date blends, and golden B checkpoints."""
    looker_text = (CLOUD_DIR / "looker.md").read_text(encoding="utf-8")

    assert "NOT_RUN" in looker_text
    assert "billing account" in looker_text.lower()
    assert "K11" in looker_text and "Suppress" in looker_text
    assert "booking_date_utc" in looker_text
    assert "transaction_date_utc" in looker_text
    assert "attempt_date_utc" in looker_text
    assert "flight_date_local" in looker_text
    assert "$500.00" in looker_text
    assert "$320.00" in looker_text
    assert "-$30.00" in looker_text
    assert "104857600" in looker_text
