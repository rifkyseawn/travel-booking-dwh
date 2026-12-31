"""Integration tests: offline BigQuery Parquet serving package, schema mapping, negative cash, UTC, and no-DML checks."""

from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.runner import run_golden_batch
from travel_dwh.cli import main as cli_main
from travel_dwh.config import EXIT_OK, resolve_settings
from travel_dwh.report.cloud import (
    BIGQUERY_MAX_BYTES_BILLED_CAP,
    DUCKDB_TO_BIGQUERY_TYPE_MAP,
    map_duckdb_type_to_bigquery,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CLOUD_DIR = REPO_ROOT / "cloud"


@pytest.mark.cloud
def test_bigquery_offline_export_roundtrip_golden_b_types_negative_cash_and_utc(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Export golden B offline to BigQuery Parquet package and round-trip verify schemas, negative cash, UTC, and integer cents."""
    data_root = tmp_path / "var"
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(data_root)})
    assert run_golden_batch(dataset_id="golden", batch_id="A", settings=settings).ok
    assert run_golden_batch(dataset_id="golden", batch_id="B", settings=settings).ok

    code = cli_main(
        ["--data-root", str(data_root), "export", "--dataset", "golden", "--target", "bigquery", "--json"],
        repo_root=REPO_ROOT,
    )
    captured = capsys.readouterr()
    assert code == EXIT_OK, captured.err
    res = json.loads(captured.out)
    assert res["ok"] is True and res["target"] == "bigquery"

    export_dir = Path(res["export_dir"])
    manifest = json.loads(Path(res["manifest_path"]).read_text(encoding="utf-8"))
    assert manifest["sandbox_policy"]["dml_allowed"] is False
    assert manifest["sandbox_policy"]["billing_required"] is False
    assert manifest["sandbox_policy"]["maximum_bytes_billed_ceiling"] == BIGQUERY_MAX_BYTES_BILLED_CAP

    expected_ref = json.loads(
        (CLOUD_DIR / "examples" / "golden_b_export_manifest_example.json").read_text(encoding="utf-8")
    )["expected_golden_b_totals"]

    by_table = {t["table"]: t for t in manifest["tables"]}
    assert set(by_table.keys()) == set(expected_ref.keys())

    # Round-trip all 5 Parquet files through DuckDB and verify exact values, types, negative cash, and UTC timestamps!
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("SET TimeZone = 'UTC'")
        # 1) Cohort totals
        coh_pq = (export_dir / "mart_booking_cohort_daily.parquet").as_posix()
        coh_row = conn.execute(
            f"SELECT COUNT(*), SUM(booking_count), SUM(paid_count), SUM(paid_cents), SUM(refund_cents), SUM(net_cents) "
            f"FROM read_parquet('{coh_pq}')"
        ).fetchone()
        assert tuple(int(x) for x in coh_row) == (4, 5, 4, 50000, 18000, 32000)

        # Verify manifest row_count and integer totals match expected reference for all 5 tables
        for tbl_name, exp in expected_ref.items():
            actual_entry = by_table[tbl_name]
            assert actual_entry["row_count"] == exp["row_count"], f"{tbl_name} row_count mismatch"
            for k, v in exp.items():
                if k in ("row_count", "jan10_card_net_flow_cents"):
                    continue
                assert actual_entry["totals"][k] == v, f"{tbl_name}.{k} mismatch"

        # 2) Cashflow totals + negative days (-3000 on 2025-01-10 CARD, -15000 on 2025-01-11 WALLET)
        cash_pq = (export_dir / "mart_cashflow_daily.parquet").as_posix()
        jan10_card = conn.execute(
            f"SELECT net_flow_cents FROM read_parquet('{cash_pq}') "
            "WHERE transaction_date_utc = DATE '2025-01-10' AND method = 'CARD'"
        ).fetchone()[0]
        jan11_wallet = conn.execute(
            f"SELECT net_flow_cents FROM read_parquet('{cash_pq}') "
            "WHERE transaction_date_utc = DATE '2025-01-11' AND method = 'WALLET'"
        ).fetchone()[0]
        assert int(jan10_card) == -3000
        assert int(jan11_wallet) == -15000

        # 3) Payment partition example: synthetic keys only (no customer_id / PII), exact UTC timestamps, integer cents
        fact_pq = (export_dir / "fact_payments_partition_example.parquet").as_posix()
        cols = [r[0] for r in conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{fact_pq}')").fetchall()]
        assert "customer_id" not in cols
        assert "email" not in cols
        assert "attempt_date_utc" in cols and "attempted_at_utc" in cols
        ts_val = conn.execute(
            f"SELECT attempted_at_utc FROM read_parquet('{fact_pq}') WHERE payment_id = 'P2'"
        ).fetchone()[0]
        assert isinstance(ts_val, dt.datetime) and ts_val.tzinfo is not None
        assert ts_val.astimezone(dt.UTC) == dt.datetime(2025, 1, 1, 9, 2, 0, tzinfo=dt.UTC)

        # 4) Type map coverage across every exported column
        for tbl_entry in manifest["tables"]:
            for col in tbl_entry["schema"]:
                assert map_duckdb_type_to_bigquery(col["duckdb_type"]) == col["bigquery_type"]
                assert col["bigquery_type"] in set(DUCKDB_TO_BIGQUERY_TYPE_MAP.values())
    finally:
        conn.close()


@pytest.mark.cloud
def test_cloud_templates_contain_no_dml_no_credentials_and_enforce_partition_and_cost_cap() -> None:
    """Verify cloud/ DDL, queries, and README follow sandbox reload-only policy with 100 MiB cap and zero secrets."""
    ddl_text = (CLOUD_DIR / "ddl" / "bigquery_serving_tables.sql").read_text(encoding="utf-8")
    dry_run_text = (CLOUD_DIR / "queries" / "dry_run_partition_comparison.sql").read_text(encoding="utf-8")
    recon_text = (CLOUD_DIR / "queries" / "reconciliation_checks.sql").read_text(encoding="utf-8")
    readme_text = (CLOUD_DIR / "README.md").read_text(encoding="utf-8")

    # Partitioning & cost controls explicitly documented
    assert "PARTITION BY attempt_date_utc" in ddl_text
    assert "fact_payments_unpartitioned" in ddl_text and "fact_payments_partitioned" in ddl_text
    assert "BETWEEN DATE '2025-01-01' AND DATE '2025-01-03'" in dry_run_text
    assert "104857600" in readme_text and "100 MiB" in readme_text
    assert "--dry_run" in readme_text
    assert "NOT_RUN" in readme_text

    # Zero DML (MERGE / UPDATE / DELETE / INSERT INTO) in any executable SQL statement!
    for sql_name, sql_body in (
        ("ddl", ddl_text),
        ("dry_run", dry_run_text),
        ("reconciliation", recon_text),
    ):
        executable_sql = "\n".join(
            line for line in sql_body.splitlines() if not line.lstrip().startswith("--")
        )
        assert not re.search(r"\b(MERGE|UPDATE|DELETE|INSERT\s+INTO)\b", executable_sql, re.IGNORECASE), (
            f"Sandbox-forbidden DML found in {sql_name}"
        )

    # Zero real credential or private key patterns across cloud/
    for path in CLOUD_DIR.rglob("*"):
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            assert "PRIVATE KEY" not in text
            assert "AIza" not in text
            assert "ya29." not in text
