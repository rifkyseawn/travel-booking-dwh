"""Integration tests for public test suite (dbt binding, macros, staging/src views, and docs)."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.dbt import generate_run_profile, invoke_dbt, prepare_candidate_db
from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.contracts import FEED_NAMES
from travel_dwh.identity import UTC, dimension_sk
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"
@pytest.mark.integration
def test_dbt_parse_build_docs_on_golden_a_and_b_in_spaced_path(tmp_path: Path) -> None:
    """Run parse, build, and docs on golden A+B under a spaced path; verify counts, hashes, and settings."""
    spaced_data_root = tmp_path / "run root with spaces" / "var"
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(spaced_data_root), "disk_floor_gib": 0.0},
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

    sealed_a = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "A"),
        settings=settings,
    )
    sealed_b = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "B"),
        settings=settings,
    )
    adm = classify_sealed_batches([sealed_a, sealed_b], settings)
    assert adm.ok, adm.issues

    run_dir = dataset_dir / "runs" / "run_binding_ab"
    candidate_db, effective_settings = prepare_candidate_db(
        run_dir=run_dir,
        sealed_batches=[sealed_a, sealed_b],
        dispositions=adm.dispositions,
        settings=settings,
    )
    assert effective_settings["TimeZone"] == "UTC"
    assert effective_settings["threads"] == settings.duckdb_threads

    profiles_path = generate_run_profile(
        run_dir=run_dir,
        candidate_db=candidate_db,
        settings=settings,
    )
    profiles_dir = profiles_path.parent
    dbt_vars = {
        "cutoff_utc": "2025-01-14T00:00:00Z",
        "dataset_mode": "golden",
        "incremental_mode": False,
        "calendar_start": "2025-01-01",
        "calendar_end": "2025-01-13",
    }

    parse_res = invoke_dbt(
        subcommand=["parse"],
        invocation_name="01_parse",
        run_dir=run_dir,
        profiles_dir=profiles_dir,
        settings=settings,
        dbt_vars=dbt_vars,
    )
    assert parse_res.returncode == 0, parse_res.stdout + parse_res.stderr
    assert parse_res.manifest_path is not None and parse_res.manifest_path.is_file()

    build_res = invoke_dbt(
        subcommand=["build"],
        invocation_name="02_build_staging",
        run_dir=run_dir,
        profiles_dir=profiles_dir,
        settings=settings,
        dbt_vars=dbt_vars,
        select="staging",
    )
    assert build_res.returncode == 0, build_res.stdout + build_res.stderr
    assert build_res.skipped_nodes == ()
    assert build_res.failed_nodes == ()
    assert build_res.run_results_path is not None and build_res.run_results_path.is_file()

    docs_res = invoke_dbt(
        subcommand=["docs", "generate"],
        invocation_name="03_docs_generate",
        run_dir=run_dir,
        profiles_dir=profiles_dir,
        settings=settings,
        dbt_vars=dbt_vars,
    )
    assert docs_res.returncode == 0, docs_res.stdout + docs_res.stderr
    assert docs_res.catalog_path is not None and docs_res.catalog_path.is_file()
    catalog = json.loads(docs_res.catalog_path.read_text(encoding="utf-8"))
    assert "nodes" in catalog

    # Reopen closed candidate read-only to verify physical stg_* counts, unique src_* counts, and canonical keys.
    conn = duckdb.connect(str(candidate_db), read_only=True)
    try:
        conn.execute("SET TimeZone = 'UTC'")
        expected_stg_counts = {
            "flights": 3,
            "customer_versions": 5,
            "promotions": 1,
            "bookings": 5,
            "payments": 7,  # 6 in A + 1 P2 replay in B
            "refunds": 4,  # 3 in A + 1 R3 in B
            "booking_events": 11,
        }
        expected_src_counts = {
            "flights": 3,
            "customer_versions": 5,
            "promotions": 1,
            "bookings": 5,
            "payments": 6,  # P2 replay excluded from src_payments
            "refunds": 4,
            "booking_events": 11,
        }
        for feed in FEED_NAMES:
            stg_n = conn.execute(f"SELECT count(*) FROM staging.stg_{feed}").fetchone()[0]
            src_n = conn.execute(f"SELECT count(*) FROM staging.src_{feed}").fetchone()[0]
            assert stg_n == expected_stg_counts[feed], f"stg_{feed} count mismatch"
            assert src_n == expected_src_counts[feed], f"src_{feed} count mismatch"

        # Verify canonical key vector agreement between Python and DuckDB SQL on src_customer_versions.
        cv_pk = conn.execute(
            "SELECT customer_version_pk, sha256(CAST(to_json(['dim_customer', customer_id, "
            "strftime(effective_from_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%S.%fZ')]) AS VARCHAR)) "
            "FROM staging.src_customer_versions WHERE customer_id = 'C1' AND tier = 'GOLD'"
        ).fetchone()
        assert cv_pk is not None
        assert cv_pk[0] == '["C1","2025-01-03T09:00:00.000000Z"]'
        assert cv_pk[1] == dimension_sk("dim_customer", "C1", dt.datetime(2025, 1, 3, 9, 0, 0, tzinfo=UTC))
    finally:
        conn.close()
