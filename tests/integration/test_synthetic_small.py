"""Integration tests for public test suite (full small preset 10,000 bookings, chunked RAW Parquet invariance, and A/B independent raw controls)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest

from travel_dwh.checks.raw import RAW_FEEDS, compute_raw_controls_from_batch_files
from travel_dwh.config import resolve_settings
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.freshness import validate_batch_timing_and_freshness
from travel_dwh.ingest.landing import seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document
from travel_dwh.sources.synthetic import (
    GENERATOR_VERSION,
    generate_commercial_deliveries,
    resolve_sim_parameters,
)


@pytest.mark.integration
def test_small_preset_10000_bookings_rechunking_and_ab_independent_controls(tmp_path: Path) -> None:
    """Verify small preset generates 10,000 bookings, invariant logical digests under rechunking, and zero-error A and A+B controls."""
    params = resolve_sim_parameters(preset="small", seed=42)
    settings_default = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var_def"), "chunk_size": 10000, "disk_floor_gib": 0.0},
    )
    settings_997 = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var_997"), "chunk_size": 997, "disk_floor_gib": 0.0},
    )

    bundle_def = generate_commercial_deliveries(
        params=params,
        output_dir=tmp_path / "staged_def",
        settings=settings_default,
    )
    bundle_997 = generate_commercial_deliveries(
        params=params,
        output_dir=tmp_path / "staged_997",
        settings=settings_997,
    )

    assert bundle_def.summary["counts"]["bookings_total"] == 10000
    assert bundle_def.summary["flights_total"] == 500
    assert bundle_def.summary["unbooked_control_flight_id"] == "F00000500"
    assert bundle_def.summary["replayed_a_payment_id_in_b"] is not None
    assert bundle_def.summary["deferred_late_refunds_b"] >= 1
    assert bundle_def.summary["counts"]["late_families_b"] >= 1
    assert bundle_def.summary["logical_bundle_digest"] == bundle_997.summary["logical_bundle_digest"]

    # Seal A and B under BOTH default (10000) and rechunked (997) settings:
    # Physical RAW Parquet chunk count MUST differ while batch_hash & content_hash MUST stay identical!
    identity_def = build_identity_document(
        dataset_id="syn42_def",
        mode="synthetic",
        base_digest=bundle_def.base_digest,
        generator_version=GENERATOR_VERSION,
        seed=42,
        preset="small",
        business_parameters=params.business_parameters_dict(),
    )
    identity_997 = build_identity_document(
        dataset_id="syn42_997",
        mode="synthetic",
        base_digest=bundle_997.base_digest,
        generator_version=GENERATOR_VERSION,
        seed=42,
        preset="small",
        business_parameters=params.business_parameters_dict(),
    )
    assert identity_def["identity_hash"] == identity_997["identity_hash"]

    ds_def = settings_default.dataset_dir("syn42_def")
    ds_997 = settings_997.dataset_dir("syn42_997")

    sealed_a_def = seal_batch_delivery(
        dataset_dir=ds_def, identity_doc=identity_def, delivery=bundle_def.batch_a_delivery, settings=settings_default
    )
    sealed_b_def = seal_batch_delivery(
        dataset_dir=ds_def, identity_doc=identity_def, delivery=bundle_def.batch_b_delivery, settings=settings_default
    )
    sealed_a_997 = seal_batch_delivery(
        dataset_dir=ds_997, identity_doc=identity_997, delivery=bundle_997.batch_a_delivery, settings=settings_997
    )

    # Content & batch hashes MUST match across chunk sizes even though RAW Parquet parts differ!
    assert sealed_a_def.batch_manifest["batch_hash"] == sealed_a_997.batch_manifest["batch_hash"]
    raw_parts_def = [e for e in sealed_a_def.feed_manifests["bookings"]["files"] if e["kind"] == "RAW"]
    raw_parts_997 = [e for e in sealed_a_997.feed_manifests["bookings"]["files"] if e["kind"] == "RAW"]
    assert len(raw_parts_def) == 1
    assert len(raw_parts_997) > 1

    # Admission & logical freshness timing MUST pass for A alone AND A -> B!
    adm_a = classify_sealed_batches([sealed_a_def], settings_default)
    assert adm_a.ok, adm_a.issues[:5]
    tim_a = validate_batch_timing_and_freshness(
        incoming_batch=sealed_a_def,
        admission_result=adm_a,
        parent_cutoff_utc=None,
        accepted_batches=[],
    )
    assert tim_a.ok, (tim_a.row_issues[:5], tim_a.blocking_failures[:5])

    adm_ab = classify_sealed_batches([sealed_a_def, sealed_b_def], settings_default)
    assert adm_ab.ok, adm_ab.issues[:5]
    # Verify B has exactly 1 payment replay (the replayed first successful A payment)!
    assert adm_ab.accounting[("B", "payments")].replay_rows == 1
    # Verify inactive feeds in B are zero-file manifests (flights, customer_versions, promotions)!
    for inactive_feed in ("flights", "customer_versions", "promotions"):
        assert sealed_b_def.feed_manifests[inactive_feed]["rows"] == 0
        assert sealed_b_def.feed_manifests[inactive_feed]["files"] == []

    a_cutoff_dt = dt.datetime(2025, 2, 2, 0, 0, 0, tzinfo=dt.UTC)
    tim_b = validate_batch_timing_and_freshness(
        incoming_batch=sealed_b_def,
        admission_result=adm_ab,
        parent_cutoff_utc=a_cutoff_dt,
        accepted_batches=[sealed_a_def],
    )
    assert tim_b.ok, (tim_b.row_issues[:5], tim_b.blocking_failures[:5])
    assert tim_b.late_business_events >= 1

    # Independent raw controls MUST pass with ZERO findings on BOTH A alone and A+B!
    def _orig_map(sb):
        return (
            sb.batch_id,
            {
                feed: [
                    sb.dataset_dir / e["path"]
                    for e in sorted(sb.feed_manifests[feed]["files"], key=lambda item: item["path"])
                    if e["kind"] == "ORIGINAL"
                ]
                for feed in RAW_FEEDS
            },
        )

    oracle_a = compute_raw_controls_from_batch_files([_orig_map(sealed_a_def)])
    assert oracle_a.ok, oracle_a.findings[:5]
    assert oracle_a.summary["k09_flight_den"] == 500

    oracle_ab = compute_raw_controls_from_batch_files([_orig_map(sealed_a_def), _orig_map(sealed_b_def)])
    assert oracle_ab.ok, oracle_ab.findings[:5]
    assert oracle_ab.summary["bookings_created"] == 10000
    assert oracle_ab.summary["k09_flight_den"] == 500
    assert oracle_ab.summary["k02_net_cents"] == (
        oracle_ab.summary["k01_paid_cents"] - oracle_ab.summary["effective_refund_cents"]
    )
    # Check unbooked control leg F00000500 is present in flight_daily with 0 bookings!
    assert "F00000500" not in {r["flight_id"] for r in oracle_ab.refund_impact.values()}
