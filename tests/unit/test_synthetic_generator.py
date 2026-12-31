"""Unit tests for public test suite (sim-v2 draw vectors, chunk invariance, branches, caps, and parameter validation)."""

from __future__ import annotations

import csv
import hashlib
from pathlib import Path

import pytest

from travel_dwh.config import ConfigError, resolve_settings
from travel_dwh.sources.synthetic import (
    bts_route_base_fare,
    generate_commercial_deliveries,
    load_presets_config,
    load_staged_delivery_bundle,
    resolve_sim_parameters,
    sim_choice,
    sim_draw_u64,
    sim_int_inclusive,
    sim_weighted_choice,
)


@pytest.mark.unit
def test_sim_v2_fixed_draw_vectors_and_bts_route_fare() -> None:
    """Verify exact SHA-256 counter-based draw vectors against independent reference arithmetic."""
    # Independent vector 1: ["sim-v2",42,"bookings",1,"segment",0]
    raw_1 = b'["sim-v2",42,"bookings",1,"segment",0]'
    expected_u1 = int.from_bytes(hashlib.sha256(raw_1).digest()[:8], "big", signed=False)
    assert sim_draw_u64(42, "bookings", 1, "segment", 0) == expected_u1
    assert sim_choice(42, "bookings", 1, "segment", 10000, 0) == (expected_u1 * 10000) >> 64

    # Independent vector 2: ["sim-v2",42,"flights",1,"disruption",0]
    raw_2 = b'["sim-v2",42,"flights",1,"disruption",0]'
    expected_u2 = int.from_bytes(hashlib.sha256(raw_2).digest()[:8], "big", signed=False)
    assert sim_draw_u64(42, "flights", 1, "disruption", 0) == expected_u2
    assert sim_int_inclusive(42, "flights", 1, "arr_delay_min", 15, 120, 0) in range(15, 121)

    # Weighted boundary choice matches first cumulative weight strictly greater than slot.
    idx = sim_weighted_choice(42, "bookings", 1, "segment", [600, 900, 600], 0)
    slot = (expected_u1 * 2100) >> 64
    expected_idx = 0 if slot < 600 else (1 if slot < 1500 else 2)
    assert idx == expected_idx

    # BTS recognized routes vs unknown route Unicode arrow hash.
    assert bts_route_base_fare(42, "JFK", "ORD") == (21000, 140)
    assert bts_route_base_fare(42, "ORD", "BOS") == (16000, 100)
    assert bts_route_base_fare(42, "LAX", "SEA") == (18500, 130)
    assert bts_route_base_fare(42, "SEA", "LAX") == (17500, 90)
    raw_unk = '["sim-v2",42,"flights","ATL\u2192DFW","route_fare",0]'.encode()
    expected_unk = 12000 + ((int.from_bytes(hashlib.sha256(raw_unk).digest()[:8], "big") * 20001) >> 64)
    assert bts_route_base_fare(42, "ATL", "DFW") == (expected_unk, 100)
@pytest.mark.unit
def test_presets_bounds_validation_and_tag_registry() -> None:
    """Confirm presets.yml tag registry completeness and rejection of invalid simulator bounds."""
    cfg = load_presets_config()
    assert cfg["generator_version"] == "sim-v2"
    assert set(cfg["draw_tag_registry"].keys()) == {"flights", "customer_versions", "bookings", "refunds"}

    with pytest.raises(ConfigError):
        resolve_sim_parameters(preset="unknown_size")
    with pytest.raises(ConfigError):
        resolve_sim_parameters(seed=-1)
    with pytest.raises(ConfigError):
        resolve_sim_parameters(booking_target=0)
    with pytest.raises(ConfigError):
        resolve_sim_parameters(promo_pool=1, promotions_enabled=True)
    with pytest.raises(ConfigError):
        resolve_sim_parameters(promo_pool=2, promotions_enabled=False)
    with pytest.raises(ConfigError):
        resolve_sim_parameters(synthetic_legs=1)
@pytest.mark.unit
def test_chunk_size_invariance_seed_isolation_and_branch_edges(tmp_path: Path) -> None:
    """Prove identical logical outputs across chunk sizes 1, 997, and default; distinct seeds; empty segment & no-promo branches."""
    params = resolve_sim_parameters(
        preset="small",
        seed=42,
        booking_target=120,
        customer_pool=25,
        promo_pool=4,
        synthetic_legs=40,
    )
    bundles = {}
    for chunk_sz in (1, 997, 10000):
        s = resolve_settings(
            env={},
            cli_overrides={"data_root": str(tmp_path / f"v_{chunk_sz}"), "chunk_size": chunk_sz, "disk_floor_gib": 0.0},
        )
        bundles[chunk_sz] = generate_commercial_deliveries(
            params=params,
            output_dir=tmp_path / f"bundle_{chunk_sz}",
            settings=s,
        )

    assert bundles[1].summary["logical_bundle_digest"] == bundles[997].summary["logical_bundle_digest"]
    assert bundles[1].summary["logical_bundle_digest"] == bundles[10000].summary["logical_bundle_digest"]
    assert bundles[1].summary["file_sha256"] == bundles[10000].summary["file_sha256"]

    # Reloading pending B from disk reproduces exact delivery without redrawing!
    reloaded = load_staged_delivery_bundle(bundle_dir=bundles[10000].bundle_dir)
    assert reloaded.summary["logical_bundle_digest"] == bundles[10000].summary["logical_bundle_digest"]

    # Different seed -> distinct logical digest!
    params_43 = resolve_sim_parameters(
        preset="small",
        seed=43,
        booking_target=120,
        customer_pool=25,
        promo_pool=4,
        synthetic_legs=40,
    )
    s43 = resolve_settings(env={}, cli_overrides={"data_root": str(tmp_path / "v43"), "disk_floor_gib": 0.0})
    b43 = generate_commercial_deliveries(params=params_43, output_dir=tmp_path / "bundle_43", settings=s43)
    assert b43.summary["logical_bundle_digest"] != bundles[10000].summary["logical_bundle_digest"]

    # Empty segments (customer_pool=6 -> only digits 1..6 occasional exist) + promotions disabled!
    params_edge = resolve_sim_parameters(
        preset="small",
        seed=42,
        booking_target=60,
        customer_pool=6,
        promo_pool=0,
        synthetic_legs=10,
        promotions_enabled=False,
    )
    b_edge = generate_commercial_deliveries(params=params_edge, output_dir=tmp_path / "bundle_edge", settings=s43)
    assert b_edge.summary["segment_bookings"] == {"occasional": 60}
    assert b_edge.summary["counts"].get("promo_redeemed", 0) == 0
    # Verify unbooked control leg F00000010 has zero bookings across A and B!
    assert b_edge.summary["unbooked_control_flight_id"] == "F00000010"
    for b_dir in (b_edge.batch_a_dir, b_edge.batch_b_dir):
        with (b_dir / "bookings.csv").open("r", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                assert row["flight_id"] != "F00000010"
                assert row["promo_id"] == ""
                assert int(row["discount_cents"]) == 0
