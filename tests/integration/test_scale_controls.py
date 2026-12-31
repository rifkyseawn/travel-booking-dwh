"""Integration tests: disk-backed SQLite raw oracle parity, low-disk preflight block, seed equality, and chunk cap."""

from __future__ import annotations

from pathlib import Path

import pytest

from travel_dwh.batch.runner import run_synthetic_sequence
from travel_dwh.checks.raw import (
    RAW_FEEDS,
    compute_raw_controls_from_batch_files,
    compute_raw_controls_from_directories,
)
from travel_dwh.checks.sqlite_oracle import compute_raw_controls_sqlite
from travel_dwh.config import (
    EXIT_EXECUTION_OR_INTEGRITY,
    ConfigError,
    resolve_settings,
)
from travel_dwh.sources.preflight import check_scale_preflight, probe_peak_rss_mib
from travel_dwh.sources.synthetic import generate_commercial_deliveries, resolve_sim_parameters

REPO_ROOT = Path(__file__).resolve().parents[2]
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _dirs_to_spec(batch_dirs: list[tuple[str, Path]]) -> list[tuple[str, dict[str, list[Path]]]]:
    spec = []
    for bid, d in batch_dirs:
        fmap = {feed: ([d / f"{feed}.csv"] if (d / f"{feed}.csv").is_file() else []) for feed in RAW_FEEDS}
        spec.append((bid, fmap))
    return spec


@pytest.mark.scale
def test_sqlite_disk_backed_oracle_matches_in_memory_oracle_on_golden_and_synthetic(tmp_path: Path) -> None:
    """Prove disposable SQLite keyed accumulator matches in-memory oracle identically across A, B, C (T10), C2, and synthetic."""
    for label, batches in (
        ("A", [("A", GOLDEN_DIR / "A")]),
        ("B", [("A", GOLDEN_DIR / "A"), ("B", GOLDEN_DIR / "B")]),
        ("C", [("A", GOLDEN_DIR / "A"), ("B", GOLDEN_DIR / "B"), ("C", GOLDEN_DIR / "C")]),
        ("C2", [("A", GOLDEN_DIR / "A"), ("B", GOLDEN_DIR / "B"), ("C2", GOLDEN_DIR / "C2")]),
    ):
        mem = compute_raw_controls_from_directories(batches)
        sql = compute_raw_controls_sqlite(_dirs_to_spec(batches), sqlite_dir=tmp_path)

        assert sql.ok == mem.ok, f"ok mismatch on golden {label}"
        assert {k: v for k, v in sql.summary.items() if k != "oracle_backend"} == mem.summary
        assert sql.cohort_daily == mem.cohort_daily
        assert sql.cashflow_daily == mem.cashflow_daily
        assert sql.payment_daily == mem.payment_daily
        assert sql.flight_daily == mem.flight_daily
        assert sql.refund_impact == mem.refund_impact
        assert sql.booking_economics == mem.booking_economics
        assert sql.dimension_counts == mem.dimension_counts
        if label == "C":
            assert any(f.check_id == "T10" and f.reason_code == "OVER_REFUND" and f.key == "P2" for f in sql.findings)

    # Also test automatic SQLite dispatch and parity on a 500-booking synthetic bundle!
    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var")})
    params = resolve_sim_parameters(
        preset="small",
        seed=77,
        repo_root=REPO_ROOT,
        booking_target=500,
        customer_pool=80,
        promo_pool=6,
        synthetic_legs=60,
    )
    bundle = generate_commercial_deliveries(params=params, output_dir=tmp_path / "syn500", settings=settings)
    spec = _dirs_to_spec([("A", bundle.batch_a_dir), ("B", bundle.batch_b_dir)])
    mem_syn = compute_raw_controls_from_batch_files(spec, use_sqlite=False)
    sql_syn = compute_raw_controls_from_batch_files(spec, use_sqlite=True)
    assert sql_syn.ok and mem_syn.ok
    assert sql_syn.summary.get("oracle_backend") == "sqlite_disk_backed"
    assert {k: v for k, v in sql_syn.summary.items() if k != "oracle_backend"} == mem_syn.summary
    assert sql_syn.cohort_daily == mem_syn.cohort_daily
    assert sql_syn.cashflow_daily == mem_syn.cashflow_daily
    assert sql_syn.payment_daily == mem_syn.payment_daily
    assert sql_syn.flight_daily == mem_syn.flight_daily


@pytest.mark.scale
def test_low_disk_preflight_blocks_before_allocation_and_enforces_chunk_cap_and_seed_equality(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify synthetic low-disk failure blocks before allocating files, chunk cap >50000 fails, and seed equality holds."""
    # 1) Chunk size cap (> 50000) rejected cleanly
    with pytest.raises(ConfigError):
        resolve_settings(repo_root=REPO_ROOT, cli_overrides={"chunk_size": "50001"})

    settings = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"data_root": str(tmp_path / "var")})

    # 2) Direct conservative preflight check fails cleanly on low disk for medium & scale
    low_medium = check_scale_preflight(
        preset="medium",
        booking_target=100_000,
        flight_count=5_000,
        target_dir=tmp_path,
        settings=settings,
        free_bytes_override=500 * 1024 * 1024,  # 500 MiB < required
        available_ram_mib_override=512,
    )
    assert not low_medium.ok
    assert low_medium.error_message is not None and "Insufficient free disk space" in low_medium.error_message
    assert any("Low available physical RAM" in w for w in low_medium.warnings)

    scale_pf = check_scale_preflight(
        preset="scale",
        booking_target=1_000_000,
        flight_count=50_000,
        target_dir=tmp_path,
        settings=settings,
        free_bytes_override=5 * (1024**3),  # 5 GiB < ~14 GiB conservative requirement for 1M bookings
    )
    assert not scale_pf.ok
    assert any("manual experiment" in w for w in scale_pf.warnings)

    # 3) End-to-end run_synthetic_sequence refuses allocation BEFORE creating staged_deliveries when disk is low!
    import travel_dwh.sources.preflight as pf_mod

    orig_check = pf_mod.check_scale_preflight

    def _force_low_disk(**kwargs: object) -> object:
        return orig_check(**kwargs, free_bytes_override=128 * 1024 * 1024)  # type: ignore[arg-type]

    monkeypatch.setattr(pf_mod, "check_scale_preflight", _force_low_disk)
    res_low = run_synthetic_sequence(
        dataset_id="synlowdisk",
        preset="medium",
        seed=42,
        settings=settings,
    )
    assert not res_low.ok and res_low.exit_code == EXIT_EXECUTION_OR_INTEGRITY
    assert "Insufficient free disk space" in res_low.message
    assert not (settings.dataset_dir("synlowdisk") / "staged_deliveries").exists()

    # 4) Seed equality across chunk sizes (100 vs 10000) + peak RSS probe returns float on Linux
    params = resolve_sim_parameters(
        preset="small",
        seed=99,
        repo_root=REPO_ROOT,
        booking_target=250,
        customer_pool=40,
        promo_pool=4,
        synthetic_legs=30,
    )
    s_small_chunk = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"chunk_size": "100"})
    s_big_chunk = resolve_settings(repo_root=REPO_ROOT, cli_overrides={"chunk_size": "10000"})
    b1 = generate_commercial_deliveries(params=params, output_dir=tmp_path / "c100", settings=s_small_chunk)
    b2 = generate_commercial_deliveries(params=params, output_dir=tmp_path / "c10000", settings=s_big_chunk)
    assert b1.summary["logical_bundle_digest"] == b2.summary["logical_bundle_digest"]
    rss = probe_peak_rss_mib()
    assert rss is None or rss > 0.0
