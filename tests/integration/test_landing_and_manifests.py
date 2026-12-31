"""Integration tests for public test suite (immutable source landing and manifest sealing)."""

from __future__ import annotations

import datetime as dt
import shutil
from pathlib import Path

import duckdb
import pytest

from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.contracts import FEED_NAMES
from travel_dwh.identity import UTC
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import (
    ManifestError,
    SealingConflictError,
    build_identity_document,
    compute_golden_base_digest,
    load_sealed_batch,
)

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _make_settings_and_identity(tmp_path: Path, fixture_root: Path = GOLDEN_DIR) -> tuple[object, Path, dict[str, object]]:
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_dir = settings.dataset_dir("golden")
    identity_doc = build_identity_document(
        dataset_id="golden",
        mode="golden",
        base_digest=compute_golden_base_digest(fixture_root),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    return settings, dataset_dir, identity_doc
@pytest.mark.integration
def test_seal_golden_a_and_b_records_all_seven_manifests_and_zero_row_feeds(tmp_path: Path) -> None:
    """Confirm A seals 34 rows across 7 feeds and B seals 2 active + 5 zero-file manifests."""
    settings, dataset_dir, identity_doc = _make_settings_and_identity(tmp_path)

    delivery_a = load_golden_batch_delivery(GOLDEN_DIR, "A")
    sealed_a = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity_doc,
        delivery=delivery_a,
        settings=settings,  # type: ignore[arg-type]
        ingested_at_utc=dt.datetime(2025, 1, 13, 0, 1, 0, tzinfo=UTC),
    )
    assert not sealed_a.reused
    assert tuple(sealed_a.feed_manifests.keys()) == FEED_NAMES
    assert sum(fm["rows"] for fm in sealed_a.feed_manifests.values()) == 34

    # Verify Parquet is readable cleanly via DuckDB and preserves exact metadata envelope.
    pay_raw_entries = [e for e in sealed_a.feed_manifests["payments"]["files"] if e["kind"] == "RAW"]
    assert len(pay_raw_entries) == 1
    conn = duckdb.connect(":memory:")
    try:
        rows = conn.execute(
            "SELECT payment_id, captured_cents, source_system, batch_id, source_row_number, payload_hash, parse_error "
            "FROM read_parquet(?) ORDER BY source_row_number",
            [str(dataset_dir / pay_raw_entries[0]["path"])],
        ).fetchall()
    finally:
        conn.close()
    assert len(rows) == 6
    assert rows[1][0] == "P2"
    assert rows[1][1] == "10000"  # lossless VARCHAR
    assert rows[1][2] == "GOLDEN"
    assert rows[1][3] == "A"
    assert rows[1][4] == 2
    assert len(rows[1][5]) == 64
    assert rows[1][6] is None

    # Seal B: 5 inactive feeds must produce zero-file manifests with rows=0 and receipt_plan=[].
    delivery_b = load_golden_batch_delivery(GOLDEN_DIR, "B")
    sealed_b = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity_doc,
        delivery=delivery_b,
        settings=settings,  # type: ignore[arg-type]
    )
    for inactive in ("flights", "customer_versions", "promotions", "bookings", "booking_events"):
        fm = sealed_b.feed_manifests[inactive]
        assert fm["rows"] == 0
        assert fm["files"] == []
        assert fm["receipt_plan"] == []
    assert sealed_b.feed_manifests["payments"]["rows"] == 1
    assert sealed_b.feed_manifests["refunds"]["rows"] == 1
@pytest.mark.integration
def test_immutable_retry_reuse_and_modified_sealed_id_rejection(tmp_path: Path) -> None:
    """Confirm identical re-seal reuses existing batch while altered content under same batch_id fails T04."""
    copy_root = tmp_path / "golden_copy"
    shutil.copytree(GOLDEN_DIR, copy_root)
    settings, dataset_dir, identity_doc = _make_settings_and_identity(tmp_path, copy_root)

    delivery_b = load_golden_batch_delivery(copy_root, "B")
    first = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity_doc,
        delivery=delivery_b,
        settings=settings,  # type: ignore[arg-type]
        ingested_at_utc=dt.datetime(2025, 1, 14, 0, 1, 0, tzinfo=UTC),
    )
    # Resubmit identical content at a different wall clock time -> immutable reuse!
    second = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity_doc,
        delivery=delivery_b,
        settings=settings,  # type: ignore[arg-type]
        ingested_at_utc=dt.datetime(2025, 1, 14, 5, 0, 0, tzinfo=UTC),
    )
    assert second.reused
    assert second.batch_manifest["batch_hash"] == first.batch_manifest["batch_hash"]
    assert second.batch_manifest_sha256 == first.batch_manifest_sha256

    # Modify B's refunds CSV under the same batch_id -> must raise T04 KEY_CONFLICT!
    (copy_root / "B" / "refunds.csv").write_text(
        "refund_id,payment_id,requested_at_utc,resolved_at_utc,status,amount_cents\n"
        "R3,P2,2025-01-10T19:00:00Z,2025-01-10T22:00:00Z,SUCCEEDED,1500\n",
        encoding="utf-8",
    )
    modified_b = load_golden_batch_delivery(copy_root, "B")
    with pytest.raises(SealingConflictError) as exc_info:
        seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity_doc,
            delivery=modified_b,
            settings=settings,  # type: ignore[arg-type]
        )
    assert exc_info.value.check_id == "T04"
    assert exc_info.value.reason_code == "KEY_CONFLICT"
@pytest.mark.integration
def test_tampered_file_missing_file_and_crash_before_seal_detected(tmp_path: Path) -> None:
    """Confirm crash leaves no sealed batch and missing/tampered sealed files fail verification."""
    settings, dataset_dir, identity_doc = _make_settings_and_identity(tmp_path)
    delivery_a = load_golden_batch_delivery(GOLDEN_DIR, "A")

    # 1) Simulated crash during landing leaves no sealed batch.json
    with pytest.raises(RuntimeError, match="Simulated crash"):
        seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity_doc,
            delivery=delivery_a,
            settings=settings,  # type: ignore[arg-type]
            simulate_crash_before_seal=True,
        )
    with pytest.raises(ManifestError) as missing_exc:
        load_sealed_batch(dataset_dir, "A", verify=True)
    assert missing_exc.value.check_id == "T25"

    # 2) Clean seal succeeds after aborted crash
    sealed = seal_batch_delivery(
        dataset_dir=dataset_dir,
        identity_doc=identity_doc,
        delivery=delivery_a,
        settings=settings,  # type: ignore[arg-type]
    )
    orig_entry = next(e for e in sealed.feed_manifests["bookings"]["files"] if e["kind"] == "ORIGINAL")
    orig_path = dataset_dir / orig_entry["path"]

    # 3) Tampering with a single byte fails SHA-256 verification
    original_bytes = orig_path.read_bytes()
    orig_path.write_bytes(original_bytes.replace(b"SAVE20", b"SAVE21") if b"SAVE20" in original_bytes else original_bytes + b" ")
    with pytest.raises(ManifestError) as tamper_exc:
        load_sealed_batch(dataset_dir, "A", verify=True)
    assert tamper_exc.value.check_id == "T01"

    # 4) Deleting a listed file fails verification
    orig_path.unlink()
    with pytest.raises(ManifestError) as del_exc:
        load_sealed_batch(dataset_dir, "A", verify=True)
    assert del_exc.value.check_id == "T01"
