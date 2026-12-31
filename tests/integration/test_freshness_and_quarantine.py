"""Integration tests for public test suite (freshness timing, 2h WARN boundary, replacement chain, quarantine)."""

from __future__ import annotations

import datetime as dt
import json
import shutil
from pathlib import Path

import pytest

from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.identity import UTC
from travel_dwh.ingest.admission import AdmissionIssue, classify_sealed_batches
from travel_dwh.ingest.freshness import validate_batch_timing_and_freshness
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import (
    ManifestError,
    build_identity_document,
    compute_golden_base_digest,
)
from travel_dwh.ingest.quarantine import reconcile_and_persist_quarantine

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _setup_dataset(tmp_path: Path, fixture_root: Path):
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_dir = settings.dataset_dir("golden")
    identity = build_identity_document(
        dataset_id="golden",
        mode="golden",
        base_digest=compute_golden_base_digest(fixture_root),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    return settings, dataset_dir, identity


def _update_delivery_json(batch_dir: Path, **updates: object) -> None:
    p = batch_dir / "delivery.json"
    doc = json.loads(p.read_text(encoding="utf-8"))
    doc.update(updates)
    p.write_text(json.dumps(doc, indent=2), encoding="utf-8")
@pytest.mark.integration
def test_on_time_exact_2h_and_2h_plus_1s_manifest_lateness(tmp_path: Path) -> None:
    """Confirm empty on-time and exact 2h late PASS, while 2h+1s emits FEED_LATE WARN only."""
    # Case 1: exact 2h (7200s) -> PASS, no WARN, late R3 event does NOT trigger FEED_LATE WARN
    root_2h = tmp_path / "case_2h"
    shutil.copytree(GOLDEN_DIR, root_2h)
    _update_delivery_json(root_2h / "B", delivered_at_utc="2025-01-14T02:00:00Z")

    settings, dataset_dir, identity = _setup_dataset(tmp_path / "run1", root_2h)
    sealed_a = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(root_2h, "A"), settings=settings,
    )
    sealed_b = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(root_2h, "B"), settings=settings,
    )
    adm = classify_sealed_batches([sealed_a, sealed_b], settings)
    timing = validate_batch_timing_and_freshness(
        incoming_batch=sealed_b,
        admission_result=adm,
        parent_cutoff_utc=dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=UTC),
        accepted_batches=[sealed_a],
    )
    assert timing.ok
    assert timing.warnings == []
    assert timing.late_business_events == 1  # R3 resolved Jan 10, received Jan 13

    # Case 2: 2h + 1s (7201s) -> WARN FEED_LATE only (still ok=True, not blocking!)
    root_late = tmp_path / "case_2h1s"
    shutil.copytree(GOLDEN_DIR, root_late)
    _update_delivery_json(root_late / "B", delivered_at_utc="2025-01-14T02:00:01Z")

    settings2, dataset_dir2, identity2 = _setup_dataset(tmp_path / "run2", root_late)
    sealed_a2 = seal_batch_delivery(
        dataset_dir=dataset_dir2, identity_doc=identity2,
        delivery=load_golden_batch_delivery(root_late, "A"), settings=settings2,
    )
    sealed_b2 = seal_batch_delivery(
        dataset_dir=dataset_dir2, identity_doc=identity2,
        delivery=load_golden_batch_delivery(root_late, "B"), settings=settings2,
    )
    adm2 = classify_sealed_batches([sealed_a2, sealed_b2], settings2)
    timing2 = validate_batch_timing_and_freshness(
        incoming_batch=sealed_b2,
        admission_result=adm2,
        parent_cutoff_utc=dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=UTC),
        accepted_batches=[sealed_a2],
    )
    assert timing2.ok
    assert len(timing2.warnings) == 7
    assert all(w.reason_code == "FEED_LATE" and w.severity == "WARN" for w in timing2.warnings)
@pytest.mark.integration
def test_missing_feed_boundary_receipt_and_delivery_gap_block(tmp_path: Path) -> None:
    """Verify missing feed blocks T25, boundary receipt == cutoff blocks T11, and day gap blocks T25."""
    # 1) Missing feed file blocks sealing with T25 FEED_MISSING
    root_missing = tmp_path / "missing_feed"
    shutil.copytree(GOLDEN_DIR, root_missing)
    (root_missing / "B" / "bookings.csv").unlink()
    with pytest.raises(ManifestError) as exc_info:
        load_golden_batch_delivery(root_missing, "B")
    assert exc_info.value.check_id == "T25"
    assert exc_info.value.reason_code == "FEED_MISSING"

    # 2) Receipt exactly at exclusive cutoff (2025-01-14T00:00:00Z) fails T11 TIME_INVALID
    root_boundary = tmp_path / "boundary_receipt"
    shutil.copytree(GOLDEN_DIR, root_boundary)
    _update_delivery_json(root_boundary / "B", received_at_utc="2025-01-14T00:00:00Z")
    settings, dataset_dir, identity = _setup_dataset(tmp_path / "run_boundary", root_boundary)
    sealed_a = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(root_boundary, "A"), settings=settings,
    )
    sealed_b = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(root_boundary, "B"), settings=settings,
    )
    adm = classify_sealed_batches([sealed_a, sealed_b], settings)
    timing = validate_batch_timing_and_freshness(
        incoming_batch=sealed_b,
        admission_result=adm,
        parent_cutoff_utc=dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=UTC),
        accepted_batches=[sealed_a],
    )
    assert not timing.ok
    assert len(timing.row_issues) == 2  # both P2 replay and R3 have received_at == cutoff
    assert all(i.reason_code == "TIME_INVALID" for i in timing.row_issues)

    # 3) Delivery gap (skipping Jan 14 -> jumping directly from Jan 13 to Jan 15) blocks T25
    root_gap = tmp_path / "delivery_gap"
    shutil.copytree(GOLDEN_DIR, root_gap)
    settings_g, dataset_dir_g, identity_g = _setup_dataset(tmp_path / "run_gap", root_gap)
    sealed_a_g = seal_batch_delivery(
        dataset_dir=dataset_dir_g, identity_doc=identity_g,
        delivery=load_golden_batch_delivery(root_gap, "A"), settings=settings_g,
    )
    sealed_c_g = seal_batch_delivery(
        dataset_dir=dataset_dir_g, identity_doc=identity_g,
        delivery=load_golden_batch_delivery(root_gap, "C"), settings=settings_g,
    )
    adm_g = classify_sealed_batches([sealed_a_g, sealed_c_g], settings_g)
    timing_g = validate_batch_timing_and_freshness(
        incoming_batch=sealed_c_g,
        admission_result=adm_g,
        parent_cutoff_utc=dt.datetime(2025, 1, 13, 0, 0, 0, tzinfo=UTC),
        accepted_batches=[sealed_a_g],
    )
    assert not timing_g.ok
    assert any(c.check_id == "T25.schedule_continuity" and c.status == "FAIL" for c in timing_g.checks)
@pytest.mark.integration
def test_replacement_validation_and_non_double_counted_quarantine(tmp_path: Path) -> None:
    """Test valid C2->C replacement, rejecting replacing accepted B, and T17 single-count quarantine."""
    settings, dataset_dir, identity = _setup_dataset(tmp_path / "run_repl", GOLDEN_DIR)
    sealed_a = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "A"), settings=settings,
    )
    sealed_b = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "B"), settings=settings,
    )
    sealed_c = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "C"), settings=settings,
    )
    sealed_c2 = seal_batch_delivery(
        dataset_dir=dataset_dir, identity_doc=identity,
        delivery=load_golden_batch_delivery(GOLDEN_DIR, "C2"), settings=settings,
    )

    # Valid replacement: C2 replaces rejected C at matching cutoff 2025-01-15
    adm_c2 = classify_sealed_batches([sealed_a, sealed_b, sealed_c2], settings)
    timing_c2 = validate_batch_timing_and_freshness(
        incoming_batch=sealed_c2,
        admission_result=adm_c2,
        parent_cutoff_utc=dt.datetime(2025, 1, 14, 0, 0, 0, tzinfo=UTC),
        accepted_batches=[sealed_a, sealed_b],
        rejected_batches={"C": sealed_c},
    )
    assert timing_c2.ok, timing_c2.blocking_failures

    # Invalid replacement: C2 fails if C is NOT in rejected_batches
    timing_missing_c = validate_batch_timing_and_freshness(
        incoming_batch=sealed_c2,
        admission_result=adm_c2,
        parent_cutoff_utc=dt.datetime(2025, 1, 14, 0, 0, 0, tzinfo=UTC),
        accepted_batches=[sealed_a, sealed_b],
        rejected_batches={},
    )
    assert not timing_missing_c.ok
    assert any(c.reason_code == "FEED_MISSING" for c in timing_missing_c.blocking_failures)

    # Invalid replacement: cannot replace an already accepted batch (e.g. if C were accepted)
    timing_acc = validate_batch_timing_and_freshness(
        incoming_batch=sealed_c2,
        admission_result=adm_c2,
        parent_cutoff_utc=dt.datetime(2025, 1, 14, 0, 0, 0, tzinfo=UTC),
        accepted_batches=[sealed_a, sealed_b, sealed_c],
        rejected_batches={},
    )
    assert not timing_acc.ok
    assert any(c.reason_code == "KEY_CONFLICT" for c in timing_acc.blocking_failures)

    # Quarantine persistence with MULTIPLE violations on the SAME row (R4) must count R4 ONCE (T17)!
    adm_c = classify_sealed_batches([sealed_a, sealed_b, sealed_c], settings)
    multi_issues = [
        AdmissionIssue(
            check_id="T10",
            reason_code="OVER_REFUND",
            batch_id="C",
            feed="refunds",
            source_file="refunds.csv",
            source_row_number=1,
            business_key='["R4"]',
            message="Cumulative refund exceeds capture",
            observed=11000,
            expected=10000,
        ),
        AdmissionIssue(
            check_id="T11",
            reason_code="TIME_INVALID",
            batch_id="C",
            feed="refunds",
            source_file="refunds.csv",
            source_row_number=1,
            business_key='["R4"]',
            message="Secondary synthetic timing reason on same physical row",
            observed="x",
            expected="y",
        ),
    ]
    q_artifact = reconcile_and_persist_quarantine(
        dataset_dir=dataset_dir,
        run_id="run_test_freshness",
        admission_result=adm_c,
        additional_row_issues=multi_issues,
    )
    assert q_artifact.evidence_abs_path.is_file()
    assert len(q_artifact.records) == 2  # both distinct reason records preserved for audit
    c_ref_acct = q_artifact.reconciled_accounting[("C", "refunds")]
    assert (c_ref_acct.physical_rows, c_ref_acct.accepted_unique, c_ref_acct.replay_rows, c_ref_acct.quarantined_rows) == (
        1,
        0,
        0,
        1,  # counted ONCE, never 2!
    )
    assert c_ref_acct.balanced
    assert '["R4"]' not in adm_c.winners_by_feed["refunds"]
