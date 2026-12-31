"""Integration tests for public test suite (deterministic winner, replay, and conflict admission)."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from travel_dwh.config import resolve_repo_root, resolve_settings
from travel_dwh.contracts import validate_control_record
from travel_dwh.ingest.admission import classify_sealed_batches
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"


def _seal_from_root(tmp_path: Path, fixture_root: Path, batch_ids: list[str]):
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
    sealed = []
    for bid in batch_ids:
        delivery = load_golden_batch_delivery(fixture_root, bid)
        sealed.append(
            seal_batch_delivery(
                dataset_dir=dataset_dir,
                identity_doc=identity,
                delivery=delivery,
                settings=settings,
            )
        )
    return settings, sealed
@pytest.mark.integration
def test_golden_a_and_b_admission_exact_t02_t03_t17_counts(tmp_path: Path) -> None:
    """Verify B adds 0 new payment attempts, 1 P2 replay pointing to A, and 1 new refund R3."""
    settings, sealed = _seal_from_root(tmp_path, GOLDEN_DIR, ["A", "B"])
    result = classify_sealed_batches(sealed, settings)

    assert result.ok, result.issues
    assert len(result.winners_by_feed["payments"]) == 6
    assert len(result.winners_by_feed["refunds"]) == 4

    b_pay_acct = result.accounting[("B", "payments")]
    assert (b_pay_acct.physical_rows, b_pay_acct.accepted_unique, b_pay_acct.replay_rows, b_pay_acct.quarantined_rows) == (
        1,
        0,
        1,
        0,
    )
    b_ref_acct = result.accounting[("B", "refunds")]
    assert (b_ref_acct.physical_rows, b_ref_acct.accepted_unique, b_ref_acct.replay_rows, b_ref_acct.quarantined_rows) == (
        1,
        1,
        0,
        0,
    )

    # Confirm B's P2 disposition is REPLAY pointing back to A/payments.csv:2 and passes control schema.
    b_p2_disp = next(d for d in result.dispositions if d.batch_id == "B" and d.feed == "payments")
    assert b_p2_disp.disposition == "REPLAY"
    assert b_p2_disp.winner_locator == {
        "batch_id": "A",
        "feed": "payments",
        "source_file": "payments.csv",
        "source_row_number": 2,
    }
    for disp in result.dispositions:
        assert validate_control_record("disposition", disp.to_control_dict()) == []
@pytest.mark.integration
def test_mutated_p2_in_batch_b_triggers_t04_conflict_and_preserves_a_winner(tmp_path: Path) -> None:
    """Mutate P2 captured_cents in B -> quarantine incoming B row, keep A's P2 winner untouched."""
    copy_root = tmp_path / "mutated_p2"
    shutil.copytree(GOLDEN_DIR, copy_root)
    (copy_root / "B" / "payments.csv").write_text(
        "payment_id,booking_id,method,attempted_at_utc,status,requested_cents,captured_cents\n"
        "P2,B1,CARD,2025-01-01T09:02:00Z,SUCCEEDED,10000,9999\n",
        encoding="utf-8",
    )

    settings, sealed = _seal_from_root(tmp_path, copy_root, ["A", "B"])
    result = classify_sealed_batches(sealed, settings)

    assert not result.ok
    assert len(result.issues) == 1
    assert result.issues[0].check_id == "T04"
    assert result.issues[0].reason_code == "KEY_CONFLICT"
    assert result.accounting[("B", "payments")].quarantined_rows == 1
    assert result.accounting[("B", "payments")].accepted_unique == 0
    # History untouched: A's P2 winner remains 10000 cents!
    assert result.winners_by_feed["payments"]['["P2"]'].values["captured_cents"] == 10000
@pytest.mark.integration
def test_within_batch_exact_duplicate_conflicting_first_group_and_missing_id(tmp_path: Path) -> None:
    """Test within-batch exact duplicate, conflicting first group (no winner picked), and missing ID (T01)."""
    copy_root = tmp_path / "within_batch_cases"
    shutil.copytree(GOLDEN_DIR, copy_root)
    # 1) Add exact duplicate of P6 within A -> P6 wins once, second copy is REPLAY
    # 2) Add conflicting pair for new P99 within A (two different amounts) -> BOTH quarantined, NO winner!
    # 3) Add row with missing payment_id -> QUARANTINED T01
    pay_csv = copy_root / "A" / "payments.csv"
    orig_text = pay_csv.read_text(encoding="utf-8")
    pay_csv.write_text(
        orig_text
        + "P6,B5,WALLET,2025-01-03T09:01:00Z,SUCCEEDED,5000,5000\n"
        + "P99,B5,WALLET,2025-01-03T09:05:00Z,FAILED,5000,0\n"
        + "P99,B5,CARD,2025-01-03T09:05:00Z,FAILED,5000,0\n"
        + ",B5,CARD,2025-01-03T09:06:00Z,FAILED,5000,0\n",
        encoding="utf-8",
    )

    settings, sealed = _seal_from_root(tmp_path, copy_root, ["A"])
    result = classify_sealed_batches(sealed, settings)

    assert not result.ok
    acct = result.accounting[("A", "payments")]
    assert acct.physical_rows == 10
    assert acct.accepted_unique == 6  # P1..P6 only (P99 has NO winner!)
    assert acct.replay_rows == 1  # second copy of P6
    assert acct.quarantined_rows == 3  # both P99 rows + missing-ID row
    assert acct.balanced
    assert '["P99"]' not in result.winners_by_feed["payments"]

    codes = [issue.reason_code for issue in result.issues]
    assert codes.count("KEY_CONFLICT") == 2
    assert codes.count("SCHEMA_INVALID") == 1
