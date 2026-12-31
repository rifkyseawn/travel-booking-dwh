"""Validation tests for public test suite (hand-authored golden fixtures and expected literals)."""

from __future__ import annotations

import datetime as dt
import json

import pytest

from travel_dwh.config import resolve_repo_root
from travel_dwh.contracts import FEED_NAMES, iter_parsed_csv, load_all_feed_contracts
from travel_dwh.identity import UTC

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"
EXPECTED_DIR = REPO_ROOT / "tests" / "expected"


def _load_batch_rows(batch_id: str) -> dict[str, list[dict[str, object]]]:
    contracts = load_all_feed_contracts()
    batch_dir = GOLDEN_DIR / batch_id
    out: dict[str, list[dict[str, object]]] = {}
    for feed in FEED_NAMES:
        csv_path = batch_dir / f"{feed}.csv"
        assert csv_path.is_file(), f"Missing {csv_path}"
        _, header_err, row_iter = iter_parsed_csv(contracts[feed], csv_path, relative_path=f"{feed}.csv")
        assert header_err is None, f"Header error in {batch_id}/{feed}.csv: {header_err}"
        parsed = list(row_iter)
        for row in parsed:
            assert row.ok, f"Parse error in {batch_id}/{feed}.csv:{row.source_row_number}: {row.parse_error}"
            assert row.values is not None
        out[feed] = [row.values for row in parsed if row.values is not None]
    return out
@pytest.mark.unit
def test_all_golden_batches_parse_and_have_exact_cardinalities() -> None:
    """Confirm A, B, C, and C2 parse cleanly with exact source counts and empty feeds."""
    a = _load_batch_rows("A")
    assert {k: len(v) for k, v in a.items()} == {
        "flights": 3,
        "customer_versions": 5,
        "promotions": 1,
        "bookings": 5,
        "payments": 6,
        "refunds": 3,
        "booking_events": 11,
    }
    assert sum(len(v) for v in a.values()) == 34

    b = _load_batch_rows("B")
    assert {k: len(v) for k, v in b.items()} == {
        "flights": 0,
        "customer_versions": 0,
        "promotions": 0,
        "bookings": 0,
        "payments": 1,
        "refunds": 1,
        "booking_events": 0,
    }

    c = _load_batch_rows("C")
    assert {k: len(v) for k, v in c.items()} == {
        "flights": 0,
        "customer_versions": 0,
        "promotions": 0,
        "bookings": 0,
        "payments": 0,
        "refunds": 1,
        "booking_events": 0,
    }

    c2 = _load_batch_rows("C2")
    assert {k: len(v) for k, v in c2.items()} == {
        "flights": 0,
        "customer_versions": 0,
        "promotions": 0,
        "bookings": 0,
        "payments": 0,
        "refunds": 1,
        "booking_events": 0,
    }
@pytest.mark.unit
def test_golden_p2_replay_is_byte_equal_and_c_vs_c2_r4_differ() -> None:
    """Confirm B P2 business fields match A P2 exactly, and C/C2 R4 carry 8000 vs 7000 cents."""
    contracts = load_all_feed_contracts()
    _, _, a_pay_iter = iter_parsed_csv(contracts["payments"], GOLDEN_DIR / "A" / "payments.csv")
    _, _, b_pay_iter = iter_parsed_csv(contracts["payments"], GOLDEN_DIR / "B" / "payments.csv")
    a_p2 = next(r for r in a_pay_iter if r.values and r.values["payment_id"] == "P2")
    b_p2 = next(b_pay_iter)
    assert a_p2.payload_hash == b_p2.payload_hash
    assert a_p2.values == b_p2.values

    c_rows = _load_batch_rows("C")
    c2_rows = _load_batch_rows("C2")
    assert c_rows["refunds"][0]["refund_id"] == "R4"
    assert c_rows["refunds"][0]["amount_cents"] == 8000
    assert c2_rows["refunds"][0]["refund_id"] == "R4"
    assert c2_rows["refunds"][0]["amount_cents"] == 7000

    c_delivery = json.loads((GOLDEN_DIR / "C" / "delivery.json").read_text(encoding="utf-8"))
    c2_delivery = json.loads((GOLDEN_DIR / "C2" / "delivery.json").read_text(encoding="utf-8"))
    assert c_delivery["replaces_batch_id"] is None
    assert c2_delivery["replaces_batch_id"] == "C"
    assert c_delivery["cutoff_utc"] == c2_delivery["cutoff_utc"] == "2025-01-15T00:00:00Z"
@pytest.mark.unit
def test_golden_scd2_boundary_and_event_ordering() -> None:
    """Confirm C1 upgrade aligns exactly with B5 booked_at_utc and all booking events are ordered."""
    a = _load_batch_rows("A")
    c1_versions = [v for v in a["customer_versions"] if v["customer_id"] == "C1"]
    assert len(c1_versions) == 2
    assert c1_versions[0]["tier"] == "BASIC"
    assert c1_versions[0]["effective_from_utc"] == dt.datetime(2024, 12, 1, 0, 0, 0, tzinfo=UTC)
    assert c1_versions[1]["tier"] == "GOLD"
    assert c1_versions[1]["effective_from_utc"] == dt.datetime(2025, 1, 3, 9, 0, 0, tzinfo=UTC)

    b1 = next(b for b in a["bookings"] if b["booking_id"] == "B1")
    b5 = next(b for b in a["bookings"] if b["booking_id"] == "B5")
    assert b1["booked_at_utc"] == dt.datetime(2025, 1, 1, 9, 0, 0, tzinfo=UTC)
    assert b5["booked_at_utc"] == dt.datetime(2025, 1, 3, 9, 0, 0, tzinfo=UTC)

    events_by_booking: dict[str, list[dict[str, object]]] = {}
    for ev in a["booking_events"]:
        events_by_booking.setdefault(str(ev["booking_id"]), []).append(ev)

    assert set(events_by_booking.keys()) == {"B1", "B2", "B3", "B4", "B5"}
    for booking_id, evs in events_by_booking.items():
        seqs = [int(e["sequence_no"]) for e in evs]  # type: ignore[arg-type]
        assert seqs == list(range(1, len(evs) + 1)), f"Non-contiguous sequence for {booking_id}"
        assert evs[0]["event_type"] == "CREATED"
        times = [e["occurred_at_utc"] for e in evs]
        assert times == sorted(times), f"Non-monotonic timestamps for {booking_id}"  # type: ignore[type-var]
@pytest.mark.unit
def test_expected_literal_files_exist_and_cover_all_scenarios() -> None:
    """Confirm hand-authored literal files exist for A, B, C, C2, and edge cases."""
    expected_files = [
        "golden_A.json",
        "golden_B.json",
        "golden_C.json",
        "golden_C2.json",
        "edge_cases.json",
    ]
    loaded = {}
    for fname in expected_files:
        path = EXPECTED_DIR / fname
        assert path.is_file(), f"Missing expected literal file {path}"
        loaded[fname] = json.loads(path.read_text(encoding="utf-8"))

    assert loaded["golden_A.json"]["summary"]["k02_net_cents"] == 33000
    assert loaded["golden_B.json"]["summary"]["k02_net_cents"] == 32000
    assert loaded["golden_B.json"]["fanout_demo"]["bad_left_join_capture_cents"] == 60000
    assert loaded["golden_C.json"]["reason_code"] == "OVER_REFUND"
    assert loaded["golden_C2.json"]["summary"]["k02_net_cents"] == 25000
    assert loaded["edge_cases.json"]["independent_r3_1500_practice"]["k02_net_cents"] == 31500
