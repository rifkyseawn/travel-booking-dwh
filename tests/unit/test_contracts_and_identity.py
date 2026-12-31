"""Unit tests for public test suite (v1 source contracts, strict parsing, and canonical keys)."""

from __future__ import annotations

import datetime as dt
import hashlib
from pathlib import Path

import pytest

from travel_dwh.contracts import (
    FEED_NAMES,
    format_wire_row,
    iter_parsed_csv,
    load_all_feed_contracts,
    load_control_contracts,
    parse_row,
    validate_control_record,
    validate_csv_header,
)
from travel_dwh.identity import (
    UTC,
    CanonicalizationError,
    bts_flight_id,
    business_payload_canonical_bytes,
    business_payload_hash,
    canonical_json_bytes,
    canonical_json_str,
    compute_dataset_identity_hash,
    dimension_sk,
)


@pytest.mark.unit
def test_all_seven_feed_contracts_and_control_records_load() -> None:
    """Confirm all seven feeds and twelve control records load cleanly from YAML."""
    feeds = load_all_feed_contracts()
    assert tuple(feeds.keys()) == FEED_NAMES
    assert feeds["flights"].primary_key == ("flight_id",)
    assert feeds["customer_versions"].primary_key == ("customer_id", "effective_from_utc")
    assert feeds["promotions"].primary_key == ("promo_id",)
    assert feeds["bookings"].primary_key == ("booking_id",)
    assert feeds["payments"].primary_key == ("payment_id",)
    assert feeds["refunds"].primary_key == ("refund_id",)
    assert feeds["booking_events"].primary_key == ("event_id",)

    controls = load_control_contracts()
    assert len(controls) == 12
    errs = validate_control_record(
        "current_pointer",
        {
            "schema_version": 1,
            "dataset_id": "golden",
            "release_id": "rel_001",
            "release_hash": "a" * 64,
            "generation": 1,
        },
        contracts=controls,
    )
    assert errs == []

    bad_errs = validate_control_record(
        "current_pointer",
        {"schema_version": 1, "dataset_id": "golden", "extra": True},
        contracts=controls,
    )
    assert any("Unexpected field" in e for e in bad_errs)
    assert any("Missing required field 'release_id'" in e for e in bad_errs)
@pytest.mark.unit
def test_canonical_vectors_and_independent_expected_bytes() -> None:
    """Verify exact canonical JSON byte vectors for Unicode NFC, UTC precision, ints, and keys."""
    # Unicode NFD 'e' + combining acute accent must normalize to NFC '\u00e9' and remain literal UTF-8.
    nfd_cafe = "Cafe\u0301"
    nfc_cafe = "Caf\u00e9"
    assert canonical_json_bytes([nfd_cafe, True, False, None, 0, -42]) == (
        f'["{nfc_cafe}",true,false,null,0,-42]'.encode()
    )
    assert canonical_json_str({"b": 2, "a": {"d": 4, "c": 3}}) == '{"a":{"c":3,"d":4},"b":2}'

    # UTC timestamp always renders with 6 fractional digits and Z.
    ts = dt.datetime(2025, 1, 3, 9, 0, 0, tzinfo=UTC)
    expected_sk_bytes = b'["dim_customer","C1","2025-01-03T09:00:00.000000Z"]'
    assert canonical_json_bytes(["dim_customer", "C1", ts]) == expected_sk_bytes
    assert dimension_sk("dim_customer", "C1", ts) == hashlib.sha256(expected_sk_bytes).hexdigest()

    # BTS flight_id canonical vector matches independent SHA-256 of the six-part tuple.
    expected_bts_bytes = b'["2025-01-10","AX","0101","JFK","ORD","0900"]'
    assert (
        bts_flight_id(dt.date(2025, 1, 10), "AX", "0101", "JFK", "ORD", "0900")
        == hashlib.sha256(expected_bts_bytes).hexdigest()
    )

    # Row payload canonical bytes include schema_version and feed, never technical metadata.
    row_bytes = business_payload_canonical_bytes(
        1,
        "payments",
        ["P2", "B1", "CARD", dt.datetime(2025, 1, 1, 9, 2, 0, tzinfo=UTC), "SUCCEEDED", 10000, 10000],
    )
    expected_row_bytes = (
        b'[1,"payments","P2","B1","CARD","2025-01-01T09:02:00.000000Z","SUCCEEDED",10000,10000]'
    )
    assert row_bytes == expected_row_bytes
    assert business_payload_hash(
        1,
        "payments",
        ["P2", "B1", "CARD", dt.datetime(2025, 1, 1, 9, 2, 0, tzinfo=UTC), "SUCCEEDED", 10000, 10000],
    ) == hashlib.sha256(expected_row_bytes).hexdigest()
@pytest.mark.unit
def test_canonical_rejects_floats_and_naive_datetimes() -> None:
    """Confirm floats and naive datetimes are rejected in canonical serialization."""
    with pytest.raises(CanonicalizationError, match="Floating-point"):
        canonical_json_bytes([100.0])

    with pytest.raises(CanonicalizationError, match="Naive datetime"):
        canonical_json_bytes([dt.datetime(2025, 1, 1, 9, 0, 0)])
@pytest.mark.unit
def test_leading_zeros_2400_leap_day_null_vs_empty_and_roundtrip() -> None:
    """Confirm leading zeros, literal 2400, leap days, nullable empty cells, and wire round-trip."""
    feeds = load_all_feed_contracts()
    flights = feeds["flights"]

    cells = ["F1", "2024-02-29", "AX", "0007", "JFK", "ORD", "2400", "false", "false", "", ""]
    parsed_1 = parse_row(flights, cells, source_file="flights.csv", source_row_number=1)
    assert parsed_1.ok
    assert parsed_1.values is not None
    assert parsed_1.values["flight_no"] == "0007"
    assert parsed_1.values["scheduled_dep_hhmm"] == "2400"
    assert parsed_1.values["arr_delay_min"] is None
    assert parsed_1.values["arr_del15"] is None

    # Round-trip formatted wire cells produce identical payload hash and values.
    wire = format_wire_row(flights, parsed_1.values)
    assert wire == cells
    parsed_2 = parse_row(flights, wire, source_file="other_copy.csv", source_row_number=99)
    assert parsed_2.ok
    assert parsed_2.payload_hash == parsed_1.payload_hash
    assert parsed_2.business_key_json == parsed_1.business_key_json

    # Non-leap day 2025-02-29 must fail T01.
    bad_leap = ["F2", "2025-02-29", "AX", "0101", "JFK", "ORD", "0900", "false", "false", "0", "false"]
    parsed_bad_leap = parse_row(flights, bad_leap, source_file="flights.csv", source_row_number=2)
    assert not parsed_bad_leap.ok
    assert parsed_bad_leap.payload_hash is None
    assert parsed_bad_leap.violations[0].check_id == "T01"
    assert parsed_bad_leap.violations[0].reason_code == "SCHEMA_INVALID"
    assert parsed_bad_leap.violations[0].source_row_number == 2
@pytest.mark.unit
def test_invalid_wire_types_float_money_naive_ts_and_duplicate_headers(tmp_path: Path) -> None:
    """Confirm T01 locators for float money, naive timestamps, bad HHMM, bad bool, and duplicate headers."""
    feeds = load_all_feed_contracts()
    payments = feeds["payments"]
    flights = feeds["flights"]

    # Duplicate header detection
    dup_err = validate_csv_header(
        payments,
        ["payment_id", "booking_id", "method", "method", "status", "requested_cents", "captured_cents"],
        source_file="payments.csv",
    )
    assert dup_err is not None
    assert dup_err.check_id == "T01"
    assert dup_err.reason_code == "SCHEMA_INVALID"
    assert dup_err.source_row_number == 0
    assert "Duplicate header" in dup_err.message

    # Float money rejected
    float_row = ["P2", "B1", "CARD", "2025-01-01T09:02:00Z", "SUCCEEDED", "100.00", "10000"]
    res_float = parse_row(payments, float_row, source_file="payments.csv", source_row_number=4)
    assert not res_float.ok
    assert res_float.violations[0].field == "requested_cents"
    assert res_float.violations[0].source_row_number == 4

    # Naive timestamp and sub-second transaction timestamp rejected
    naive_row = ["P2", "B1", "CARD", "2025-01-01T09:02:00", "SUCCEEDED", "10000", "10000"]
    assert not parse_row(payments, naive_row).ok

    frac_row = ["P2", "B1", "CARD", "2025-01-01T09:02:00.123456Z", "SUCCEEDED", "10000", "10000"]
    assert not parse_row(payments, frac_row).ok

    # Customer versions allow microsecond timestamps
    cv_micro = parse_row(
        feeds["customer_versions"],
        ["C1", "2025-01-03T08:59:59.999999Z", "BASIC", "US"],
    )
    assert cv_micro.ok

    # Invalid HHMM (2401, 0960) and uppercase boolean rejected
    assert not parse_row(
        flights, ["F1", "2025-01-10", "AX", "0101", "JFK", "ORD", "2401", "false", "false", "", ""]
    ).ok
    assert not parse_row(
        flights, ["F1", "2025-01-10", "AX", "0101", "JFK", "ORD", "0900", "False", "false", "", ""]
    ).ok

    # Reserved NO_PROMO rejected in source promotions
    assert not parse_row(
        feeds["promotions"],
        ["NO_PROMO", "NO_PROMO", "2025-01-01T00:00:00Z", "2025-01-04T00:00:00Z"],
    ).ok

    # Empty CSV (header only) parses cleanly with zero rows
    empty_csv = tmp_path / "promotions.csv"
    empty_csv.write_text("promo_id,promo_code,valid_from_utc,valid_to_utc\n", encoding="utf-8")
    header, header_err, row_iter = iter_parsed_csv(feeds["promotions"], empty_csv)
    assert header_err is None
    assert header == ["promo_id", "promo_code", "valid_from_utc", "valid_to_utc"]
    assert list(row_iter) == []
@pytest.mark.unit
def test_dataset_identity_hash_determinism() -> None:
    """Confirm identity_hash is deterministic regardless of key insertion order."""
    h1 = compute_dataset_identity_hash(
        mode="synthetic",
        schema_version=1,
        base_digest="b" * 64,
        generator_version="sim-v2",
        seed=42,
        preset="small",
        business_parameters={"month": "2025-01", "promotions_enabled": True},
    )
    h2 = compute_dataset_identity_hash(
        mode="synthetic",
        schema_version=1,
        base_digest="b" * 64,
        generator_version="sim-v2",
        seed=42,
        preset="small",
        business_parameters={"promotions_enabled": True, "month": "2025-01"},
    )
    assert h1 == h2
    assert len(h1) == 64
