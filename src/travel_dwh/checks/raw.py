"""Independent raw-to-serving control oracle (T16, T08, T10, T14, T15, T17).

This module deliberately implements its own standard-library CSV reader, type
parser, key deduplication, and integer-cent keyed reducers without importing
ingestion winner logic, dbt models, or business transform helpers.
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

UTC = dt.UTC

RAW_FEEDS: tuple[str, ...] = (
    "flights",
    "customer_versions",
    "promotions",
    "bookings",
    "payments",
    "refunds",
    "booking_events",
)


@dataclass(frozen=True)
class ControlFinding:
    """Independent control violation observed directly from sealed raw originals."""

    check_id: str
    reason_code: str
    entity: str
    key: str
    message: str
    expected: Any = None
    observed: Any = None
    locator: str | None = None


@dataclass(frozen=True)
class GroupDiscrepancy:
    """Bidirectional discrepancy between expected oracle group and actual relation group."""

    relation: str
    group_key: tuple[Any, ...]
    kind: str  # MISSING_IN_ACTUAL | EXTRA_IN_ACTUAL | VALUE_MISMATCH
    field: str | None = None
    expected: Any = None
    actual: Any = None
    delta: int | None = None


@dataclass(frozen=True)
class BatchFeedAccounting:
    """Row accounting per batch and feed computed independently from raw files."""

    batch_id: str
    feed: str
    physical_rows: int
    accepted_unique: int
    replay_rows: int
    conflict_rows: int
    parse_error_rows: int


@dataclass
class RawControlReport:
    """Complete independent control output derived strictly from raw source files."""

    batch_ids: tuple[str, ...]
    accounting: dict[tuple[str, str], BatchFeedAccounting] = field(default_factory=dict)
    findings: list[ControlFinding] = field(default_factory=list)
    summary: dict[str, Any] = field(default_factory=dict)
    payments_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    booking_economics: dict[str, dict[str, Any]] = field(default_factory=dict)
    cohort_daily: dict[tuple[str, str, str, str], dict[str, int]] = field(default_factory=dict)
    cashflow_daily: dict[tuple[str, str], dict[str, int]] = field(default_factory=dict)
    payment_daily: dict[tuple[str, str], dict[str, int]] = field(default_factory=dict)
    flight_daily: dict[tuple[str, str, str, str], dict[str, int]] = field(default_factory=dict)
    refund_impact: dict[str, dict[str, Any]] = field(default_factory=dict)
    dimension_counts: dict[str, int] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return len(self.findings) == 0


def _parse_iso_utc(raw: str) -> dt.datetime:
    if not raw.endswith("Z"):
        raise ValueError(f"Timestamp must end with Z: {raw!r}")
    body = raw[:-1]
    if "." in body:
        head, frac = body.split(".", 1)
        body = f"{head}.{frac.ljust(6, '0')}"
    parsed = dt.datetime.fromisoformat(body)
    return parsed.replace(tzinfo=UTC)


def _parse_bool_strict(raw: str) -> bool:
    if raw == "true":
        return True
    if raw == "false":
        return False
    raise ValueError(f"Expected true/false, got {raw!r}")


def _parse_int_strict(raw: str) -> int:
    if not raw or raw.strip() != raw:
        raise ValueError(f"Malformed integer: {raw!r}")
    if "." in raw or "e" in raw.lower():
        raise ValueError(f"Float notation not permitted: {raw!r}")
    return int(raw, 10)


def _row_digest(feed: str, values: Sequence[Any]) -> str:
    def _norm(v: Any) -> Any:
        if isinstance(v, dt.datetime):
            return v.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        if isinstance(v, dt.date):
            return v.isoformat()
        return v

    payload = json.dumps([1, feed, *(_norm(v) for v in values)], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _parse_feed_record(feed: str, row: Mapping[str, str]) -> tuple[tuple[Any, ...], dict[str, Any], str]:
    if feed == "flights":
        rec = {
            "flight_id": row["flight_id"],
            "flight_date_local": dt.date.fromisoformat(row["flight_date_local"]),
            "airline_code": row["airline_code"].strip().upper(),
            "flight_no": row["flight_no"].strip(),
            "origin": row["origin"].strip().upper(),
            "destination": row["destination"].strip().upper(),
            "scheduled_dep_hhmm": row["scheduled_dep_hhmm"].strip(),
            "cancelled": _parse_bool_strict(row["cancelled"]),
            "diverted": _parse_bool_strict(row["diverted"]),
            "arr_delay_min": None if row["arr_delay_min"] == "" else _parse_int_strict(row["arr_delay_min"]),
            "arr_del15": None if row["arr_del15"] == "" else _parse_bool_strict(row["arr_del15"]),
        }
        ordered = [rec[k] for k in (
            "flight_id", "flight_date_local", "airline_code", "flight_no",
            "origin", "destination", "scheduled_dep_hhmm", "cancelled",
            "diverted", "arr_delay_min", "arr_del15",
        )]
        return (rec["flight_id"],), rec, _row_digest(feed, ordered)

    if feed == "customer_versions":
        rec = {
            "customer_id": row["customer_id"],
            "effective_from_utc": _parse_iso_utc(row["effective_from_utc"]),
            "tier": row["tier"].strip().upper(),
            "home_market": row["home_market"].strip().upper(),
        }
        ordered = [rec["customer_id"], rec["effective_from_utc"], rec["tier"], rec["home_market"]]
        return (rec["customer_id"], rec["effective_from_utc"]), rec, _row_digest(feed, ordered)

    if feed == "promotions":
        rec = {
            "promo_id": row["promo_id"],
            "promo_code": row["promo_code"].strip().upper(),
            "valid_from_utc": _parse_iso_utc(row["valid_from_utc"]),
            "valid_to_utc": _parse_iso_utc(row["valid_to_utc"]),
        }
        ordered = [rec["promo_id"], rec["promo_code"], rec["valid_from_utc"], rec["valid_to_utc"]]
        return (rec["promo_id"],), rec, _row_digest(feed, ordered)

    if feed == "bookings":
        rec = {
            "booking_id": row["booking_id"],
            "customer_id": row["customer_id"],
            "flight_id": row["flight_id"],
            "promo_id": None if row["promo_id"] == "" else row["promo_id"],
            "booked_at_utc": _parse_iso_utc(row["booked_at_utc"]),
            "list_cents": _parse_int_strict(row["list_cents"]),
            "discount_cents": _parse_int_strict(row["discount_cents"]),
            "payable_cents": _parse_int_strict(row["payable_cents"]),
            "currency": row["currency"].strip().upper(),
        }
        ordered = [rec[k] for k in (
            "booking_id", "customer_id", "flight_id", "promo_id",
            "booked_at_utc", "list_cents", "discount_cents", "payable_cents", "currency",
        )]
        return (rec["booking_id"],), rec, _row_digest(feed, ordered)

    if feed == "payments":
        rec = {
            "payment_id": row["payment_id"],
            "booking_id": row["booking_id"],
            "method": row["method"].strip().upper(),
            "attempted_at_utc": _parse_iso_utc(row["attempted_at_utc"]),
            "status": row["status"].strip().upper(),
            "requested_cents": _parse_int_strict(row["requested_cents"]),
            "captured_cents": _parse_int_strict(row["captured_cents"]),
        }
        ordered = [rec[k] for k in (
            "payment_id", "booking_id", "method", "attempted_at_utc",
            "status", "requested_cents", "captured_cents",
        )]
        return (rec["payment_id"],), rec, _row_digest(feed, ordered)

    if feed == "refunds":
        rec = {
            "refund_id": row["refund_id"],
            "payment_id": row["payment_id"],
            "requested_at_utc": _parse_iso_utc(row["requested_at_utc"]),
            "resolved_at_utc": _parse_iso_utc(row["resolved_at_utc"]),
            "status": row["status"].strip().upper(),
            "amount_cents": _parse_int_strict(row["amount_cents"]),
        }
        ordered = [rec[k] for k in (
            "refund_id", "payment_id", "requested_at_utc", "resolved_at_utc",
            "status", "amount_cents",
        )]
        return (rec["refund_id"],), rec, _row_digest(feed, ordered)

    if feed == "booking_events":
        rec = {
            "event_id": row["event_id"],
            "booking_id": row["booking_id"],
            "occurred_at_utc": _parse_iso_utc(row["occurred_at_utc"]),
            "event_type": row["event_type"].strip().upper(),
            "sequence_no": _parse_int_strict(row["sequence_no"]),
        }
        ordered = [rec["event_id"], rec["booking_id"], rec["occurred_at_utc"], rec["event_type"], rec["sequence_no"]]
        return (rec["event_id"],), rec, _row_digest(feed, ordered)

    raise ValueError(f"Unsupported feed: {feed}")


def _classify_flight_outcome(flight: Mapping[str, Any]) -> tuple[str, bool, bool]:
    """Return (outcome, eligible_arrival, delayed_arrival) per doc 13."""
    if flight["cancelled"]:
        return "CANCELLED", False, False
    if flight["diverted"]:
        return "DIVERTED", False, False
    delay = flight["arr_delay_min"]
    if delay is None:
        return "UNKNOWN", False, False
    if delay >= 15:
        return "DELAYED", True, True
    return "ON_TIME", True, False


SQLITE_AUTO_BYTES_THRESHOLD = 8 * 1024 * 1024  # 8 MiB total sealed CSV input switches to disk-backed SQLite oracle


def _total_batch_csv_bytes(batches: Sequence[tuple[str, Mapping[str, Sequence[Path]]]]) -> int:
    total = 0
    for _, feed_paths in batches:
        for paths in feed_paths.values():
            for csv_path in paths:
                if csv_path.is_file():
                    total += csv_path.stat().st_size
    return total


def compute_raw_controls_from_batch_files(
    batches: Sequence[tuple[str, Mapping[str, Sequence[Path]]]],
    *,
    use_sqlite: bool | None = None,
    sqlite_dir: Path | None = None,
) -> RawControlReport:
    """Compute independent raw controls from an ordered sequence of (batch_id, {feed: [csv_paths]}).

    Each CSV file is read directly with Python's csv.DictReader, independently
    deduplicated by business key + digest, validated for business invariants,
    and reduced into exact integer-cent per-key and grouped control tables.
    When use_sqlite is True, or when use_sqlite is None and total sealed CSV size
    exceeds 8 MiB, delegates to the disposable disk-backed SQLite keyed accumulator.
    """
    should_use_sqlite = (
        use_sqlite
        if use_sqlite is not None
        else (_total_batch_csv_bytes(batches) > SQLITE_AUTO_BYTES_THRESHOLD)
    )
    if should_use_sqlite:
        from travel_dwh.checks.sqlite_oracle import compute_raw_controls_sqlite

        return compute_raw_controls_sqlite(batches, sqlite_dir=sqlite_dir)

    report = RawControlReport(batch_ids=tuple(batch_id for batch_id, _ in batches))

    # Accepted state per feed: key -> (digest, record, locator)
    accepted: dict[str, dict[tuple[Any, ...], tuple[str, dict[str, Any], str]]] = {
        feed: {} for feed in RAW_FEEDS
    }

    for batch_id, feed_paths in batches:
        for feed in RAW_FEEDS:
            paths = sorted(feed_paths.get(feed, ()), key=lambda p: p.as_posix())
            physical_rows = 0
            parse_errors = 0
            incoming_by_key: dict[tuple[Any, ...], list[tuple[str, dict[str, Any], str]]] = defaultdict(list)

            for csv_path in paths:
                with csv_path.open("r", encoding="utf-8", newline="") as handle:
                    reader = csv.DictReader(handle)
                    for row_num, raw_row in enumerate(reader, start=1):
                        physical_rows += 1
                        locator = f"{batch_id}/{feed}/{csv_path.name}:{row_num}"
                        try:
                            bkey, parsed_rec, digest = _parse_feed_record(feed, raw_row)
                        except Exception as exc:
                            parse_errors += 1
                            report.findings.append(
                                ControlFinding(
                                    check_id="T01",
                                    reason_code="SCHEMA_INVALID",
                                    entity=feed,
                                    key=locator,
                                    message=f"Independent parser failed at {locator}: {exc}",
                                    locator=locator,
                                )
                            )
                            continue
                        incoming_by_key[bkey].append((digest, parsed_rec, locator))

            accepted_unique = 0
            replay_rows = 0
            conflict_rows = 0

            for bkey, entries in incoming_by_key.items():
                distinct_digests = {d for d, _, _ in entries}
                existing = accepted[feed].get(bkey)

                if len(distinct_digests) > 1:
                    conflict_rows += len(entries)
                    report.findings.append(
                        ControlFinding(
                            check_id="T04",
                            reason_code="KEY_CONFLICT",
                            entity=feed,
                            key=str(bkey),
                            message=f"Conflicting incoming payloads for {feed} key {bkey} in batch {batch_id}",
                            locator=entries[0][2],
                        )
                    )
                    continue

                only_digest, first_rec, first_loc = entries[0]
                if existing is not None:
                    if existing[0] == only_digest:
                        replay_rows += len(entries)
                    else:
                        conflict_rows += len(entries)
                        report.findings.append(
                            ControlFinding(
                                check_id="T04",
                                reason_code="KEY_CONFLICT",
                                entity=feed,
                                key=str(bkey),
                                message=(
                                    f"Incoming payload conflicts with previously accepted winner "
                                    f"for {feed} key {bkey} in batch {batch_id}"
                                ),
                                expected=existing[0],
                                observed=only_digest,
                                locator=first_loc,
                            )
                        )
                else:
                    accepted[feed][bkey] = (only_digest, first_rec, first_loc)
                    accepted_unique += 1
                    replay_rows += len(entries) - 1

            report.accounting[(batch_id, feed)] = BatchFeedAccounting(
                batch_id=batch_id,
                feed=feed,
                physical_rows=physical_rows,
                accepted_unique=accepted_unique,
                replay_rows=replay_rows,
                conflict_rows=conflict_rows,
                parse_error_rows=parse_errors,
            )

    flights = {k[0]: rec for k, (_, rec, _) in accepted["flights"].items()}
    promos = {k[0]: rec for k, (_, rec, _) in accepted["promotions"].items()}
    bookings = {k[0]: rec for k, (_, rec, _) in accepted["bookings"].items()}
    payments = {k[0]: rec for k, (_, rec, _) in accepted["payments"].items()}
    refunds = {k[0]: rec for k, (_, rec, _) in accepted["refunds"].items()}
    events = {k[0]: rec for k, (_, rec, _) in accepted["booking_events"].items()}

    # Build customer SCD2 timelines independently.
    versions_by_customer: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for (_, _), (_, rec, _) in accepted["customer_versions"].items():
        versions_by_customer[rec["customer_id"]].append(rec)
    for cid in versions_by_customer:
        versions_by_customer[cid].sort(key=lambda r: r["effective_from_utc"])

    # Dimension counts
    airlines = {f["airline_code"] for f in flights.values()}
    airports = {f["origin"] for f in flights.values()} | {f["destination"] for f in flights.values()}
    methods = {p["method"] for p in payments.values()}
    report.dimension_counts = {
        "customers_distinct": len(versions_by_customer),
        "customer_versions": len(accepted["customer_versions"]),
        "flights": len(flights),
        "airlines": len(airlines),
        "airports": len(airports),
        "promotions_with_sentinel": len(promos) + 1,
        "payment_methods": len(methods),
    }

    # Validate flights and compute flight_daily.
    flight_outcomes: dict[str, tuple[str, bool, bool]] = {}
    flight_daily: dict[tuple[str, str, str, str], dict[str, int]] = {}
    total_cancelled = 0
    total_eligible = 0
    total_delayed = 0

    for fid, flt in sorted(flights.items()):
        if flt["cancelled"] and flt["diverted"]:
            report.findings.append(
                ControlFinding(
                    check_id="T14",
                    reason_code="FLIGHT_INVALID",
                    entity="flights",
                    key=fid,
                    message=f"Flight {fid} cannot be both cancelled and diverted",
                )
            )
        delay = flt["arr_delay_min"]
        del15 = flt["arr_del15"]
        if delay is None and del15 is not None:
            report.findings.append(
                ControlFinding(
                    check_id="T14",
                    reason_code="FLIGHT_INVALID",
                    entity="flights",
                    key=fid,
                    message=f"Flight {fid} has arr_del15={del15} with null arr_delay_min",
                )
            )
        if delay is not None and del15 is not None and del15 != (delay >= 15):
            report.findings.append(
                ControlFinding(
                    check_id="T14",
                    reason_code="FLIGHT_INVALID",
                    entity="flights",
                    key=fid,
                    message=f"Flight {fid} has inconsistent arr_del15={del15} for arr_delay_min={delay}",
                )
            )

        outcome, eligible, delayed = _classify_flight_outcome(flt)
        flight_outcomes[fid] = (outcome, eligible, delayed)
        if flt["cancelled"]:
            total_cancelled += 1
        if eligible:
            total_eligible += 1
        if delayed:
            total_delayed += 1

        fkey = (flt["flight_date_local"].isoformat(), flt["origin"], flt["destination"], flt["airline_code"])
        grp = flight_daily.setdefault(
            fkey,
            {
                "flight_count": 0,
                "cancelled_count": 0,
                "diverted_count": 0,
                "eligible_count": 0,
                "delayed_count": 0,
            },
        )
        grp["flight_count"] += 1
        grp["cancelled_count"] += 1 if flt["cancelled"] else 0
        grp["diverted_count"] += 1 if flt["diverted"] else 0
        grp["eligible_count"] += 1 if eligible else 0
        grp["delayed_count"] += 1 if delayed else 0

    report.flight_daily = flight_daily

    # Validate bookings, SCD2 as-of lookup, promo lookup, and price arithmetic.
    booking_tier: dict[str, str] = {}
    booking_promo_code: dict[str, str] = {}
    for bid, bkg in sorted(bookings.items()):
        if bkg["flight_id"] not in flights:
            report.findings.append(
                ControlFinding("T05", "ORPHAN", "bookings", bid, f"Booking {bid} references unknown flight {bkg['flight_id']}")
            )
        if bkg["currency"] != "USD" or bkg["discount_cents"] < 0 or bkg["discount_cents"] >= bkg["list_cents"] or bkg["payable_cents"] != bkg["list_cents"] - bkg["discount_cents"] or bkg["payable_cents"] <= 0:
            report.findings.append(
                ControlFinding("T07", "PRICE_INVALID", "bookings", bid, f"Booking {bid} failed price/currency invariant")
            )

        # SCD2 as-of match: half-open [valid_from, valid_to)
        cust_versions = versions_by_customer.get(bkg["customer_id"], [])
        matches = []
        for idx, ver in enumerate(cust_versions):
            v_from = ver["effective_from_utc"]
            v_to = cust_versions[idx + 1]["effective_from_utc"] if idx + 1 < len(cust_versions) else None
            if bkg["booked_at_utc"] >= v_from and (v_to is None or bkg["booked_at_utc"] < v_to):
                matches.append(ver)
        if len(matches) != 1:
            report.findings.append(
                ControlFinding(
                    "T12",
                    "HISTORY_INVALID",
                    "bookings",
                    bid,
                    f"Booking {bid} matched {len(matches)} customer versions for {bkg['customer_id']} at {bkg['booked_at_utc']}",
                )
            )
        else:
            booking_tier[bid] = matches[0]["tier"]

        pid = bkg["promo_id"]
        if pid is None:
            booking_promo_code[bid] = "NO_PROMO"
            if bkg["discount_cents"] != 0:
                report.findings.append(
                    ControlFinding("T13", "PROMO_INVALID", "bookings", bid, f"Booking {bid} has discount without promo_id")
                )
        else:
            promo = promos.get(pid)
            if promo is None or not (promo["valid_from_utc"] <= bkg["booked_at_utc"] < promo["valid_to_utc"]):
                report.findings.append(
                    ControlFinding("T13", "PROMO_INVALID", "bookings", bid, f"Booking {bid} promo {pid} missing or outside validity")
                )
            else:
                booking_promo_code[bid] = promo["promo_code"]

    # Validate events and compute final event per booking.
    events_by_booking: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for eid, ev in sorted(events.items()):
        if ev["booking_id"] not in bookings:
            report.findings.append(
                ControlFinding("T05", "ORPHAN", "booking_events", eid, f"Event {eid} references unknown booking {ev['booking_id']}")
            )
            continue
        events_by_booking[ev["booking_id"]].append(ev)

    last_event_by_booking: dict[str, str] = {}
    for bid, ev_list in events_by_booking.items():
        ev_list.sort(key=lambda e: (e["occurred_at_utc"], e["sequence_no"]))
        last_event_by_booking[bid] = ev_list[-1]["event_type"]

    # Reduce payments independently by booking and by attempt day/method.
    payment_daily: dict[tuple[str, str], dict[str, int]] = {}
    cashflow_daily: dict[tuple[str, str], dict[str, int]] = {}
    capture_by_booking: dict[str, dict[str, int]] = defaultdict(
        lambda: {"paid_cents": 0, "attempt_count": 0, "success_count": 0}
    )

    total_attempts = 0
    total_attempts_succeeded = 0
    total_attempts_failed = 0
    total_captured_cents = 0

    for pay_id, pay in sorted(payments.items()):
        total_attempts += 1
        bid = pay["booking_id"]
        bkg = bookings.get(bid)
        if bkg is None:
            report.findings.append(
                ControlFinding("T05", "ORPHAN", "payments", pay_id, f"Payment {pay_id} references unknown booking {bid}")
            )
            continue

        if pay["attempted_at_utc"] < bkg["booked_at_utc"]:
            report.findings.append(
                ControlFinding("T11", "TIME_INVALID", "payments", pay_id, f"Payment {pay_id} precedes booking {bid}")
            )
        if pay["requested_cents"] != bkg["payable_cents"]:
            report.findings.append(
                ControlFinding("T08", "CAPTURE_INVALID", "payments", pay_id, f"Payment {pay_id} requested != payable")
            )

        is_success = pay["status"] == "SUCCEEDED"
        if is_success:
            total_attempts_succeeded += 1
            if pay["captured_cents"] != bkg["payable_cents"]:
                report.findings.append(
                    ControlFinding("T08", "CAPTURE_INVALID", "payments", pay_id, f"Payment {pay_id} succeeded capture != payable")
                )
        else:
            total_attempts_failed += 1
            if pay["captured_cents"] != 0:
                report.findings.append(
                    ControlFinding("T08", "CAPTURE_INVALID", "payments", pay_id, f"Failed payment {pay_id} has non-zero capture")
                )

        b_cap = capture_by_booking[bid]
        b_cap["attempt_count"] += 1
        if is_success:
            b_cap["success_count"] += 1
            b_cap["paid_cents"] += pay["captured_cents"]
            total_captured_cents += pay["captured_cents"]

        attempt_day = pay["attempted_at_utc"].date().isoformat()
        p_grp = payment_daily.setdefault(
            (attempt_day, pay["method"]),
            {"attempt_count": 0, "success_count": 0, "failed_count": 0, "captured_cents": 0},
        )
        p_grp["attempt_count"] += 1
        if is_success:
            p_grp["success_count"] += 1
            p_grp["captured_cents"] += pay["captured_cents"]
            c_grp = cashflow_daily.setdefault(
                (attempt_day, pay["method"]),
                {
                    "capture_cents": 0,
                    "refund_cents": 0,
                    "net_flow_cents": 0,
                    "successful_refund_count": 0,
                    "resolution_seconds": 0,
                },
            )
            c_grp["capture_cents"] += pay["captured_cents"]
            c_grp["net_flow_cents"] += pay["captured_cents"]
        else:
            p_grp["failed_count"] += 1

        report.payments_by_id[pay_id] = {
            "payment_id": pay_id,
            "booking_id": bid,
            "method": pay["method"],
            "status": pay["status"],
            "requested_cents": pay["requested_cents"],
            "captured_cents": pay["captured_cents"],
            "successful_refund_cents": 0,
            "successful_refund_count": 0,
            "refund_ids": [],
        }

    for bid, b_cap in sorted(capture_by_booking.items()):
        if b_cap["success_count"] > 1:
            report.findings.append(
                ControlFinding(
                    "T08",
                    "CAPTURE_INVALID",
                    "bookings",
                    bid,
                    f"Booking {bid} has {b_cap['success_count']} successful payments (max 1 allowed)",
                    expected=1,
                    observed=b_cap["success_count"],
                )
            )

    # Reduce refunds independently by payment, booking, and resolution day/method.
    refund_by_booking: dict[str, dict[str, int]] = defaultdict(
        lambda: {"refund_cents": 0, "refund_count": 0, "resolution_seconds": 0}
    )
    total_refunds_unique = 0
    total_refunds_succeeded = 0
    total_refunds_failed = 0
    total_effective_refund_cents = 0
    total_resolution_seconds = 0

    for ref_id, ref in sorted(refunds.items()):
        total_refunds_unique += 1
        pay_id = ref["payment_id"]
        pay = payments.get(pay_id)
        if pay is None:
            report.findings.append(
                ControlFinding("T05", "ORPHAN", "refunds", ref_id, f"Refund {ref_id} references unknown payment {pay_id}")
            )
            continue
        if ref["amount_cents"] <= 0:
            report.findings.append(
                ControlFinding("T09", "REFUND_INVALID", "refunds", ref_id, f"Refund {ref_id} has non-positive amount")
            )
        if pay["status"] != "SUCCEEDED":
            report.findings.append(
                ControlFinding("T09", "REFUND_INVALID", "refunds", ref_id, f"Refund {ref_id} links to non-succeeded payment {pay_id}")
            )
        if ref["requested_at_utc"] <= pay["attempted_at_utc"]:
            report.findings.append(
                ControlFinding("T11", "TIME_INVALID", "refunds", ref_id, f"Refund {ref_id} requested_at <= payment attempted_at")
            )
        if ref["resolved_at_utc"] < ref["requested_at_utc"]:
            report.findings.append(
                ControlFinding("T11", "TIME_INVALID", "refunds", ref_id, f"Refund {ref_id} resolved_at < requested_at")
            )

        res_seconds = int((ref["resolved_at_utc"] - ref["requested_at_utc"]).total_seconds())
        if ref["status"] == "SUCCEEDED":
            total_refunds_succeeded += 1
            total_effective_refund_cents += ref["amount_cents"]
            total_resolution_seconds += res_seconds

            pay_acc = report.payments_by_id[pay_id]
            pay_acc["successful_refund_cents"] += ref["amount_cents"]
            pay_acc["successful_refund_count"] += 1
            pay_acc["refund_ids"].append(ref_id)

            bid = pay["booking_id"]
            b_ref = refund_by_booking[bid]
            b_ref["refund_cents"] += ref["amount_cents"]
            b_ref["refund_count"] += 1
            b_ref["resolution_seconds"] += res_seconds

            res_day = ref["resolved_at_utc"].date().isoformat()
            c_grp = cashflow_daily.setdefault(
                (res_day, pay["method"]),
                {
                    "capture_cents": 0,
                    "refund_cents": 0,
                    "net_flow_cents": 0,
                    "successful_refund_count": 0,
                    "resolution_seconds": 0,
                },
            )
            c_grp["refund_cents"] += ref["amount_cents"]
            c_grp["net_flow_cents"] -= ref["amount_cents"]
            c_grp["successful_refund_count"] += 1
            c_grp["resolution_seconds"] += res_seconds
        else:
            total_refunds_failed += 1

    # Enforce per-payment cumulative refund cap (T10 OVER_REFUND).
    for pay_id, pay_acc in sorted(report.payments_by_id.items()):
        if pay_acc["successful_refund_cents"] > pay_acc["captured_cents"]:
            report.findings.append(
                ControlFinding(
                    check_id="T10",
                    reason_code="OVER_REFUND",
                    entity="payments",
                    key=pay_id,
                    message=(
                        f"Cumulative successful refunds ({pay_acc['successful_refund_cents']} cents) "
                        f"exceed captured amount ({pay_acc['captured_cents']} cents) for payment {pay_id}"
                    ),
                    expected=pay_acc["captured_cents"],
                    observed=pay_acc["successful_refund_cents"],
                    locator=",".join(pay_acc["refund_ids"]),
                )
            )

    # Assemble per-booking economics, cohort_daily, and refund_impact.
    cohort_daily: dict[tuple[str, str, str, str], dict[str, int]] = {}
    paid_bookings_by_customer: dict[str, int] = defaultdict(int)
    jan01_paid_by_customer: dict[str, int] = defaultdict(int)
    bookings_paid_count = 0
    refunded_paid_count = 0

    for bid, bkg in sorted(bookings.items()):
        cap = capture_by_booking.get(bid, {"paid_cents": 0, "attempt_count": 0, "success_count": 0})
        ref = refund_by_booking.get(bid, {"refund_cents": 0, "refund_count": 0, "resolution_seconds": 0})
        paid_flag = cap["success_count"] == 1
        has_refund = ref["refund_count"] > 0
        net_cents = cap["paid_cents"] - ref["refund_cents"]

        if paid_flag:
            bookings_paid_count += 1
            paid_bookings_by_customer[bkg["customer_id"]] += 1
            if bkg["booked_at_utc"].date().isoformat() == "2025-01-01":
                jan01_paid_by_customer[bkg["customer_id"]] += 1
        if paid_flag and has_refund:
            refunded_paid_count += 1

        report.booking_economics[bid] = {
            "booking_id": bid,
            "paid_cents": cap["paid_cents"],
            "refund_cents": ref["refund_cents"],
            "net_cents": net_cents,
            "attempt_count": cap["attempt_count"],
            "success_count": cap["success_count"],
            "refund_count": ref["refund_count"],
            "resolution_seconds": ref["resolution_seconds"],
            "paid_flag": paid_flag,
            "has_refund": has_refund,
            "last_event_type": last_event_by_booking.get(bid),
            "tier_at_booking": booking_tier.get(bid),
            "promo_code": booking_promo_code.get(bid),
        }

        flt = flights.get(bkg["flight_id"])
        if flt is not None:
            bday = bkg["booked_at_utc"].date().isoformat()
            ckey = (bday, flt["origin"], flt["destination"], flt["airline_code"])
            cgrp = cohort_daily.setdefault(
                ckey,
                {
                    "booking_count": 0,
                    "paid_count": 0,
                    "paid_cents": 0,
                    "refund_cents": 0,
                    "net_cents": 0,
                    "refunded_paid_count": 0,
                },
            )
            cgrp["booking_count"] += 1
            cgrp["paid_count"] += 1 if paid_flag else 0
            cgrp["paid_cents"] += cap["paid_cents"]
            cgrp["refund_cents"] += ref["refund_cents"]
            cgrp["net_cents"] += net_cents
            cgrp["refunded_paid_count"] += 1 if (paid_flag and has_refund) else 0

            if paid_flag:
                outcome, _, _ = flight_outcomes[bkg["flight_id"]]
                report.refund_impact[bid] = {
                    "booking_id": bid,
                    "customer_id": bkg["customer_id"],
                    "flight_id": bkg["flight_id"],
                    "booking_date_utc": bday,
                    "flight_date_local": flt["flight_date_local"].isoformat(),
                    "origin": flt["origin"],
                    "destination": flt["destination"],
                    "airline_code": flt["airline_code"],
                    "outcome": outcome,
                    "paid_cents": cap["paid_cents"],
                    "refund_cents": ref["refund_cents"],
                    "has_refund": has_refund,
                }

    report.cohort_daily = cohort_daily
    report.cashflow_daily = cashflow_daily
    report.payment_daily = payment_daily

    cohort_net_by_day: dict[str, int] = defaultdict(int)
    for (bday, _, _, _), vals in cohort_daily.items():
        cohort_net_by_day[bday] += vals["net_cents"]

    jan10_cash = sum(
        vals["net_flow_cents"] for (tday, _), vals in cashflow_daily.items() if tday == "2025-01-10"
    )
    jan14_cash = sum(
        vals["net_flow_cents"] for (tday, _), vals in cashflow_daily.items() if tday == "2025-01-14"
    )

    repeat_customers = sum(1 for c in paid_bookings_by_customer.values() if c >= 2)
    paying_customers = len(paid_bookings_by_customer)
    jan01_repeat = sum(1 for c in jan01_paid_by_customer.values() if c >= 2)
    jan01_paying = len(jan01_paid_by_customer)

    method_net: dict[str, int] = defaultdict(int)
    for (_, method), vals in cashflow_daily.items():
        method_net[method] += vals["net_flow_cents"]

    report.summary = {
        "bookings_created": len(bookings),
        "bookings_paid": bookings_paid_count,
        "attempts_unique": total_attempts,
        "attempts_succeeded": total_attempts_succeeded,
        "attempts_failed": total_attempts_failed,
        "refund_requests_unique": total_refunds_unique,
        "refund_requests_succeeded": total_refunds_succeeded,
        "refund_requests_failed": total_refunds_failed,
        "k01_paid_cents": total_captured_cents,
        "effective_refund_cents": total_effective_refund_cents,
        "k02_net_cents": total_captured_cents - total_effective_refund_cents,
        "cohort_net_by_day": dict(sorted(cohort_net_by_day.items())),
        "k03_jan10_net_flow_cents": jan10_cash,
        "k03_jan14_net_flow_cents": jan14_cash,
        "k04_success_num": total_attempts_succeeded,
        "k04_attempt_den": total_attempts,
        "k05_paid_num": bookings_paid_count,
        "k05_created_den": len(bookings),
        "k06_refunded_paid_num": refunded_paid_count,
        "k06_paid_den": bookings_paid_count,
        "k07_refund_num": total_effective_refund_cents,
        "k07_paid_den": total_captured_cents,
        "k08_resolution_seconds_num": total_resolution_seconds,
        "k08_refund_count_den": total_refunds_succeeded,
        "k08_hours": (
            (total_resolution_seconds / (3600 * total_refunds_succeeded))
            if total_refunds_succeeded > 0
            else None
        ),
        "k09_cancelled_num": total_cancelled,
        "k09_flight_den": len(flights),
        "k10_delayed_num": total_delayed,
        "k10_eligible_den": total_eligible,
        "k11_repeat_num": repeat_customers,
        "k11_paying_customers_den": paying_customers,
        "k11_jan01_repeat_num": jan01_repeat,
        "k11_jan01_paying_customers_den": jan01_paying,
        "method_net_cents": dict(sorted(method_net.items())),
    }
    return report


def compute_raw_controls_from_directories(
    batch_dirs: Sequence[tuple[str, Path]],
) -> RawControlReport:
    """Convenience entry point reading <feed>.csv from each batch directory."""
    spec: list[tuple[str, dict[str, list[Path]]]] = []
    for batch_id, directory in batch_dirs:
        feed_map: dict[str, list[Path]] = {}
        for feed in RAW_FEEDS:
            csv_file = directory / f"{feed}.csv"
            feed_map[feed] = [csv_file] if csv_file.is_file() else []
        spec.append((batch_id, feed_map))
    return compute_raw_controls_from_batch_files(spec)


def compare_group_maps(
    expected_groups: Mapping[tuple[Any, ...], Mapping[str, Any]],
    actual_groups: Mapping[tuple[Any, ...], Mapping[str, Any]],
    *,
    relation: str,
) -> list[GroupDiscrepancy]:
    """Compare two keyed group maps in both directions with zero tolerance."""
    diffs: list[GroupDiscrepancy] = []
    all_keys = sorted(set(expected_groups.keys()) | set(actual_groups.keys()))
    for key in all_keys:
        if key not in actual_groups:
            diffs.append(
                GroupDiscrepancy(
                    relation=relation,
                    group_key=key,
                    kind="MISSING_IN_ACTUAL",
                    expected=dict(expected_groups[key]),
                    actual=None,
                )
            )
            continue
        if key not in expected_groups:
            diffs.append(
                GroupDiscrepancy(
                    relation=relation,
                    group_key=key,
                    kind="EXTRA_IN_ACTUAL",
                    expected=None,
                    actual=dict(actual_groups[key]),
                )
            )
            continue

        exp_row = expected_groups[key]
        act_row = actual_groups[key]
        for field_name in sorted(set(exp_row.keys()) | set(act_row.keys())):
            exp_val = exp_row.get(field_name)
            act_val = act_row.get(field_name)
            if exp_val != act_val:
                delta = None
                if (
                    isinstance(exp_val, int)
                    and isinstance(act_val, int)
                    and not isinstance(exp_val, bool)
                    and not isinstance(act_val, bool)
                ):
                    delta = act_val - exp_val
                diffs.append(
                    GroupDiscrepancy(
                        relation=relation,
                        group_key=key,
                        kind="VALUE_MISMATCH",
                        field=field_name,
                        expected=exp_val,
                        actual=act_val,
                        delta=delta,
                    )
                )
    return diffs
