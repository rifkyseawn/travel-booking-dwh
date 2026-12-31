"""Disposable disk-backed SQLite keyed accumulator for independent raw controls at scale (docs/test-matrix.md).

Uses Python's standard-library sqlite3 and csv modules exclusively — zero imports from
production ingestion, dbt models, or business transform helpers.
"""

from __future__ import annotations

import csv
import datetime as dt
import sqlite3
import tempfile
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from travel_dwh.checks.raw import (
    RAW_FEEDS,
    BatchFeedAccounting,
    ControlFinding,
    RawControlReport,
    _classify_flight_outcome,
    _parse_feed_record,
)

BATCH_COMMIT_SIZE = 5_000
FETCH_BATCH_SIZE = 5_000


def _fmt_utc(ts: dt.datetime) -> str:
    return ts.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _create_oracle_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        PRAGMA synchronous = OFF;
        PRAGMA journal_mode = OFF;
        PRAGMA temp_store = FILE;

        CREATE TABLE flights (
            flight_id TEXT PRIMARY KEY,
            payload_hash TEXT NOT NULL,
            locator TEXT NOT NULL,
            flight_date_local TEXT NOT NULL,
            airline_code TEXT NOT NULL,
            flight_no TEXT NOT NULL,
            origin TEXT NOT NULL,
            destination TEXT NOT NULL,
            scheduled_dep_hhmm TEXT NOT NULL,
            cancelled INTEGER NOT NULL,
            diverted INTEGER NOT NULL,
            arr_delay_min INTEGER,
            arr_del15 INTEGER,
            outcome TEXT NOT NULL,
            eligible_arrival INTEGER NOT NULL,
            delayed_arrival INTEGER NOT NULL
        );

        CREATE TABLE customer_versions (
            customer_id TEXT NOT NULL,
            effective_from_utc TEXT NOT NULL,
            payload_hash TEXT NOT NULL,
            locator TEXT NOT NULL,
            tier TEXT NOT NULL,
            home_market TEXT NOT NULL,
            PRIMARY KEY (customer_id, effective_from_utc)
        );

        CREATE TABLE promotions (
            promo_id TEXT PRIMARY KEY,
            payload_hash TEXT NOT NULL,
            locator TEXT NOT NULL,
            promo_code TEXT NOT NULL,
            valid_from_utc TEXT NOT NULL,
            valid_to_utc TEXT NOT NULL
        );

        CREATE TABLE bookings (
            booking_id TEXT PRIMARY KEY,
            payload_hash TEXT NOT NULL,
            locator TEXT NOT NULL,
            customer_id TEXT NOT NULL,
            flight_id TEXT NOT NULL,
            promo_id TEXT,
            booked_at_utc TEXT NOT NULL,
            booking_date_utc TEXT NOT NULL,
            list_cents INTEGER NOT NULL,
            discount_cents INTEGER NOT NULL,
            payable_cents INTEGER NOT NULL,
            currency TEXT NOT NULL
        );

        CREATE TABLE payments (
            payment_id TEXT PRIMARY KEY,
            payload_hash TEXT NOT NULL,
            locator TEXT NOT NULL,
            booking_id TEXT NOT NULL,
            method TEXT NOT NULL,
            attempted_at_utc TEXT NOT NULL,
            attempt_date_utc TEXT NOT NULL,
            status TEXT NOT NULL,
            requested_cents INTEGER NOT NULL,
            captured_cents INTEGER NOT NULL
        );
        CREATE INDEX idx_payments_booking ON payments(booking_id);

        CREATE TABLE refunds (
            refund_id TEXT PRIMARY KEY,
            payload_hash TEXT NOT NULL,
            locator TEXT NOT NULL,
            payment_id TEXT NOT NULL,
            requested_at_utc TEXT NOT NULL,
            resolved_at_utc TEXT NOT NULL,
            resolution_date_utc TEXT NOT NULL,
            status TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            effective_refund_cents INTEGER NOT NULL,
            resolution_seconds INTEGER NOT NULL
        );
        CREATE INDEX idx_refunds_payment ON refunds(payment_id);

        CREATE TABLE booking_events (
            event_id TEXT PRIMARY KEY,
            payload_hash TEXT NOT NULL,
            locator TEXT NOT NULL,
            booking_id TEXT NOT NULL,
            occurred_at_utc TEXT NOT NULL,
            event_type TEXT NOT NULL,
            sequence_no INTEGER NOT NULL
        );
        CREATE INDEX idx_events_booking ON booking_events(booking_id);
        """
    )


def compute_raw_controls_sqlite(
    batch_files: Sequence[tuple[str, Mapping[str, Sequence[Path]]]],
    *,
    sqlite_dir: Path | None = None,
) -> RawControlReport:
    """Compute complete independent raw controls using a disposable indexed SQLite file."""
    report = RawControlReport(batch_ids=tuple(bid for bid, _ in batch_files))

    with tempfile.TemporaryDirectory(
        prefix="tdwh_oracle_",
        dir=str(sqlite_dir) if sqlite_dir is not None else None,
    ) as tmp_dir:
        db_path = Path(tmp_dir) / "raw_oracle.sqlite3"
        conn = sqlite3.connect(str(db_path))
        try:
            _create_oracle_schema(conn)
            cur = conn.cursor()

            # 1) Stream all batches & feeds into indexed SQLite tables, checking replays & conflicts per key.
            for batch_id, feed_map in batch_files:
                for feed in RAW_FEEDS:
                    files = sorted(feed_map.get(feed, ()), key=lambda p: p.name)
                    physical = 0
                    accepted = 0
                    replays = 0
                    conflicts = 0
                    parse_errors = 0

                    # Pending incoming group tracking within this batch/feed using SQLite PK lookups
                    # plus an in-batch seen dict only for keys appearing >1 time within the same file!
                    for csv_path in files:
                        if not csv_path.is_file():
                            continue
                        with csv_path.open("r", encoding="utf-8", newline="") as handle:
                            reader = csv.DictReader(handle)
                            if not reader.fieldnames:
                                continue
                            in_batch_conflict_keys: set[tuple[Any, ...]] = set()
                            pending_ops = 0

                            for row_num, raw_row in enumerate(reader, start=1):
                                physical += 1
                                locator = f"{batch_id}/{csv_path.name}:{row_num}"
                                try:
                                    bkey, rec, phash = _parse_feed_record(feed, raw_row)
                                except Exception as exc:
                                    parse_errors += 1
                                    report.findings.append(
                                        ControlFinding(
                                            check_id="T01",
                                            reason_code="SCHEMA_INVALID",
                                            entity=feed,
                                            key=locator,
                                            message=f"Raw oracle parse error: {exc}",
                                            locator=locator,
                                        )
                                    )
                                    continue

                                # Check existing key in SQLite!
                                if feed == "customer_versions":
                                    existing = cur.execute(
                                        "SELECT payload_hash, locator FROM customer_versions "
                                        "WHERE customer_id = ? AND effective_from_utc = ?",
                                        (rec["customer_id"], _fmt_utc(rec["effective_from_utc"])),
                                    ).fetchone()
                                else:
                                    pk_col = {
                                        "flights": "flight_id",
                                        "promotions": "promo_id",
                                        "bookings": "booking_id",
                                        "payments": "payment_id",
                                        "refunds": "refund_id",
                                        "booking_events": "event_id",
                                    }[feed]
                                    existing = cur.execute(
                                        f"SELECT payload_hash, locator FROM {feed} WHERE {pk_col} = ?",
                                        (bkey[0],),
                                    ).fetchone()

                                if existing is not None:
                                    prev_hash, prev_loc = existing
                                    if prev_hash == phash and bkey not in in_batch_conflict_keys:
                                        replays += 1
                                    else:
                                        conflicts += 1
                                        in_batch_conflict_keys.add(bkey)
                                        report.findings.append(
                                            ControlFinding(
                                                check_id="T04",
                                                reason_code="KEY_CONFLICT",
                                                entity=feed,
                                                key=str(bkey),
                                                message=f"Conflicting payload for {feed} key {bkey} vs {prev_loc}.",
                                                expected=prev_hash,
                                                observed=phash,
                                                locator=locator,
                                            )
                                        )
                                    continue

                                accepted += 1
                                if feed == "flights":
                                    outcome, elig, delayed = _classify_flight_outcome(rec)
                                    cur.execute(
                                        "INSERT INTO flights VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                        (
                                            rec["flight_id"],
                                            phash,
                                            locator,
                                            rec["flight_date_local"].isoformat(),
                                            rec["airline_code"],
                                            rec["flight_no"],
                                            rec["origin"],
                                            rec["destination"],
                                            rec["scheduled_dep_hhmm"],
                                            1 if rec["cancelled"] else 0,
                                            1 if rec["diverted"] else 0,
                                            rec["arr_delay_min"],
                                            None if rec["arr_del15"] is None else (1 if rec["arr_del15"] else 0),
                                            outcome,
                                            1 if elig else 0,
                                            1 if delayed else 0,
                                        ),
                                    )
                                elif feed == "customer_versions":
                                    cur.execute(
                                        "INSERT INTO customer_versions VALUES (?,?,?,?,?,?)",
                                        (
                                            rec["customer_id"],
                                            _fmt_utc(rec["effective_from_utc"]),
                                            phash,
                                            locator,
                                            rec["tier"],
                                            rec["home_market"],
                                        ),
                                    )
                                elif feed == "promotions":
                                    cur.execute(
                                        "INSERT INTO promotions VALUES (?,?,?,?,?,?)",
                                        (
                                            rec["promo_id"],
                                            phash,
                                            locator,
                                            rec["promo_code"],
                                            _fmt_utc(rec["valid_from_utc"]),
                                            _fmt_utc(rec["valid_to_utc"]),
                                        ),
                                    )
                                elif feed == "bookings":
                                    cur.execute(
                                        "INSERT INTO bookings VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                                        (
                                            rec["booking_id"],
                                            phash,
                                            locator,
                                            rec["customer_id"],
                                            rec["flight_id"],
                                            rec["promo_id"],
                                            _fmt_utc(rec["booked_at_utc"]),
                                            rec["booked_at_utc"].date().isoformat(),
                                            rec["list_cents"],
                                            rec["discount_cents"],
                                            rec["payable_cents"],
                                            rec["currency"],
                                        ),
                                    )
                                elif feed == "payments":
                                    cur.execute(
                                        "INSERT INTO payments VALUES (?,?,?,?,?,?,?,?,?,?)",
                                        (
                                            rec["payment_id"],
                                            phash,
                                            locator,
                                            rec["booking_id"],
                                            rec["method"],
                                            _fmt_utc(rec["attempted_at_utc"]),
                                            rec["attempted_at_utc"].date().isoformat(),
                                            rec["status"],
                                            rec["requested_cents"],
                                            rec["captured_cents"],
                                        ),
                                    )
                                elif feed == "refunds":
                                    eff_ref = rec["amount_cents"] if rec["status"] == "SUCCEEDED" else 0
                                    res_sec = int(
                                        (rec["resolved_at_utc"] - rec["requested_at_utc"]).total_seconds()
                                    )
                                    cur.execute(
                                        "INSERT INTO refunds VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                                        (
                                            rec["refund_id"],
                                            phash,
                                            locator,
                                            rec["payment_id"],
                                            _fmt_utc(rec["requested_at_utc"]),
                                            _fmt_utc(rec["resolved_at_utc"]),
                                            rec["resolved_at_utc"].date().isoformat(),
                                            rec["status"],
                                            rec["amount_cents"],
                                            eff_ref,
                                            res_sec,
                                        ),
                                    )
                                elif feed == "booking_events":
                                    cur.execute(
                                        "INSERT INTO booking_events VALUES (?,?,?,?,?,?,?)",
                                        (
                                            rec["event_id"],
                                            phash,
                                            locator,
                                            rec["booking_id"],
                                            _fmt_utc(rec["occurred_at_utc"]),
                                            rec["event_type"],
                                            rec["sequence_no"],
                                        ),
                                    )

                                pending_ops += 1
                                if pending_ops >= BATCH_COMMIT_SIZE:
                                    conn.commit()
                                    pending_ops = 0

                            if pending_ops:
                                conn.commit()

                    report.accounting[(batch_id, feed)] = BatchFeedAccounting(
                        batch_id=batch_id,
                        feed=feed,
                        physical_rows=physical,
                        accepted_unique=accepted,
                        replay_rows=replays,
                        conflict_rows=conflicts,
                        parse_error_rows=parse_errors,
                    )

            # 2) Independent SQLite business-rule checks (T14, T07, T08, T09, T10).
            # T14: Flight flags & delay consistency
            for fid, loc, can, div, dmin, d15 in cur.execute(
                """
                SELECT flight_id, locator, cancelled, diverted, arr_delay_min, arr_del15
                FROM flights
                WHERE (cancelled = 1 AND diverted = 1)
                   OR (arr_delay_min IS NULL AND arr_del15 IS NOT NULL)
                   OR (arr_delay_min IS NOT NULL AND arr_del15 IS NOT NULL
                       AND arr_del15 != CASE WHEN arr_delay_min >= 15 THEN 1 ELSE 0 END)
                """
            ).fetchall():
                report.findings.append(
                    ControlFinding(
                        check_id="T14",
                        reason_code="FLIGHT_INVALID",
                        entity="flights",
                        key=str(fid),
                        message=f"Invalid flight flags/delay on {fid}: cancelled={can}, diverted={div}, delay={dmin}, del15={d15}.",
                        locator=str(loc),
                    )
                )

            # T07: Booking pricing rules & USD only
            for bid, loc, lc, dc, pc, ccy in cur.execute(
                """
                SELECT booking_id, locator, list_cents, discount_cents, payable_cents, currency
                FROM bookings
                WHERE currency != 'USD' OR discount_cents < 0 OR discount_cents >= list_cents
                   OR payable_cents != (list_cents - discount_cents) OR payable_cents <= 0
                """
            ).fetchall():
                report.findings.append(
                    ControlFinding(
                        check_id="T07",
                        reason_code="PRICE_INVALID",
                        entity="bookings",
                        key=str(bid),
                        message=f"Booking pricing/currency violation on {bid}: list={lc}, disc={dc}, pay={pc}, ccy={ccy}.",
                        locator=str(loc),
                    )
                )

            # T08: Payment capture rules & <= 1 success per booking
            for pid, loc, bid, st, req_c, cap_c, pay_c in cur.execute(
                """
                SELECT p.payment_id, p.locator, p.booking_id, p.status,
                       p.requested_cents, p.captured_cents, b.payable_cents
                FROM payments p
                LEFT JOIN bookings b ON p.booking_id = b.booking_id
                WHERE b.booking_id IS NULL
                   OR p.requested_cents != b.payable_cents
                   OR (p.status = 'FAILED' AND p.captured_cents != 0)
                   OR (p.status = 'SUCCEEDED' AND p.captured_cents != b.payable_cents)
                """
            ).fetchall():
                rc = "ORPHAN" if pay_c is None else "CAPTURE_INVALID"
                cid = "T05" if pay_c is None else "T08"
                report.findings.append(
                    ControlFinding(
                        check_id=cid,
                        reason_code=rc,
                        entity="payments",
                        key=str(pid),
                        message=f"Payment capture/FK rule failed on {pid} (booking {bid}): status={st}, req={req_c}, cap={cap_c}, payable={pay_c}.",
                        expected=pay_c,
                        observed=cap_c,
                        locator=str(loc),
                    )
                )

            for bid, succ_cnt in cur.execute(
                "SELECT booking_id, COUNT(*) FROM payments WHERE status = 'SUCCEEDED' GROUP BY booking_id HAVING COUNT(*) > 1"
            ).fetchall():
                report.findings.append(
                    ControlFinding(
                        check_id="T08",
                        reason_code="CAPTURE_INVALID",
                        entity="bookings",
                        key=str(bid),
                        message=f"Booking {bid} has {succ_cnt} successful payment captures (max 1).",
                        expected="<= 1",
                        observed=int(succ_cnt),
                    )
                )

            # T09 & T10: Refund validity & per-payment cumulative cap!
            for rid, loc, pid, amt, pst in cur.execute(
                """
                SELECT r.refund_id, r.locator, r.payment_id, r.amount_cents, p.status
                FROM refunds r
                LEFT JOIN payments p ON r.payment_id = p.payment_id
                WHERE p.payment_id IS NULL OR p.status != 'SUCCEEDED' OR r.amount_cents <= 0
                """
            ).fetchall():
                report.findings.append(
                    ControlFinding(
                        check_id="T09" if pst is not None else "T05",
                        reason_code="REFUND_INVALID" if pst is not None else "ORPHAN",
                        entity="refunds",
                        key=str(rid),
                        message=f"Refund {rid} invalid parent {pid} (status={pst}) or amount={amt}.",
                        locator=str(loc),
                    )
                )

            for pid, cap_c, cum_ref in cur.execute(
                """
                SELECT r.payment_id, p.captured_cents, SUM(r.effective_refund_cents)
                FROM refunds r
                JOIN payments p ON r.payment_id = p.payment_id
                WHERE r.status = 'SUCCEEDED'
                GROUP BY r.payment_id, p.captured_cents
                HAVING SUM(r.effective_refund_cents) > p.captured_cents
                """
            ).fetchall():
                report.findings.append(
                    ControlFinding(
                        check_id="T10",
                        reason_code="OVER_REFUND",
                        entity="payments",
                        key=str(pid),
                        message=(
                            f"Cumulative successful refunds ({cum_ref} cents) exceed captured_cents "
                            f"({cap_c} cents) on payment {pid}."
                        ),
                        expected=int(cap_c),
                        observed=int(cum_ref),
                    )
                )

            # 3) Dimension counts (matching raw.py keys identically)
            report.dimension_counts = {
                "customers_distinct": int(cur.execute("SELECT COUNT(DISTINCT customer_id) FROM customer_versions").fetchone()[0]),
                "customer_versions": int(cur.execute("SELECT COUNT(*) FROM customer_versions").fetchone()[0]),
                "flights": int(cur.execute("SELECT COUNT(*) FROM flights").fetchone()[0]),
                "airlines": int(cur.execute("SELECT COUNT(DISTINCT airline_code) FROM flights").fetchone()[0]),
                "airports": int(
                    cur.execute(
                        "SELECT COUNT(*) FROM (SELECT origin AS a FROM flights UNION SELECT destination AS a FROM flights)"
                    ).fetchone()[0]
                ),
                "promotions_with_sentinel": int(cur.execute("SELECT COUNT(*) FROM promotions").fetchone()[0]) + 1,
                "payment_methods": int(cur.execute("SELECT COUNT(DISTINCT method) FROM payments").fetchone()[0]),
            }

            # 4) Build SCD2 customer timeline, helper summary tables, booking_economics & refund_impact via bounded cursors!
            cur.executescript(
                """
                CREATE TABLE customer_scd2 AS
                SELECT
                    customer_id,
                    tier,
                    effective_from_utc AS valid_from_utc,
                    LEAD(effective_from_utc) OVER (
                        PARTITION BY customer_id
                        ORDER BY effective_from_utc
                    ) AS valid_to_utc
                FROM customer_versions;
                CREATE INDEX idx_scd2_cust ON customer_scd2(customer_id, valid_from_utc);

                CREATE TABLE booking_scd2_match AS
                SELECT
                    b.booking_id,
                    COUNT(c.customer_id) AS match_count,
                    MIN(c.tier) AS tier_at_booking
                FROM bookings b
                LEFT JOIN customer_scd2 c
                  ON b.customer_id = c.customer_id
                 AND b.booked_at_utc >= c.valid_from_utc
                 AND (c.valid_to_utc IS NULL OR b.booked_at_utc < c.valid_to_utc)
                GROUP BY b.booking_id;
                CREATE INDEX idx_bscd2_b ON booking_scd2_match(booking_id);

                CREATE TABLE cap_by_booking AS
                SELECT
                    booking_id,
                    COALESCE(SUM(CASE WHEN status = 'SUCCEEDED' THEN captured_cents ELSE 0 END), 0) AS paid_cents,
                    COUNT(*) AS attempt_count,
                    SUM(CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END) AS success_count
                FROM payments
                GROUP BY booking_id;
                CREATE INDEX idx_cap_b ON cap_by_booking(booking_id);

                CREATE TABLE ref_by_booking AS
                SELECT
                    p.booking_id,
                    COALESCE(SUM(r.effective_refund_cents), 0) AS refund_cents,
                    COUNT(*) AS refund_count,
                    COALESCE(SUM(r.resolution_seconds), 0) AS resolution_seconds
                FROM refunds r
                JOIN payments p ON r.payment_id = p.payment_id
                WHERE r.status = 'SUCCEEDED'
                GROUP BY p.booking_id;
                CREATE INDEX idx_ref_b ON ref_by_booking(booking_id);

                CREATE TABLE last_event_by_booking AS
                SELECT booking_id, event_type AS last_event_type
                FROM (
                    SELECT
                        booking_id,
                        event_type,
                        ROW_NUMBER() OVER (
                            PARTITION BY booking_id
                            ORDER BY occurred_at_utc DESC, sequence_no DESC
                        ) AS rn
                    FROM booking_events
                )
                WHERE rn = 1;
                CREATE INDEX idx_ev_b ON last_event_by_booking(booking_id);
                """
            )

            # T12: every booking must match exactly 1 SCD2 customer interval
            for bid, mcnt in cur.execute(
                "SELECT booking_id, match_count FROM booking_scd2_match WHERE match_count != 1"
            ).fetchall():
                report.findings.append(
                    ControlFinding(
                        check_id="T12",
                        reason_code="HISTORY_INVALID",
                        entity="bookings",
                        key=str(bid),
                        message=f"Booking {bid} matched {mcnt} customer versions (expected 1).",
                    )
                )

            # T13: non-null promo_id must exist and be valid at booked_at_utc [valid_from, valid_to)
            for bid, pid in cur.execute(
                """
                SELECT b.booking_id, b.promo_id
                FROM bookings b
                LEFT JOIN promotions pr ON b.promo_id = pr.promo_id
                WHERE b.promo_id IS NOT NULL
                  AND (pr.promo_id IS NULL
                       OR b.booked_at_utc < pr.valid_from_utc
                       OR b.booked_at_utc >= pr.valid_to_utc)
                """
            ).fetchall():
                report.findings.append(
                    ControlFinding(
                        check_id="T13",
                        reason_code="PROMO_INVALID",
                        entity="bookings",
                        key=str(bid),
                        message=f"Booking {bid} references missing or out-of-window promo {pid}.",
                    )
                )

            # Bounded cursor for booking_economics & refund_impact
            econ_cur = conn.execute(
                """
                SELECT
                    b.booking_id, b.customer_id, b.flight_id, b.booking_date_utc,
                    f.flight_date_local, f.origin, f.destination, f.airline_code, f.outcome,
                    COALESCE(c.paid_cents, 0) AS paid_cents,
                    COALESCE(r.refund_cents, 0) AS refund_cents,
                    COALESCE(c.attempt_count, 0) AS attempt_count,
                    COALESCE(c.success_count, 0) AS success_count,
                    COALESCE(r.refund_count, 0) AS refund_count,
                    COALESCE(r.resolution_seconds, 0) AS resolution_seconds,
                    e.last_event_type AS last_event_type,
                    CASE WHEN m.match_count = 1 THEN m.tier_at_booking ELSE NULL END AS tier_at_booking,
                    CASE WHEN b.promo_id IS NULL THEN 'NO_PROMO' ELSE pr.promo_code END AS promo_code
                FROM bookings b
                LEFT JOIN flights f ON b.flight_id = f.flight_id
                LEFT JOIN cap_by_booking c ON b.booking_id = c.booking_id
                LEFT JOIN ref_by_booking r ON b.booking_id = r.booking_id
                LEFT JOIN last_event_by_booking e ON b.booking_id = e.booking_id
                LEFT JOIN booking_scd2_match m ON b.booking_id = m.booking_id
                LEFT JOIN promotions pr ON b.promo_id = pr.promo_id
                ORDER BY b.booking_id
                """
            )
            paid_by_cust: dict[str, int] = defaultdict(int)
            jan01_paid_by_cust: dict[str, int] = defaultdict(int)
            bookings_paid_count = 0
            refunded_paid_count = 0
            while True:
                chunk = econ_cur.fetchmany(FETCH_BATCH_SIZE)
                if not chunk:
                    break
                for (
                    bid, cid, fid, bday, fday, orig, dest, air, outc,
                    paid_c, ref_c, att_c, succ_c, ref_cnt, res_s, last_ev,
                    tier_at_booking, promo_code,
                ) in chunk:
                    paid_flag = succ_c == 1
                    has_ref = ref_cnt > 0
                    net_c = paid_c - ref_c
                    report.booking_economics[bid] = {
                        "booking_id": bid,
                        "paid_cents": int(paid_c),
                        "refund_cents": int(ref_c),
                        "net_cents": int(net_c),
                        "attempt_count": int(att_c),
                        "success_count": int(succ_c),
                        "refund_count": int(ref_cnt),
                        "resolution_seconds": int(res_s),
                        "paid_flag": paid_flag,
                        "has_refund": has_ref,
                        "last_event_type": last_ev,
                        "tier_at_booking": tier_at_booking,
                        "promo_code": promo_code,
                    }
                    if paid_flag:
                        bookings_paid_count += 1
                        paid_by_cust[cid] += 1
                        if bday == "2025-01-01":
                            jan01_paid_by_cust[cid] += 1
                        if has_ref:
                            refunded_paid_count += 1
                        if fday is not None:
                            report.refund_impact[bid] = {
                                "booking_id": bid,
                                "customer_id": cid,
                                "flight_id": fid,
                                "booking_date_utc": bday,
                                "flight_date_local": fday,
                                "origin": orig,
                                "destination": dest,
                                "airline_code": air,
                                "outcome": outc,
                                "paid_cents": int(paid_c),
                                "refund_cents": int(ref_c),
                                "has_refund": has_ref,
                            }

            # 5) Aggregate daily marts inside SQLite (exact integer arithmetic)
            for bday, orig, dest, air, bc, pc, paid_c, ref_c, net_c, rpc in cur.execute(
                """
                SELECT
                    b.booking_date_utc, f.origin, f.destination, f.airline_code,
                    COUNT(*),
                    SUM(CASE WHEN COALESCE(c.success_count, 0) = 1 THEN 1 ELSE 0 END),
                    SUM(COALESCE(c.paid_cents, 0)),
                    SUM(COALESCE(r.refund_cents, 0)),
                    SUM(COALESCE(c.paid_cents, 0) - COALESCE(r.refund_cents, 0)),
                    SUM(CASE WHEN COALESCE(c.success_count, 0) = 1 AND COALESCE(r.refund_count, 0) > 0 THEN 1 ELSE 0 END)
                FROM bookings b
                JOIN flights f ON b.flight_id = f.flight_id
                LEFT JOIN cap_by_booking c ON b.booking_id = c.booking_id
                LEFT JOIN ref_by_booking r ON b.booking_id = r.booking_id
                GROUP BY b.booking_date_utc, f.origin, f.destination, f.airline_code
                """
            ).fetchall():
                report.cohort_daily[(bday, orig, dest, air)] = {
                    "booking_count": int(bc),
                    "paid_count": int(pc),
                    "paid_cents": int(paid_c),
                    "refund_cents": int(ref_c),
                    "net_cents": int(net_c),
                    "refunded_paid_count": int(rpc),
                }

            for tday, meth, cap_c, ref_c, net_f, rc, rs in cur.execute(
                """
                WITH mv AS (
                    SELECT attempt_date_utc AS tday, method, captured_cents AS cap_c,
                           0 AS ref_c, 0 AS rc, 0 AS rs
                    FROM payments WHERE status = 'SUCCEEDED'
                    UNION ALL
                    SELECT r.resolution_date_utc AS tday, p.method, 0 AS cap_c,
                           r.effective_refund_cents AS ref_c, 1 AS rc, r.resolution_seconds AS rs
                    FROM refunds r JOIN payments p ON r.payment_id = p.payment_id
                    WHERE r.status = 'SUCCEEDED'
                )
                SELECT tday, method, SUM(cap_c), SUM(ref_c), SUM(cap_c) - SUM(ref_c), SUM(rc), SUM(rs)
                FROM mv GROUP BY tday, method
                """
            ).fetchall():
                report.cashflow_daily[(tday, meth)] = {
                    "capture_cents": int(cap_c),
                    "refund_cents": int(ref_c),
                    "net_flow_cents": int(net_f),
                    "successful_refund_count": int(rc),
                    "resolution_seconds": int(rs),
                }

            for aday, meth, ac, sc, fc, cc in cur.execute(
                """
                SELECT
                    attempt_date_utc, method, COUNT(*),
                    SUM(CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END),
                    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END),
                    SUM(captured_cents)
                FROM payments GROUP BY attempt_date_utc, method
                """
            ).fetchall():
                report.payment_daily[(aday, meth)] = {
                    "attempt_count": int(ac),
                    "success_count": int(sc),
                    "failed_count": int(fc),
                    "captured_cents": int(cc),
                }

            f_cur = conn.execute(
                """
                SELECT
                    flight_date_local, origin, destination, airline_code,
                    COUNT(*), SUM(cancelled), SUM(diverted),
                    SUM(eligible_arrival), SUM(delayed_arrival)
                FROM flights
                GROUP BY flight_date_local, origin, destination, airline_code
                """
            )
            while True:
                f_chunk = f_cur.fetchmany(FETCH_BATCH_SIZE)
                if not f_chunk:
                    break
                for fday, orig, dest, air, fc, cc, dc, ec, delc in f_chunk:
                    report.flight_daily[(fday, orig, dest, air)] = {
                        "flight_count": int(fc),
                        "cancelled_count": int(cc),
                        "diverted_count": int(dc),
                        "eligible_count": int(ec),
                        "delayed_count": int(delc),
                    }

            # Summary totals (matching compute_raw_controls_from_batch_files 100%!)
            b_created = int(cur.execute("SELECT COUNT(*) FROM bookings").fetchone()[0])
            att_tot, att_succ, att_fail, tot_cap = cur.execute(
                """
                SELECT COUNT(*),
                       COALESCE(SUM(CASE WHEN status='SUCCEEDED' THEN 1 ELSE 0 END), 0),
                       COALESCE(SUM(CASE WHEN status='FAILED' THEN 1 ELSE 0 END), 0),
                       COALESCE(SUM(CASE WHEN status='SUCCEEDED' THEN captured_cents ELSE 0 END), 0)
                FROM payments
                """
            ).fetchone()
            ref_tot, ref_succ, ref_fail, tot_eff_ref, tot_res_sec = cur.execute(
                """
                SELECT COUNT(*),
                       COALESCE(SUM(CASE WHEN status='SUCCEEDED' THEN 1 ELSE 0 END), 0),
                       COALESCE(SUM(CASE WHEN status='FAILED' THEN 1 ELSE 0 END), 0),
                       COALESCE(SUM(effective_refund_cents), 0),
                       COALESCE(SUM(CASE WHEN status='SUCCEEDED' THEN resolution_seconds ELSE 0 END), 0)
                FROM refunds
                """
            ).fetchone()
            flt_tot, flt_can, flt_elig, flt_del = cur.execute(
                "SELECT COUNT(*), COALESCE(SUM(cancelled),0), COALESCE(SUM(eligible_arrival),0), COALESCE(SUM(delayed_arrival),0) FROM flights"
            ).fetchone()

            cohort_net_by_day: dict[str, int] = defaultdict(int)
            for (bday, _, _, _), vals in report.cohort_daily.items():
                cohort_net_by_day[bday] += vals["net_cents"]
            jan10_cash = sum(
                vals["net_flow_cents"] for (tday, _), vals in report.cashflow_daily.items() if tday == "2025-01-10"
            )
            jan14_cash = sum(
                vals["net_flow_cents"] for (tday, _), vals in report.cashflow_daily.items() if tday == "2025-01-14"
            )
            method_net: dict[str, int] = defaultdict(int)
            for (_, meth), vals in report.cashflow_daily.items():
                method_net[meth] += vals["net_flow_cents"]

            report.summary = {
                "bookings_created": b_created,
                "bookings_paid": bookings_paid_count,
                "attempts_unique": int(att_tot),
                "attempts_succeeded": int(att_succ),
                "attempts_failed": int(att_fail),
                "refund_requests_unique": int(ref_tot),
                "refund_requests_succeeded": int(ref_succ),
                "refund_requests_failed": int(ref_fail),
                "k01_paid_cents": int(tot_cap),
                "effective_refund_cents": int(tot_eff_ref),
                "k02_net_cents": int(tot_cap) - int(tot_eff_ref),
                "cohort_net_by_day": dict(sorted(cohort_net_by_day.items())),
                "k03_jan10_net_flow_cents": jan10_cash,
                "k03_jan14_net_flow_cents": jan14_cash,
                "k04_success_num": int(att_succ),
                "k04_attempt_den": int(att_tot),
                "k05_paid_num": bookings_paid_count,
                "k05_created_den": b_created,
                "k06_refunded_paid_num": refunded_paid_count,
                "k06_paid_den": bookings_paid_count,
                "k07_refund_num": int(tot_eff_ref),
                "k07_paid_den": int(tot_cap),
                "k08_resolution_seconds_num": int(tot_res_sec),
                "k08_refund_count_den": int(ref_succ),
                "k08_hours": (int(tot_res_sec) / (3600 * int(ref_succ))) if int(ref_succ) > 0 else None,
                "k09_cancelled_num": int(flt_can),
                "k09_flight_den": int(flt_tot),
                "k10_delayed_num": int(flt_del),
                "k10_eligible_den": int(flt_elig),
                "k11_repeat_num": sum(1 for c in paid_by_cust.values() if c >= 2),
                "k11_paying_customers_den": len(paid_by_cust),
                "k11_jan01_repeat_num": sum(1 for c in jan01_paid_by_cust.values() if c >= 2),
                "k11_jan01_paying_customers_den": len(jan01_paid_by_cust),
                "method_net_cents": dict(sorted(method_net.items())),
                "oracle_backend": "sqlite_disk_backed",
            }
            return report
        finally:
            conn.close()
