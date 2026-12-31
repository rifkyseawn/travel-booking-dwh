"""Offline single-file HTML dashboard renderer, T27 payload parity validator, and T28 artifact hygiene gate."""

from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.checks.parity import compute_business_digest
from travel_dwh.config import RuntimeSettings, resolve_repo_root
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC, format_utc_timestamp, sha256_bytes
from travel_dwh.ingest.manifest import read_dataset_identity
from travel_dwh.publish.freeze import verify_release_integrity
from travel_dwh.publish.gate import RenderOutput
from travel_dwh.publish.pointer import resolve_active_release
from travel_dwh.report.health import HealthProjection, build_mart_run_health

DASHBOARD_OWNERSHIP_MARKER = "<!-- travel-dwh:owned-dashboard v1 -->"
MAX_DASHBOARD_BYTES = 5 * 1024 * 1024  # 5 MiB planning budget (docs/demo.md)
FULL_DRILL_BOOKING_THRESHOLD = 500
BOUNDED_DRILL_SAMPLE_LIMIT = 20

_T28_FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("EXTERNAL_SCRIPT_OR_LINK", re.compile(r'(?i)<(?:script|link|img|iframe)[^>]+(?:src|href)\s*=\s*["\']https?://')),
    ("CSS_REMOTE_IMPORT", re.compile(r"(?i)@import\s+url\(\s*['\"]?https?://")),
    ("RUNTIME_NETWORK_CALL", re.compile(r"(?i)\b(?:fetch|XMLHttpRequest|sendBeacon|EventSource|WebSocket)\s*\(")),
    ("SECRET_ASSIGNMENT", re.compile(r"(?i)(?:api[_-]?key|secret[_-]?key|access[_-]?token|password|passwd)\s*[:=]\s*['\"]?[A-Za-z0-9_\-/.+=]{6,}")),
    ("KNOWN_TOKEN_PREFIX", re.compile(r"\b(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16}|sk-[A-Za-z0-9]{20,})\b")),
    ("PRIVATE_KEY_BLOCK", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("BEARER_TOKEN", re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._\-]{12,}")),
    ("UNIX_HOME_PATH", re.compile(r"(?:/home/[A-Za-z0-9._-]+|/Users/[A-Za-z0-9._-]+)")),
    ("WINDOWS_HOME_PATH", re.compile(r"[A-Za-z]:\\Users\\[^\\/\s\"']+")),
    ("TEMP_PYTEST_PATH", re.compile(r"/tmp/pytest-[^\s\"']+")),
)


def _escape_json_for_script(obj: Any) -> str:
    """Serialize JSON safely for inline <script type='application/json'> escaping script terminators."""
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return (
        raw.replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _load_sql_excerpts(repo_root: Path) -> dict[str, str]:
    targets = {
        "mart_booking_cohort_daily": repo_root / "warehouse/models/marts/mart_booking_cohort_daily.sql",
        "mart_cashflow_daily": repo_root / "warehouse/models/marts/mart_cashflow_daily.sql",
        "mart_payment_daily": repo_root / "warehouse/models/marts/mart_payment_daily.sql",
        "mart_flight_daily": repo_root / "warehouse/models/marts/mart_flight_daily.sql",
        "int_booking_economics": repo_root / "warehouse/models/intermediate/int_booking_economics.sql",
        "fanout_demo": repo_root / "warehouse/analyses/fanout_demo.sql",
    }
    excerpts: dict[str, str] = {}
    for key, path in targets.items():
        if path.is_file():
            excerpts[key] = path.read_text(encoding="utf-8").strip()
    return excerpts


def _detect_flight_source(conn: duckdb.DuckDBPyConnection) -> str:
    try:
        row = conn.execute(
            "SELECT DISTINCT source_system FROM staging.src_flights ORDER BY source_system LIMIT 1"
        ).fetchone()
        if row and row[0]:
            return str(row[0])
    except duckdb.Error:
        pass
    return "UNKNOWN"


def extract_snapshot_from_db(
    *,
    db_path: Path,
    settings: RuntimeSettings,
    release_id: str,
    cutoff_utc: str,
    business_digest: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Read a closed candidate or frozen release DuckDB read-only and build one dashboard snapshot object."""
    digest_str = (
        business_digest
        if business_digest is not None
        else compute_business_digest(db_path, settings).business_digest
    )

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")

        flight_source = _detect_flight_source(conn)
        total_bookings = int(conn.execute("SELECT COUNT(*) FROM facts.fact_bookings").fetchone()[0])
        sampled = total_bookings > FULL_DRILL_BOOKING_THRESHOLD

        cohort_total_groups = int(
            conn.execute("SELECT COUNT(*) FROM marts.mart_booking_cohort_daily").fetchone()[0]
        )
        cohort_cube_reduced = cohort_total_groups > 4000
        if cohort_cube_reduced:
            cohort_sql = """
                WITH top_routes AS (
                    SELECT origin, destination, airline_code
                    FROM marts.mart_booking_cohort_daily
                    GROUP BY origin, destination, airline_code
                    ORDER BY SUM(paid_cents) DESC, origin ASC, destination ASC, airline_code ASC
                    LIMIT 25
                ),
                tagged AS (
                    SELECT
                        c.booking_date_utc,
                        CASE WHEN t.origin IS NOT NULL THEN c.origin ELSE 'OTHER' END AS origin,
                        CASE WHEN t.origin IS NOT NULL THEN c.destination ELSE 'OTHER' END AS destination,
                        CASE WHEN t.origin IS NOT NULL THEN c.airline_code ELSE 'OTHER' END AS airline_code,
                        c.booking_count, c.paid_count, c.paid_cents,
                        c.refund_cents, c.net_cents, c.refunded_paid_count
                    FROM marts.mart_booking_cohort_daily c
                    LEFT JOIN top_routes t
                      ON c.origin = t.origin
                     AND c.destination = t.destination
                     AND c.airline_code = t.airline_code
                )
                SELECT CAST(booking_date_utc AS VARCHAR), origin, destination, airline_code,
                       CAST(SUM(booking_count) AS BIGINT),
                       CAST(SUM(paid_count) AS BIGINT),
                       CAST(SUM(paid_cents) AS BIGINT),
                       CAST(SUM(refund_cents) AS BIGINT),
                       CAST(SUM(net_cents) AS BIGINT),
                       CAST(SUM(refunded_paid_count) AS BIGINT)
                FROM tagged
                GROUP BY booking_date_utc, origin, destination, airline_code
                ORDER BY booking_date_utc, origin, destination, airline_code
            """
        else:
            cohort_sql = """
                SELECT CAST(booking_date_utc AS VARCHAR), origin, destination, airline_code,
                       booking_count, paid_count, paid_cents, refund_cents, net_cents, refunded_paid_count
                FROM marts.mart_booking_cohort_daily
                ORDER BY booking_date_utc, origin, destination, airline_code
            """

        cohort_rows = [
            {
                "booking_date_utc": str(r[0]),
                "origin": str(r[1]),
                "destination": str(r[2]),
                "airline_code": str(r[3]),
                "booking_count": int(r[4]),
                "paid_count": int(r[5]),
                "paid_cents": int(r[6]),
                "refund_cents": int(r[7]),
                "net_cents": int(r[8]),
                "refunded_paid_count": int(r[9]),
            }
            for r in conn.execute(cohort_sql).fetchall()
        ]

        cashflow_rows = [
            {
                "transaction_date_utc": str(r[0]),
                "method": str(r[1]),
                "capture_cents": int(r[2]),
                "refund_cents": int(r[3]),
                "net_flow_cents": int(r[4]),
                "successful_refund_count": int(r[5]),
                "resolution_seconds": int(r[6]),
            }
            for r in conn.execute(
                """
                SELECT CAST(transaction_date_utc AS VARCHAR), method,
                       capture_cents, refund_cents, net_flow_cents,
                       successful_refund_count, resolution_seconds
                FROM marts.mart_cashflow_daily
                ORDER BY transaction_date_utc, method
                """
            ).fetchall()
        ]

        payment_rows = [
            {
                "attempt_date_utc": str(r[0]),
                "method": str(r[1]),
                "attempt_count": int(r[2]),
                "success_count": int(r[3]),
                "failed_count": int(r[4]),
                "captured_cents": int(r[5]),
            }
            for r in conn.execute(
                """
                SELECT CAST(attempt_date_utc AS VARCHAR), method,
                       attempt_count, success_count, failed_count, captured_cents
                FROM marts.mart_payment_daily
                ORDER BY attempt_date_utc, method
                """
            ).fetchall()
        ]

        flight_total_groups = int(
            conn.execute("SELECT COUNT(*) FROM marts.mart_flight_daily").fetchone()[0]
        )
        flight_cube_reduced = flight_total_groups > 4000
        if flight_cube_reduced:
            flight_sql = """
                WITH top_routes AS (
                    SELECT origin, destination, airline_code
                    FROM marts.mart_flight_daily
                    GROUP BY origin, destination, airline_code
                    ORDER BY SUM(flight_count) DESC, origin ASC, destination ASC, airline_code ASC
                    LIMIT 25
                ),
                tagged AS (
                    SELECT
                        f.flight_date_local,
                        CASE WHEN t.origin IS NOT NULL THEN f.origin ELSE 'OTHER' END AS origin,
                        CASE WHEN t.origin IS NOT NULL THEN f.destination ELSE 'OTHER' END AS destination,
                        CASE WHEN t.origin IS NOT NULL THEN f.airline_code ELSE 'OTHER' END AS airline_code,
                        f.flight_count, f.cancelled_count, f.diverted_count,
                        f.eligible_count, f.delayed_count
                    FROM marts.mart_flight_daily f
                    LEFT JOIN top_routes t
                      ON f.origin = t.origin
                     AND f.destination = t.destination
                     AND f.airline_code = t.airline_code
                )
                SELECT CAST(flight_date_local AS VARCHAR), origin, destination, airline_code,
                       CAST(SUM(flight_count) AS BIGINT),
                       CAST(SUM(cancelled_count) AS BIGINT),
                       CAST(SUM(diverted_count) AS BIGINT),
                       CAST(SUM(eligible_count) AS BIGINT),
                       CAST(SUM(delayed_count) AS BIGINT)
                FROM tagged
                GROUP BY flight_date_local, origin, destination, airline_code
                ORDER BY flight_date_local, origin, destination, airline_code
            """
        else:
            flight_sql = """
                SELECT CAST(flight_date_local AS VARCHAR), origin, destination, airline_code,
                       flight_count, cancelled_count, diverted_count, eligible_count, delayed_count
                FROM marts.mart_flight_daily
                ORDER BY flight_date_local, origin, destination, airline_code
            """

        flight_rows = [
            {
                "flight_date_local": str(r[0]),
                "origin": str(r[1]),
                "destination": str(r[2]),
                "airline_code": str(r[3]),
                "flight_count": int(r[4]),
                "cancelled_count": int(r[5]),
                "diverted_count": int(r[6]),
                "eligible_count": int(r[7]),
                "delayed_count": int(r[8]),
            }
            for r in conn.execute(flight_sql).fetchall()
        ]

        # Exact all-period K11 computed in SQL (always exact even when mart_refund_impact is bounded for >500 bookings!)
        k11_row = conn.execute(
            """
            WITH cust_counts AS (
                SELECT customer_id, COUNT(DISTINCT booking_id) AS paid_bookings
                FROM marts.mart_refund_impact
                GROUP BY customer_id
            )
            SELECT
                COALESCE(SUM(CASE WHEN paid_bookings >= 2 THEN 1 ELSE 0 END), 0) AS repeat_customers,
                COUNT(*) AS paying_customers
            FROM cust_counts
            """
        ).fetchone()
        k11_exact = {
            "repeat_customers": int(k11_row[0]),
            "paying_customers": int(k11_row[1]),
        }

        impact_limit_sql = f" LIMIT {BOUNDED_DRILL_SAMPLE_LIMIT}" if sampled else ""
        impact_rows = [
            {
                "booking_id": str(r[0]),
                "customer_id": str(r[1]),
                "flight_id": str(r[2]),
                "booking_date_utc": str(r[3]),
                "flight_date_local": str(r[4]),
                "origin": str(r[5]),
                "destination": str(r[6]),
                "airline_code": str(r[7]),
                "outcome": str(r[8]),
                "paid_cents": int(r[9]),
                "refund_cents": int(r[10]),
                "has_refund": bool(r[11]),
            }
            for r in conn.execute(
                f"""
                SELECT booking_id, customer_id, flight_id,
                       CAST(booking_date_utc AS VARCHAR), CAST(flight_date_local AS VARCHAR),
                       origin, destination, airline_code, outcome,
                       paid_cents, refund_cents, has_refund
                FROM marts.mart_refund_impact
                ORDER BY booking_id ASC{impact_limit_sql}
                """
            ).fetchall()
        ]

        # Drill slices: complete for golden / <=500 bookings; bounded first-20 stable PKs at scale!
        drill_lim = f" LIMIT {BOUNDED_DRILL_SAMPLE_LIMIT}" if sampled else ""
        drill_bookings = [
            {
                "booking_id": str(r[0]),
                "customer_id": str(r[1]),
                "tier_at_booking": str(r[2]),
                "promo_code": str(r[3]),
                "flight_id": str(r[4]),
                "booking_date_utc": str(r[5]),
                "booked_at_utc": str(r[6]),
                "origin": str(r[7]),
                "destination": str(r[8]),
                "airline_code": str(r[9]),
                "paid_cents": int(r[10]),
                "refund_cents": int(r[11]),
                "net_cents": int(r[12]),
                "last_event_type": str(r[13]),
                "received_at_utc": str(r[14]) if r[14] is not None else None,
            }
            for r in conn.execute(
                f"""
                SELECT
                    b.booking_id, b.customer_id, c.tier, pr.promo_code, b.flight_id,
                    CAST(b.booking_date_utc AS VARCHAR),
                    strftime(b.booked_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ'),
                    f.origin, f.destination, f.airline_code,
                    e.paid_cents, e.refund_cents, e.net_cents, e.last_event_type,
                    strftime(sb.received_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ')
                FROM facts.fact_bookings b
                JOIN intermediate.int_booking_economics e ON b.booking_id = e.booking_id
                JOIN facts.fact_flight_operations f ON b.flight_id = f.flight_id
                JOIN dimensions.dim_customer c ON b.customer_sk = c.customer_sk
                JOIN dimensions.dim_promotion pr ON b.promo_sk = pr.promo_sk
                LEFT JOIN staging.src_bookings sb ON b.booking_id = sb.booking_id
                ORDER BY b.booking_id ASC{drill_lim}
                """
            ).fetchall()
        ]
        sample_booking_ids = [b["booking_id"] for b in drill_bookings]
        if sample_booking_ids:
            id_list_sql = ", ".join("'" + bid.replace("'", "''") + "'" for bid in sample_booking_ids)
            pay_where = f"WHERE p.booking_id IN ({id_list_sql})"
            ev_where = f"WHERE e.booking_id IN ({id_list_sql})"
        else:
            pay_where = "WHERE 1 = 0"
            ev_where = "WHERE 1 = 0"

        drill_payments = [
            {
                "payment_id": str(r[0]),
                "booking_id": str(r[1]),
                "method": str(r[2]),
                "status": str(r[3]),
                "attempt_date_utc": str(r[4]),
                "attempted_at_utc": str(r[5]),
                "requested_cents": int(r[6]),
                "captured_cents": int(r[7]),
                "received_at_utc": str(r[8]) if r[8] is not None else None,
            }
            for r in conn.execute(
                f"""
                SELECT
                    p.payment_id, p.booking_id, p.method, p.status,
                    CAST(p.attempt_date_utc AS VARCHAR),
                    strftime(p.attempted_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ'),
                    p.requested_cents, p.captured_cents,
                    strftime(sp.received_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ')
                FROM facts.fact_payments p
                LEFT JOIN staging.src_payments sp ON p.payment_id = sp.payment_id
                {pay_where}
                ORDER BY p.payment_id ASC
                """
            ).fetchall()
        ]

        drill_refunds = [
            {
                "refund_id": str(r[0]),
                "payment_id": str(r[1]),
                "booking_id": str(r[2]),
                "method": str(r[3]),
                "status": str(r[4]),
                "requested_at_utc": str(r[5]),
                "resolved_at_utc": str(r[6]),
                "resolution_date_utc": str(r[7]),
                "amount_cents": int(r[8]),
                "effective_refund_cents": int(r[9]),
                "received_at_utc": str(r[10]) if r[10] is not None else None,
            }
            for r in conn.execute(
                f"""
                SELECT
                    r.refund_id, r.payment_id, p.booking_id, p.method, r.status,
                    strftime(r.requested_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ'),
                    strftime(r.resolved_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ'),
                    CAST(r.resolution_date_utc AS VARCHAR),
                    r.amount_cents, r.effective_refund_cents,
                    strftime(sr.received_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ')
                FROM facts.fact_refunds r
                JOIN facts.fact_payments p ON r.payment_id = p.payment_id
                LEFT JOIN staging.src_refunds sr ON r.refund_id = sr.refund_id
                {pay_where}
                ORDER BY r.refund_id ASC
                """
            ).fetchall()
        ]

        drill_events = [
            {
                "event_id": str(r[0]),
                "booking_id": str(r[1]),
                "sequence_no": int(r[2]),
                "event_type": str(r[3]),
                "occurred_at_utc": str(r[4]),
            }
            for r in conn.execute(
                f"""
                SELECT
                    e.event_id, e.booking_id, e.sequence_no, e.event_type,
                    strftime(e.occurred_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ')
                FROM facts.fact_booking_status_events e
                {ev_where}
                ORDER BY e.booking_id ASC, e.sequence_no ASC
                """
            ).fetchall()
        ]

        drill_movements: list[dict[str, Any]] = []
        for p in drill_payments:
            if p["status"] == "SUCCEEDED":
                drill_movements.append(
                    {
                        "transaction_date_utc": p["attempt_date_utc"],
                        "movement_kind": "CAPTURE",
                        "movement_id": p["payment_id"],
                        "booking_id": p["booking_id"],
                        "method": p["method"],
                        "signed_cents": p["captured_cents"],
                        "event_at_utc": p["attempted_at_utc"],
                        "received_at_utc": p["received_at_utc"],
                    }
                )
        for r in drill_refunds:
            if r["status"] == "SUCCEEDED":
                drill_movements.append(
                    {
                        "transaction_date_utc": r["resolution_date_utc"],
                        "movement_kind": "REFUND",
                        "movement_id": r["refund_id"],
                        "booking_id": r["booking_id"],
                        "method": r["method"],
                        "signed_cents": -int(r["effective_refund_cents"]),
                        "event_at_utc": r["resolved_at_utc"],
                        "received_at_utc": r["received_at_utc"],
                    }
                )
        drill_movements.sort(key=lambda m: (m["transaction_date_utc"], m["movement_kind"], m["movement_id"]))

        drill_flights = [
            {
                "flight_id": str(r[0]),
                "flight_date_local": str(r[1]),
                "airline_code": str(r[2]),
                "flight_no": str(r[3]),
                "origin": str(r[4]),
                "destination": str(r[5]),
                "scheduled_dep_hhmm": str(r[6]),
                "outcome": str(r[7]),
                "arr_delay_min": int(r[8]) if r[8] is not None else None,
            }
            for r in conn.execute(
                f"""
                SELECT flight_id, CAST(flight_date_local AS VARCHAR), airline_code, flight_no,
                       origin, destination, scheduled_dep_hhmm, outcome, arr_delay_min
                FROM facts.fact_flight_operations
                ORDER BY flight_id ASC{drill_lim}
                """
            ).fetchall()
        ]

        # Fan-out comparison numbers (teaching proof, NOT feeding KPIs!)
        fo_row = conn.execute(
            """
            WITH bad_join AS (
                SELECT COALESCE(SUM(p.captured_cents), 0) AS bad_cap
                FROM facts.fact_bookings b
                JOIN facts.fact_payments p ON b.booking_id = p.booking_id AND p.status = 'SUCCEEDED'
                LEFT JOIN facts.fact_refunds r ON p.payment_id = r.payment_id AND r.status = 'SUCCEEDED'
            ),
            good_agg AS (
                SELECT COALESCE(SUM(paid_cents), 0) AS ok_cap, COALESCE(SUM(net_cents), 0) AS ok_net
                FROM intermediate.int_booking_economics
            )
            SELECT CAST(bad_join.bad_cap AS BIGINT), CAST(good_agg.ok_cap AS BIGINT), CAST(good_agg.ok_net AS BIGINT)
            FROM bad_join CROSS JOIN good_agg
            """
        ).fetchone()
        fanout_demo = {
            "bad_left_join_capture_cents": int(fo_row[0]),
            "correct_capture_cents": int(fo_row[1]),
            "inflation_cents": int(fo_row[0]) - int(fo_row[1]),
            "correct_net_cents": int(fo_row[2]),
        }

        b_dates = [r["booking_date_utc"] for r in cohort_rows]
        snap = {
            "release_id": release_id,
            "cutoff_utc": cutoff_utc,
            "business_digest": digest_str,
            "total_booking_population": total_bookings,
            "sampled_drill": sampled,
            "drill_sample_limit": BOUNDED_DRILL_SAMPLE_LIMIT if sampled else total_bookings,
            "cohort_cube_reduced": cohort_cube_reduced,
            "flight_cube_reduced": flight_cube_reduced,
            "k11_exact_all_period": k11_exact,
            "k11_truncated": sampled,
            "calendar_bounds": {
                "booking_min": min(b_dates) if b_dates else "",
                "booking_max": max(b_dates) if b_dates else "",
            },
            "mart_booking_cohort_daily": cohort_rows,
            "mart_cashflow_daily": cashflow_rows,
            "mart_payment_daily": payment_rows,
            "mart_flight_daily": flight_rows,
            "mart_refund_impact": impact_rows,
            "drill_bookings": drill_bookings,
            "drill_payments": drill_payments,
            "drill_refunds": drill_refunds,
            "drill_events": drill_events,
            "drill_movements": drill_movements,
            "drill_flights": drill_flights,
            "fanout_demo": fanout_demo,
        }
        return snap, flight_source
    finally:
        conn.close()


def _compute_ab_comparison(snap_a: Mapping[str, Any], snap_b: Mapping[str, Any]) -> dict[str, Any]:
    a_by_bid = {b["booking_id"]: b for b in snap_a.get("drill_bookings", [])}
    b_by_bid = {b["booking_id"]: b for b in snap_b.get("drill_bookings", [])}
    all_bids = sorted(set(a_by_bid.keys()) | set(b_by_bid.keys()))
    deltas: list[dict[str, Any]] = []
    a_total = sum(int(r["net_cents"]) for r in snap_a.get("mart_booking_cohort_daily", []))
    b_total = sum(int(r["net_cents"]) for r in snap_b.get("mart_booking_cohort_daily", []))
    for bid in all_bids:
        ab = a_by_bid.get(bid)
        bb = b_by_bid.get(bid)
        ref_b = bb or ab
        assert ref_b is not None
        a_net = int(ab["net_cents"]) if ab else 0
        b_net = int(bb["net_cents"]) if bb else 0
        deltas.append(
            {
                "booking_id": bid,
                "booking_date_utc": ref_b["booking_date_utc"],
                "customer_id": ref_b["customer_id"],
                "tier_at_booking": ref_b["tier_at_booking"],
                "a_net_cents": a_net,
                "b_net_cents": b_net,
                "delta_cents": b_net - a_net,
            }
        )
    return {
        "a_net_cents": a_total,
        "b_net_cents": b_total,
        "net_delta_cents": b_total - a_total,
        "booking_deltas": deltas,
    }


def assemble_html_from_payload(payload: Mapping[str, Any], *, repo_root: Path | None = None) -> bytes:
    """Inline CSS, JS, and escaped JSON payload into the portable single-file HTML template."""
    root = repo_root if repo_root is not None else resolve_repo_root()
    tpl = (root / "dashboard" / "templates" / "dashboard.html").read_text(encoding="utf-8")
    css = (root / "dashboard" / "assets" / "style.css").read_text(encoding="utf-8")
    js = (root / "dashboard" / "assets" / "app.js").read_text(encoding="utf-8")
    escaped_json = _escape_json_for_script(payload)
    html = (
        tpl.replace("/*__INLINE_CSS__*/", css)
        .replace("/*__INLINE_JS__*/", js)
        .replace("__PAYLOAD_JSON__", escaped_json)
    )
    return html.encode("utf-8")


def extract_embedded_payload(html_bytes: bytes) -> dict[str, Any]:
    """Parse the embedded JSON object from a rendered dashboard HTML byte string."""
    text = html_bytes.decode("utf-8")
    match = re.search(
        r'<script\s+id="travel-dwh-payload"\s+type="application/json">(.*?)</script>',
        text,
        flags=re.DOTALL,
    )
    if not match:
        raise ValueError("Missing <script id='travel-dwh-payload' type='application/json'> block.")
    return json.loads(match.group(1))


def validate_dashboard_payload_t27(
    *,
    html_bytes: bytes,
    candidate_db: Path,
    settings: RuntimeSettings,
    expected_snapshot_key: str,
) -> tuple[bool, str]:
    """T27: Independently verify embedded dashboard payload keys, exact integer sums, labels, and <=5 MiB cap."""
    if len(html_bytes) > MAX_DASHBOARD_BYTES:
        return False, f"Rendered HTML size {len(html_bytes)} bytes exceeds 5 MiB cap ({MAX_DASHBOARD_BYTES})."

    text = html_bytes.decode("utf-8", errors="replace")
    if DASHBOARD_OWNERSHIP_MARKER not in text:
        return False, "Missing dashboard ownership marker."
    if "Synthetic transactions" not in text:
        return False, "Missing mandatory 'Synthetic transactions' provenance label."

    try:
        payload = extract_embedded_payload(html_bytes)
    except (ValueError, json.JSONDecodeError) as exc:
        return False, f"Invalid embedded JSON payload: {exc}"

    if payload.get("schema_version") != SCHEMA_VERSION_V1:
        return False, f"Unsupported payload schema_version: {payload.get('schema_version')!r}"

    snapshots = payload.get("snapshots") or {}
    snap = snapshots.get(expected_snapshot_key)
    if not isinstance(snap, dict):
        return False, f"Missing expected snapshot '{expected_snapshot_key}' in payload."

    conn = duckdb.connect(str(candidate_db), read_only=True)
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")

        # 1) Exact comparison for all 4 daily aggregate marts (row-by-row when unreduced; exact per-day sums when reduced >4000 groups)!
        if snap.get("cohort_cube_reduced"):
            db_daily_c = [
                tuple(r)
                for r in conn.execute(
                    "SELECT CAST(booking_date_utc AS VARCHAR), "
                    "CAST(SUM(booking_count) AS BIGINT), CAST(SUM(paid_count) AS BIGINT), "
                    "CAST(SUM(paid_cents) AS BIGINT), CAST(SUM(refund_cents) AS BIGINT), "
                    "CAST(SUM(net_cents) AS BIGINT), CAST(SUM(refunded_paid_count) AS BIGINT) "
                    "FROM marts.mart_booking_cohort_daily GROUP BY booking_date_utc ORDER BY booking_date_utc"
                ).fetchall()
            ]
            pl_by_day_c: dict[str, list[int]] = {}
            for row in snap.get("mart_booking_cohort_daily", []):
                d = str(row["booking_date_utc"])
                acc = pl_by_day_c.setdefault(d, [0, 0, 0, 0, 0, 0])
                acc[0] += int(row["booking_count"])
                acc[1] += int(row["paid_count"])
                acc[2] += int(row["paid_cents"])
                acc[3] += int(row["refund_cents"])
                acc[4] += int(row["net_cents"])
                acc[5] += int(row["refunded_paid_count"])
            pl_daily_c = [(d, *pl_by_day_c[d]) for d in sorted(pl_by_day_c.keys())]
            if db_daily_c != pl_daily_c:
                return False, "T27 reduced-cube daily parity mismatch on mart_booking_cohort_daily."
        else:
            db_rows = [
                tuple(r)
                for r in conn.execute(
                    "SELECT CAST(booking_date_utc AS VARCHAR), origin, destination, airline_code, "
                    "booking_count, paid_count, paid_cents, refund_cents, net_cents, refunded_paid_count "
                    "FROM marts.mart_booking_cohort_daily ORDER BY booking_date_utc, origin, destination, airline_code"
                ).fetchall()
            ]
            cols = ("booking_date_utc", "origin", "destination", "airline_code", "booking_count", "paid_count", "paid_cents", "refund_cents", "net_cents", "refunded_paid_count")
            pl_rows = [tuple(row[c] for c in cols) for row in snap.get("mart_booking_cohort_daily", [])]
            if db_rows != pl_rows:
                return False, f"T27 parity mismatch on mart_booking_cohort_daily: db={len(db_rows)} rows vs payload={len(pl_rows)} rows."

        if snap.get("flight_cube_reduced"):
            db_daily_f = [
                tuple(r)
                for r in conn.execute(
                    "SELECT CAST(flight_date_local AS VARCHAR), "
                    "CAST(SUM(flight_count) AS BIGINT), CAST(SUM(cancelled_count) AS BIGINT), "
                    "CAST(SUM(diverted_count) AS BIGINT), CAST(SUM(eligible_count) AS BIGINT), "
                    "CAST(SUM(delayed_count) AS BIGINT) "
                    "FROM marts.mart_flight_daily GROUP BY flight_date_local ORDER BY flight_date_local"
                ).fetchall()
            ]
            pl_by_day_f: dict[str, list[int]] = {}
            for row in snap.get("mart_flight_daily", []):
                d = str(row["flight_date_local"])
                acc = pl_by_day_f.setdefault(d, [0, 0, 0, 0, 0])
                acc[0] += int(row["flight_count"])
                acc[1] += int(row["cancelled_count"])
                acc[2] += int(row["diverted_count"])
                acc[3] += int(row["eligible_count"])
                acc[4] += int(row["delayed_count"])
            pl_daily_f = [(d, *pl_by_day_f[d]) for d in sorted(pl_by_day_f.keys())]
            if db_daily_f != pl_daily_f:
                return False, "T27 reduced-cube daily parity mismatch on mart_flight_daily."
        else:
            db_rows = [
                tuple(r)
                for r in conn.execute(
                    "SELECT CAST(flight_date_local AS VARCHAR), origin, destination, airline_code, "
                    "flight_count, cancelled_count, diverted_count, eligible_count, delayed_count "
                    "FROM marts.mart_flight_daily ORDER BY flight_date_local, origin, destination, airline_code"
                ).fetchall()
            ]
            cols = ("flight_date_local", "origin", "destination", "airline_code", "flight_count", "cancelled_count", "diverted_count", "eligible_count", "delayed_count")
            pl_rows = [tuple(row[c] for c in cols) for row in snap.get("mart_flight_daily", [])]
            if db_rows != pl_rows:
                return False, f"T27 parity mismatch on mart_flight_daily: db={len(db_rows)} rows vs payload={len(pl_rows)} rows."

        checks = [
            (
                "mart_cashflow_daily",
                "SELECT CAST(transaction_date_utc AS VARCHAR), method, capture_cents, refund_cents, "
                "net_flow_cents, successful_refund_count, resolution_seconds "
                "FROM marts.mart_cashflow_daily ORDER BY transaction_date_utc, method",
                ("transaction_date_utc", "method", "capture_cents", "refund_cents", "net_flow_cents", "successful_refund_count", "resolution_seconds"),
            ),
            (
                "mart_payment_daily",
                "SELECT CAST(attempt_date_utc AS VARCHAR), method, attempt_count, success_count, failed_count, captured_cents "
                "FROM marts.mart_payment_daily ORDER BY attempt_date_utc, method",
                ("attempt_date_utc", "method", "attempt_count", "success_count", "failed_count", "captured_cents"),
            ),
        ]
        for mart_name, query, cols in checks:
            db_rows = [tuple(r) for r in conn.execute(query).fetchall()]
            pl_rows = [tuple(row[c] for c in cols) for row in snap.get(mart_name, [])]
            if db_rows != pl_rows:
                return False, f"T27 parity mismatch on {mart_name}: db={len(db_rows)} rows vs payload={len(pl_rows)} rows."

        # 2) Verify K11 exact all-period counts match SQL!
        k11_sql = conn.execute(
            """
            WITH c AS (SELECT customer_id, COUNT(DISTINCT booking_id) AS n FROM marts.mart_refund_impact GROUP BY customer_id)
            SELECT COALESCE(SUM(CASE WHEN n >= 2 THEN 1 ELSE 0 END), 0), COUNT(*) FROM c
            """
        ).fetchone()
        k11_pl = snap.get("k11_exact_all_period") or {}
        if (int(k11_sql[0]), int(k11_sql[1])) != (int(k11_pl.get("repeat_customers", -1)), int(k11_pl.get("paying_customers", -1))):
            return False, f"T27 K11 mismatch: sql={k11_sql} vs payload={k11_pl}."
    finally:
        conn.close()

    return True, f"T27 verified all 4 daily marts + K11 exact parity ({len(html_bytes)} bytes <= 5 MiB)."


def scan_artifact_hygiene_t28(
    html_bytes: bytes,
    *,
    extra_texts: Sequence[tuple[str, str]] = (),
) -> tuple[bool, list[str]]:
    """T28: Scan publishable HTML and auxiliary evidence strings for secrets, host paths, external fetches, or XSS terminators."""
    findings: list[str] = []
    text = html_bytes.decode("utf-8", errors="replace")

    # Verify the embedded payload JSON does not contain raw unescaped '</script' sequences.
    script_matches = re.findall(
        r'<script\s+id="travel-dwh-payload"\s+type="application/json">(.*?)</script>',
        text,
        flags=re.DOTALL,
    )
    if len(script_matches) != 1:
        findings.append("PAYLOAD_SCRIPT_BOUNDARY_INVALID")
    elif "</script" in script_matches[0].lower():
        findings.append("UNESCAPED_SCRIPT_TERMINATOR_IN_PAYLOAD")

    corpus: list[tuple[str, str]] = [("index.html", text), *extra_texts]
    for label, content in corpus:
        for rule_name, pattern in _T28_FORBIDDEN_PATTERNS:
            if pattern.search(content):
                findings.append(f"{label}:{rule_name}")

    return len(findings) == 0, findings


def render_candidate_dashboard(candidate_db: Path, ctx: Mapping[str, Any]) -> RenderOutput:
    """Production RendererCallable invoked by publish/gate.py during candidate validation."""
    settings: RuntimeSettings = ctx["settings"]
    dataset_id = str(ctx.get("dataset_id", "unknown"))
    mode = str(ctx.get("mode", "golden"))
    batch_id = str(ctx.get("batch_id") or "ACTIVE")
    cutoff_utc = str(ctx.get("cutoff_utc", ""))
    dataset_dir = Path(ctx["dataset_dir"]) if ctx.get("dataset_dir") else settings.dataset_dir(dataset_id)

    snap_label = batch_id if batch_id in {"A", "B", "C2"} else "ACTIVE"
    candidate_snap, flight_source = extract_snapshot_from_db(
        db_path=candidate_db,
        settings=settings,
        release_id=f"candidate_{ctx.get('run_id', 'pending')}",
        cutoff_utc=cutoff_utc,
    )

    snapshots: dict[str, Any] = {snap_label: candidate_snap}
    ab_comparison: dict[str, Any] | None = None

    # If golden mode and parent release A exists, embed A alongside B for interactive A/B toggle!
    parent_rel_id = ctx.get("parent_release")
    if mode == "golden" and snap_label == "B" and parent_rel_id:
        parent_dir = dataset_dir / "releases" / str(parent_rel_id)
        if (parent_dir / "warehouse.duckdb").is_file() and (parent_dir / "release.json").is_file():
            try:
                parent_frozen = verify_release_integrity(parent_dir)
                snap_a, _ = extract_snapshot_from_db(
                    db_path=parent_dir / "warehouse.duckdb",
                    settings=settings,
                    release_id=parent_frozen.release_id,
                    cutoff_utc=str(parent_frozen.release_manifest["cutoff_utc"]),
                    business_digest=str(parent_frozen.release_manifest["business_digest"]),
                )
                snapshots["A"] = snap_a
                ab_comparison = _compute_ab_comparison(snap_a, candidate_snap)
            except Exception:
                pass

    health_proj: HealthProjection = build_mart_run_health(
        dataset_dir=dataset_dir,
        dataset_id=dataset_id,
        settings=settings,
    )

    payload: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION_V1,
        "dataset_id": dataset_id,
        "mode": mode,
        "flight_source": flight_source,
        "active_release_id": health_proj.active_release_id or f"candidate_{ctx.get('run_id', 'pending')}",
        "default_snapshot": snap_label,
        "exported_at_utc": format_utc_timestamp(dt.datetime.now(UTC)),
        "snapshots": snapshots,
        "ab_comparison": ab_comparison,
        "health": health_proj.to_dict(),
        "sql_excerpts": _load_sql_excerpts(settings.repo_root),
    }

    html_bytes = assemble_html_from_payload(payload, repo_root=settings.repo_root)
    t27_ok, t27_detail = validate_dashboard_payload_t27(
        html_bytes=html_bytes,
        candidate_db=candidate_db,
        settings=settings,
        expected_snapshot_key=snap_label,
    )
    t28_ok, t28_findings = scan_artifact_hygiene_t28(html_bytes)
    t28_detail = (
        "T28 passed: zero external fetches, secrets, host paths, or unsafe script terminators."
        if t28_ok
        else f"T28 failed: {', '.join(t28_findings)}"
    )
    return RenderOutput(
        html_bytes=html_bytes,
        payload_digest=sha256_bytes(html_bytes),
        t27_passed=t27_ok,
        t28_passed=t28_ok,
        t27_detail=t27_detail,
        t28_detail=t28_detail,
    )


def render_dataset_dashboard(
    *,
    dataset_id: str,
    settings: RuntimeSettings,
    scratch_health_db: Path | None = None,
) -> tuple[RenderOutput, HealthProjection]:
    """Rebuild derived HTML and mart_run_health strictly from pinned active release, ancestor A (if golden), and journal."""
    dataset_dir = settings.dataset_dir(dataset_id)
    identity_doc = read_dataset_identity(dataset_dir)
    active = resolve_active_release(dataset_dir)
    if active is None:
        raise RuntimeError(f"Dataset '{dataset_id}' has no committed active release to report.")
    pointer, active_frozen = active

    accepted_ids = [str(p["batch_id"]) for p in active_frozen.release_manifest["accepted"]]
    active_label = accepted_ids[-1] if accepted_ids and accepted_ids[-1] in {"A", "B", "C2"} else "ACTIVE"
    active_db = active_frozen.release_dir / "warehouse.duckdb"
    active_snap, flight_source = extract_snapshot_from_db(
        db_path=active_db,
        settings=settings,
        release_id=active_frozen.release_id,
        cutoff_utc=str(active_frozen.release_manifest["cutoff_utc"]),
        business_digest=str(active_frozen.release_manifest["business_digest"]),
    )

    snapshots: dict[str, Any] = {active_label: active_snap}
    ab_comparison: dict[str, Any] | None = None

    # In golden mode, walk parent_release to attach pinned A snapshot beside active B!
    parent_rel_id = active_frozen.release_manifest.get("parent_release")
    if identity_doc["mode"] == "golden" and active_label == "B" and parent_rel_id:
        parent_dir = dataset_dir / "releases" / str(parent_rel_id)
        if parent_dir.is_dir():
            parent_frozen = verify_release_integrity(parent_dir)
            snap_a, _ = extract_snapshot_from_db(
                db_path=parent_dir / "warehouse.duckdb",
                settings=settings,
                release_id=parent_frozen.release_id,
                cutoff_utc=str(parent_frozen.release_manifest["cutoff_utc"]),
                business_digest=str(parent_frozen.release_manifest["business_digest"]),
            )
            snapshots["A"] = snap_a
            ab_comparison = _compute_ab_comparison(snap_a, active_snap)

    health_proj = build_mart_run_health(
        dataset_dir=dataset_dir,
        dataset_id=dataset_id,
        settings=settings,
        scratch_db=scratch_health_db,
    )

    payload: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION_V1,
        "dataset_id": dataset_id,
        "mode": identity_doc["mode"],
        "flight_source": flight_source,
        "active_release_id": pointer.release_id,
        "active_generation": pointer.generation,
        "default_snapshot": active_label,
        "exported_at_utc": format_utc_timestamp(dt.datetime.now(UTC)),
        "snapshots": snapshots,
        "ab_comparison": ab_comparison,
        "health": health_proj.to_dict(),
        "sql_excerpts": _load_sql_excerpts(settings.repo_root),
    }

    html_bytes = assemble_html_from_payload(payload, repo_root=settings.repo_root)
    t27_ok, t27_detail = validate_dashboard_payload_t27(
        html_bytes=html_bytes,
        candidate_db=active_db,
        settings=settings,
        expected_snapshot_key=active_label,
    )
    t28_ok, t28_findings = scan_artifact_hygiene_t28(html_bytes)
    t28_detail = (
        "T28 passed: zero external fetches, secrets, host paths, or unsafe script terminators."
        if t28_ok
        else f"T28 failed: {', '.join(t28_findings)}"
    )
    return (
        RenderOutput(
            html_bytes=html_bytes,
            payload_digest=sha256_bytes(html_bytes),
            t27_passed=t27_ok,
            t28_passed=t28_ok,
            t27_detail=t27_detail,
            t28_detail=t28_detail,
        ),
        health_proj,
    )
