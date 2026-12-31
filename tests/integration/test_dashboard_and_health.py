"""Integration tests for public test suite (offline HTML renderer, mart_run_health, T27 parity, T28 hygiene, bounded sample & XSS)."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import duckdb
import pytest

from travel_dwh.batch.retry import execute_sealed_batch
from travel_dwh.cli import get_default_renderer
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_OK,
    resolve_repo_root,
    resolve_settings,
)
from travel_dwh.ingest.landing import load_golden_batch_delivery, seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, compute_golden_base_digest
from travel_dwh.report.health import build_mart_run_health
from travel_dwh.report.render import (
    BOUNDED_DRILL_SAMPLE_LIMIT,
    MAX_DASHBOARD_BYTES,
    assemble_html_from_payload,
    extract_embedded_payload,
    render_candidate_dashboard,
    render_dataset_dashboard,
    scan_artifact_hygiene_t28,
    validate_dashboard_payload_t27,
)

REPO_ROOT = resolve_repo_root()
GOLDEN_DIR = REPO_ROOT / "tests" / "fixtures" / "golden"
@pytest.mark.integration
def test_real_renderer_golden_a_b_c_health_and_t27_t28(tmp_path: Path) -> None:
    """Prove production renderer binds into publisher, preserves C incident over active B, and passes T27/T28."""
    assert get_default_renderer() is render_candidate_dashboard

    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_id = "golden_dashboard"
    dataset_dir = settings.dataset_dir(dataset_id)
    identity = build_identity_document(
        dataset_id=dataset_id,
        mode="golden",
        base_digest=compute_golden_base_digest(GOLDEN_DIR),
        generator_version=None,
        seed=None,
        preset=None,
        business_parameters={"calendar": "2025-01"},
    )
    sealed = {
        bid: seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=load_golden_batch_delivery(GOLDEN_DIR, bid),
            settings=settings,
        )
        for bid in ("A", "B", "C")
    }

    res_a = execute_sealed_batch(
        dataset_id=dataset_id, sealed_batch=sealed["A"], settings=settings, renderer=render_candidate_dashboard
    )
    assert res_a.exit_code == EXIT_OK and res_a.frozen_release is not None
    res_b = execute_sealed_batch(
        dataset_id=dataset_id, sealed_batch=sealed["B"], settings=settings, renderer=render_candidate_dashboard
    )
    assert res_b.exit_code == EXIT_OK and res_b.frozen_release is not None
    res_c = execute_sealed_batch(
        dataset_id=dataset_id, sealed_batch=sealed["C"], settings=settings, renderer=render_candidate_dashboard
    )
    assert res_c.exit_code == EXIT_CONTRACT_OR_BUSINESS and res_c.reason_code == "OVER_REFUND"

    # Build mart_run_health in a private scratch DuckDB (never mutating sealed B warehouse.duckdb!).
    scratch_health = tmp_path / "health_scratch.duckdb"
    rendered, health = render_dataset_dashboard(
        dataset_id=dataset_id,
        settings=settings,
        scratch_health_db=scratch_health,
    )
    assert rendered.t27_passed, rendered.t27_detail
    assert rendered.t28_passed, rendered.t28_detail
    assert len(rendered.html_bytes) <= MAX_DASHBOARD_BYTES

    # Verify mart_run_health scratch table exists with exact contract columns!
    conn = duckdb.connect(str(scratch_health), read_only=True)
    try:
        cols = [
            r[0]
            for r in conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'mart_run_health' ORDER BY ordinal_position"
            ).fetchall()
        ]
        for expected_col in (
            "run_id",
            "check_id",
            "dataset_id",
            "batch_id",
            "release_id",
            "status",
            "population",
            "failures",
            "threshold",
            "reason_code",
            "evidence_path",
            "checked_at_utc",
        ):
            assert expected_col in cols
        row_count = int(conn.execute("SELECT COUNT(*) FROM mart_run_health").fetchone()[0])
        assert row_count >= 20
    finally:
        conn.close()

    # Inspect embedded payload: both A and B snapshots, exact A/B net 33000 -> 32000, Jan 10 -3000, C incident visible!
    payload = extract_embedded_payload(rendered.html_bytes)
    assert payload["default_snapshot"] == "B"
    assert set(payload["snapshots"].keys()) == {"A", "B"}
    assert payload["ab_comparison"]["a_net_cents"] == 33000
    assert payload["ab_comparison"]["b_net_cents"] == 32000
    assert payload["ab_comparison"]["net_delta_cents"] == -1000
    assert payload["snapshots"]["B"]["fanout_demo"]["bad_left_join_capture_cents"] == 60000
    assert payload["snapshots"]["B"]["fanout_demo"]["correct_capture_cents"] == 50000
    assert payload["health"]["active_release_id"] == res_b.frozen_release.release_id
    assert payload["health"]["latest_c_incident"] is not None
    assert payload["health"]["latest_c_incident"]["batch_id"] == "C"
    assert payload["health"]["latest_c_incident"]["reason_code"] == "OVER_REFUND"
    assert health.replay_summary["total_audited_replays"] >= 1
    assert health.late_business_events_total >= 1

    # Negative T27 tamper check: altering a single cent in embedded JSON MUST fail T27!
    tampered_payload = json.loads(json.dumps(payload))
    tampered_payload["snapshots"]["B"]["mart_booking_cohort_daily"][0]["net_cents"] += 1
    tampered_html = assemble_html_from_payload(tampered_payload, repo_root=REPO_ROOT)
    t27_ok, t27_msg = validate_dashboard_payload_t27(
        html_bytes=tampered_html,
        candidate_db=res_b.frozen_release.release_dir / "warehouse.duckdb",
        settings=settings,
        expected_snapshot_key="B",
    )
    assert not t27_ok and "mismatch" in t27_msg.lower()
@pytest.mark.unit
def test_t28_canaries_xss_escaping_blank_and_bounded_synthetic_sample(tmp_path: Path) -> None:
    """Exercise T28 secret/path/CDN canaries, XSS script-terminator escaping, blank population, and >500-booking sampling."""
    # 1) Malicious XSS payload strings must be safely escaped inside JSON and pass T28!
    malicious_payload = {
        "schema_version": 1,
        "dataset_id": "xss_test",
        "mode": "synthetic",
        "flight_source": "SIMULATOR",
        "active_release_id": "rel_xss",
        "default_snapshot": "ACTIVE",
        "exported_at_utc": "2025-02-03T00:00:00.000000Z",
        "snapshots": {
            "ACTIVE": {
                "release_id": "rel_xss",
                "cutoff_utc": "2025-02-03T00:00:00.000000Z",
                "business_digest": "a" * 64,
                "total_booking_population": 0,
                "sampled_drill": False,
                "drill_sample_limit": 0,
                "k11_exact_all_period": {"repeat_customers": 0, "paying_customers": 0},
                "k11_truncated": False,
                "calendar_bounds": {"booking_min": "", "booking_max": ""},
                "mart_booking_cohort_daily": [],
                "mart_cashflow_daily": [],
                "mart_payment_daily": [],
                "mart_flight_daily": [],
                "mart_refund_impact": [],
                "drill_bookings": [],
                "drill_payments": [],
                "drill_refunds": [],
                "drill_events": [],
                "drill_movements": [],
                "drill_flights": [],
                "fanout_demo": {
                    "bad_left_join_capture_cents": 0,
                    "correct_capture_cents": 0,
                    "inflation_cents": 0,
                    "correct_net_cents": 0,
                },
                "note": "</script><script>alert('xss')</script>&<img>",
            }
        },
        "health": None,
        "sql_excerpts": {},
    }
    xss_html = assemble_html_from_payload(malicious_payload, repo_root=REPO_ROOT)
    ok_xss, findings_xss = scan_artifact_hygiene_t28(xss_html)
    assert ok_xss, findings_xss
    parsed = extract_embedded_payload(xss_html)
    assert parsed["snapshots"]["ACTIVE"]["note"] == "</script><script>alert('xss')</script>&<img>"

    # 2) T28 dummy canaries MUST be caught!
    for label, canary in (
        ("secret", "api_key=DUMMY_SECRET_TOKEN_987654321"),
        ("github_token", "ghp_1234567890abcdefghij1234567890abcd"),
        ("unix_path", "/home/alice/private/project"),
        ("win_path", r"C:\Users\alice\Desktop\secret.csv"),
        ("cdn", '<script src="https://cdn.example.invalid/chart.js"></script>'),
    ):
        ok_c, f_c = scan_artifact_hygiene_t28(xss_html, extra_texts=[(label, canary)])
        assert not ok_c and len(f_c) >= 1, f"T28 missed canary '{label}'"

    # 3) Bounded synthetic-shaped database (600 bookings > 500 threshold) triggers bounded 20-row drill & passes T27/T28!
    synth_db = tmp_path / "synth_600.duckdb"
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var_s"), "disk_floor_gib": 0.0},
    )
    conn = duckdb.connect(str(synth_db))
    try:
        conn.execute("SET TimeZone = 'UTC'")
        for sc in ("staging", "dimensions", "facts", "intermediate", "marts"):
            conn.execute(f"CREATE SCHEMA {sc}")
        conn.execute("CREATE TABLE staging.src_flights (flight_id VARCHAR, source_system VARCHAR)")
        conn.execute("INSERT INTO staging.src_flights VALUES ('F00000001', 'SIMULATOR')")
        conn.execute("CREATE TABLE staging.src_bookings (booking_id VARCHAR, received_at_utc TIMESTAMPTZ)")
        conn.execute("CREATE TABLE staging.src_payments (payment_id VARCHAR, received_at_utc TIMESTAMPTZ)")
        conn.execute("CREATE TABLE staging.src_refunds (refund_id VARCHAR, received_at_utc TIMESTAMPTZ)")
        conn.execute("CREATE TABLE dimensions.dim_date (date_day DATE)")
        conn.execute("CREATE TABLE dimensions.dim_customer (customer_sk VARCHAR, customer_id VARCHAR, tier VARCHAR)")
        conn.execute("CREATE TABLE dimensions.dim_airline (airline_sk VARCHAR, airline_code VARCHAR)")
        conn.execute("CREATE TABLE dimensions.dim_airport (airport_sk VARCHAR, airport_code VARCHAR)")
        conn.execute("CREATE TABLE dimensions.dim_promotion (promo_sk VARCHAR, promo_id VARCHAR, promo_code VARCHAR)")
        conn.execute("CREATE TABLE dimensions.dim_payment_method (method_sk VARCHAR, method VARCHAR)")
        conn.execute(
            "CREATE TABLE facts.fact_flight_operations (flight_id VARCHAR, flight_date_local DATE, "
            "airline_code VARCHAR, flight_no VARCHAR, origin VARCHAR, destination VARCHAR, "
            "scheduled_dep_hhmm VARCHAR, outcome VARCHAR, arr_delay_min INTEGER)"
        )
        conn.execute(
            "CREATE TABLE facts.fact_bookings (booking_id VARCHAR, customer_id VARCHAR, flight_id VARCHAR, "
            "booking_date_utc DATE, booked_at_utc TIMESTAMPTZ, customer_sk VARCHAR, promo_sk VARCHAR)"
        )
        conn.execute(
            "CREATE TABLE facts.fact_payments (payment_id VARCHAR, booking_id VARCHAR, method VARCHAR, "
            "status VARCHAR, attempt_date_utc DATE, attempted_at_utc TIMESTAMPTZ, requested_cents BIGINT, captured_cents BIGINT)"
        )
        conn.execute(
            "CREATE TABLE facts.fact_refunds (refund_id VARCHAR, payment_id VARCHAR, status VARCHAR, "
            "requested_at_utc TIMESTAMPTZ, resolved_at_utc TIMESTAMPTZ, resolution_date_utc DATE, "
            "amount_cents BIGINT, effective_refund_cents BIGINT)"
        )
        conn.execute(
            "CREATE TABLE facts.fact_booking_status_events (event_id VARCHAR, booking_id VARCHAR, "
            "sequence_no INTEGER, event_type VARCHAR, occurred_at_utc TIMESTAMPTZ)"
        )
        conn.execute("CREATE TABLE intermediate.int_capture_by_booking (booking_id VARCHAR)")
        conn.execute("CREATE TABLE intermediate.int_refund_by_booking (booking_id VARCHAR)")
        conn.execute(
            "CREATE TABLE intermediate.int_booking_economics (booking_id VARCHAR, paid_cents BIGINT, "
            "refund_cents BIGINT, net_cents BIGINT, last_event_type VARCHAR)"
        )
        conn.execute(
            "CREATE TABLE marts.mart_booking_cohort_daily (booking_date_utc DATE, origin VARCHAR, destination VARCHAR, "
            "airline_code VARCHAR, booking_count BIGINT, paid_count BIGINT, paid_cents BIGINT, refund_cents BIGINT, "
            "net_cents BIGINT, refunded_paid_count BIGINT)"
        )
        conn.execute(
            "CREATE TABLE marts.mart_cashflow_daily (transaction_date_utc DATE, method VARCHAR, capture_cents BIGINT, "
            "refund_cents BIGINT, net_flow_cents BIGINT, successful_refund_count BIGINT, resolution_seconds BIGINT)"
        )
        conn.execute(
            "CREATE TABLE marts.mart_payment_daily (attempt_date_utc DATE, method VARCHAR, attempt_count BIGINT, "
            "success_count BIGINT, failed_count BIGINT, captured_cents BIGINT)"
        )
        conn.execute(
            "CREATE TABLE marts.mart_flight_daily (flight_date_local DATE, origin VARCHAR, destination VARCHAR, "
            "airline_code VARCHAR, flight_count BIGINT, cancelled_count BIGINT, diverted_count BIGINT, "
            "eligible_count BIGINT, delayed_count BIGINT)"
        )
        conn.execute(
            "CREATE TABLE marts.mart_refund_impact (booking_id VARCHAR, customer_id VARCHAR, flight_id VARCHAR, "
            "booking_date_utc DATE, flight_date_local DATE, origin VARCHAR, destination VARCHAR, airline_code VARCHAR, "
            "outcome VARCHAR, paid_cents BIGINT, refund_cents BIGINT, has_refund BOOLEAN)"
        )

        ts = dt.datetime(2025, 1, 5, 12, 0, 0, tzinfo=dt.UTC)
        conn.execute("INSERT INTO dimensions.dim_date VALUES (DATE '2025-01-05')")
        conn.execute("INSERT INTO dimensions.dim_customer VALUES ('csk1', 'C00000001', 'BASIC')")
        conn.execute("INSERT INTO dimensions.dim_airline VALUES ('ask1', 'AX')")
        conn.execute("INSERT INTO dimensions.dim_airport VALUES ('ap1', 'JFK'), ('ap2', 'ORD')")
        conn.execute("INSERT INTO dimensions.dim_promotion VALUES ('psk0', 'NO_PROMO', 'NO_PROMO')")
        conn.execute("INSERT INTO dimensions.dim_payment_method VALUES ('msk1', 'CARD')")
        conn.execute(
            "INSERT INTO facts.fact_flight_operations VALUES "
            "('F00000001', DATE '2025-01-10', 'AX', '0001', 'JFK', 'ORD', '0900', 'ON_TIME', 0)"
        )
        # Insert 600 synthetic bookings (300 unique customers buying 2 times each -> K11 = 300/300).
        b_rows, e_rows, p_rows, imp_rows = [], [], [], []
        for i in range(1, 601):
            bid = f"B{i:08d}"
            cid = f"C{((i - 1) % 300) + 1:08d}"
            b_rows.append((bid, cid, "F00000001", dt.date(2025, 1, 5), ts, "csk1", "psk0"))
            e_rows.append((bid, 10000, 0, 10000, "PAID"))
            p_rows.append((f"P{i:08d}-1", bid, "CARD", "SUCCEEDED", dt.date(2025, 1, 5), ts, 10000, 10000))
            imp_rows.append((bid, cid, "F00000001", dt.date(2025, 1, 5), dt.date(2025, 1, 10), "JFK", "ORD", "AX", "ON_TIME", 10000, 0, False))
        conn.executemany("INSERT INTO facts.fact_bookings VALUES (?, ?, ?, ?, ?, ?, ?)", b_rows)
        conn.executemany("INSERT INTO intermediate.int_booking_economics VALUES (?, ?, ?, ?, ?)", e_rows)
        conn.executemany("INSERT INTO facts.fact_payments VALUES (?, ?, ?, ?, ?, ?, ?, ?)", p_rows)
        conn.executemany("INSERT INTO marts.mart_refund_impact VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", imp_rows)
        conn.execute(
            "INSERT INTO marts.mart_booking_cohort_daily VALUES (DATE '2025-01-05', 'JFK', 'ORD', 'AX', 600, 600, 6000000, 0, 6000000, 0)"
        )
        conn.execute("INSERT INTO marts.mart_cashflow_daily VALUES (DATE '2025-01-05', 'CARD', 6000000, 0, 6000000, 0, 0)")
        conn.execute("INSERT INTO marts.mart_payment_daily VALUES (DATE '2025-01-05', 'CARD', 600, 600, 0, 6000000)")
        conn.execute("INSERT INTO marts.mart_flight_daily VALUES (DATE '2025-01-10', 'JFK', 'ORD', 'AX', 1, 0, 0, 1, 0)")
        conn.execute("CHECKPOINT")
    finally:
        conn.close()

    out = render_candidate_dashboard(
        synth_db,
        {
            "settings": settings,
            "dataset_id": "synth_600",
            "mode": "synthetic",
            "batch_id": "B",
            "cutoff_utc": "2025-02-03T00:00:00.000000Z",
            "run_id": "run_s600",
            "dataset_dir": settings.dataset_dir("synth_600"),
        },
    )
    assert out.t27_passed, out.t27_detail
    assert out.t28_passed, out.t28_detail
    assert len(out.html_bytes) <= MAX_DASHBOARD_BYTES
    pl = extract_embedded_payload(out.html_bytes)
    snap = pl["snapshots"]["B"]
    assert snap["sampled_drill"] is True
    assert snap["total_booking_population"] == 600
    assert len(snap["drill_bookings"]) == BOUNDED_DRILL_SAMPLE_LIMIT
    assert snap["k11_exact_all_period"] == {"repeat_customers": 300, "paying_customers": 300}

    # Verify build_mart_run_health cleanly handles an empty/new dataset directory without crashing!
    empty_health = build_mart_run_health(
        dataset_dir=tmp_path / "no_runs_yet",
        dataset_id="empty_ds",
        settings=settings,
    )
    assert empty_health.active_release_id is None
    assert empty_health.health_rows == []
