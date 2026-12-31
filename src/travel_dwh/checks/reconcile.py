"""Independent raw-to-warehouse reconciliation and fan-out counterexample verification (T16, T18)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.checks.raw import (
    RAW_FEEDS,
    ControlFinding,
    GroupDiscrepancy,
    RawControlReport,
    compare_group_maps,
    compute_raw_controls_from_batch_files,
)
from travel_dwh.config import RuntimeSettings
from travel_dwh.ingest.manifest import SealedBatch


@dataclass
class ReconciliationReport:
    """Zero-tolerance bidirectional comparison between sealed originals and warehouse DuckDB tables."""

    batch_ids: tuple[str, ...]
    oracle_ok: bool
    oracle_findings: list[ControlFinding] = field(default_factory=list)
    discrepancies: list[GroupDiscrepancy] = field(default_factory=list)
    totals: dict[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.oracle_ok and len(self.discrepancies) == 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "batch_ids": list(self.batch_ids),
            "oracle_ok": self.oracle_ok,
            "oracle_findings": [asdict(f) for f in self.oracle_findings],
            "discrepancy_count": len(self.discrepancies),
            "discrepancies": [asdict(d) for d in self.discrepancies[:100]],
            "totals": self.totals,
        }


def _collect_original_files_from_sealed_batches(
    sealed_batches: Sequence[SealedBatch],
) -> list[tuple[str, dict[str, list[Path]]]]:
    batch_files: list[tuple[str, dict[str, list[Path]]]] = []
    for sealed in sealed_batches:
        feed_map: dict[str, list[Path]] = {}
        for feed in RAW_FEEDS:
            fm = sealed.feed_manifests[feed]
            originals = [
                sealed.dataset_dir / e["path"]
                for e in sorted(fm["files"], key=lambda item: item["path"])
                if e["kind"] == "ORIGINAL"
            ]
            feed_map[feed] = originals
        batch_files.append((sealed.batch_id, feed_map))
    return batch_files


def reconcile_candidate_against_raw(
    *,
    candidate_db: Path,
    sealed_batches: Sequence[SealedBatch],
    settings: RuntimeSettings,
) -> tuple[ReconciliationReport, RawControlReport]:
    """Compare every key and grouped measure in candidate_db (read-only) against independent raw controls."""
    batch_files = _collect_original_files_from_sealed_batches(sealed_batches)
    oracle = compute_raw_controls_from_batch_files(batch_files)

    report = ReconciliationReport(
        batch_ids=tuple(b.batch_id for b in sealed_batches),
        oracle_ok=oracle.ok,
        oracle_findings=list(oracle.findings),
    )

    conn = duckdb.connect(str(candidate_db), read_only=True)
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")

        # 1) Compare int_booking_economics per booking_id (including tier & promo lookup via fact_bookings).
        econ_actual: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in conn.execute(
            """
            SELECT
                e.booking_id, e.paid_cents, e.refund_cents, e.net_cents,
                e.attempt_count, e.success_count, e.refund_count, e.resolution_seconds,
                e.paid_flag, e.has_refund, e.last_event_type, c.tier, pr.promo_code
            FROM intermediate.int_booking_economics e
            JOIN facts.fact_bookings b ON e.booking_id = b.booking_id
            JOIN dimensions.dim_customer c ON b.customer_sk = c.customer_sk
            JOIN dimensions.dim_promotion pr ON b.promo_sk = pr.promo_sk
            """
        ).fetchall():
            econ_actual[(row[0],)] = {
                "booking_id": row[0],
                "paid_cents": int(row[1]),
                "refund_cents": int(row[2]),
                "net_cents": int(row[3]),
                "attempt_count": int(row[4]),
                "success_count": int(row[5]),
                "refund_count": int(row[6]),
                "resolution_seconds": int(row[7]),
                "paid_flag": bool(row[8]),
                "has_refund": bool(row[9]),
                "last_event_type": row[10],
                "tier_at_booking": row[11],
                "promo_code": row[12],
            }
        report.discrepancies.extend(
            compare_group_maps(
                {(k,): v for k, v in oracle.booking_economics.items()},
                econ_actual,
                relation="int_booking_economics",
            )
        )

        # 2) Compare mart_booking_cohort_daily
        cohort_actual: dict[tuple[Any, ...], dict[str, int]] = {}
        for row in conn.execute(
            """
            SELECT CAST(booking_date_utc AS VARCHAR), origin, destination, airline_code,
                   booking_count, paid_count, paid_cents, refund_cents, net_cents, refunded_paid_count
            FROM marts.mart_booking_cohort_daily
            """
        ).fetchall():
            cohort_actual[(row[0], row[1], row[2], row[3])] = {
                "booking_count": int(row[4]),
                "paid_count": int(row[5]),
                "paid_cents": int(row[6]),
                "refund_cents": int(row[7]),
                "net_cents": int(row[8]),
                "refunded_paid_count": int(row[9]),
            }
        report.discrepancies.extend(
            compare_group_maps(oracle.cohort_daily, cohort_actual, relation="mart_booking_cohort_daily")
        )

        # 3) Compare mart_cashflow_daily
        cash_actual: dict[tuple[Any, ...], dict[str, int]] = {}
        for row in conn.execute(
            """
            SELECT CAST(transaction_date_utc AS VARCHAR), method,
                   capture_cents, refund_cents, net_flow_cents, successful_refund_count, resolution_seconds
            FROM marts.mart_cashflow_daily
            """
        ).fetchall():
            cash_actual[(row[0], row[1])] = {
                "capture_cents": int(row[2]),
                "refund_cents": int(row[3]),
                "net_flow_cents": int(row[4]),
                "successful_refund_count": int(row[5]),
                "resolution_seconds": int(row[6]),
            }
        report.discrepancies.extend(
            compare_group_maps(oracle.cashflow_daily, cash_actual, relation="mart_cashflow_daily")
        )

        # 4) Compare mart_payment_daily
        pay_actual: dict[tuple[Any, ...], dict[str, int]] = {}
        for row in conn.execute(
            """
            SELECT CAST(attempt_date_utc AS VARCHAR), method,
                   attempt_count, success_count, failed_count, captured_cents
            FROM marts.mart_payment_daily
            """
        ).fetchall():
            pay_actual[(row[0], row[1])] = {
                "attempt_count": int(row[2]),
                "success_count": int(row[3]),
                "failed_count": int(row[4]),
                "captured_cents": int(row[5]),
            }
        report.discrepancies.extend(
            compare_group_maps(oracle.payment_daily, pay_actual, relation="mart_payment_daily")
        )

        # 5) Compare mart_flight_daily
        flt_actual: dict[tuple[Any, ...], dict[str, int]] = {}
        for row in conn.execute(
            """
            SELECT CAST(flight_date_local AS VARCHAR), origin, destination, airline_code,
                   flight_count, cancelled_count, diverted_count, eligible_count, delayed_count
            FROM marts.mart_flight_daily
            """
        ).fetchall():
            flt_actual[(row[0], row[1], row[2], row[3])] = {
                "flight_count": int(row[4]),
                "cancelled_count": int(row[5]),
                "diverted_count": int(row[6]),
                "eligible_count": int(row[7]),
                "delayed_count": int(row[8]),
            }
        report.discrepancies.extend(
            compare_group_maps(oracle.flight_daily, flt_actual, relation="mart_flight_daily")
        )

        # 6) Compare mart_refund_impact
        imp_actual: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in conn.execute(
            """
            SELECT booking_id, customer_id, flight_id,
                   CAST(booking_date_utc AS VARCHAR), CAST(flight_date_local AS VARCHAR),
                   origin, destination, airline_code, outcome, paid_cents, refund_cents, has_refund
            FROM marts.mart_refund_impact
            """
        ).fetchall():
            imp_actual[(row[0],)] = {
                "booking_id": row[0],
                "customer_id": row[1],
                "flight_id": row[2],
                "booking_date_utc": row[3],
                "flight_date_local": row[4],
                "origin": row[5],
                "destination": row[6],
                "airline_code": row[7],
                "outcome": row[8],
                "paid_cents": int(row[9]),
                "refund_cents": int(row[10]),
                "has_refund": bool(row[11]),
            }
        report.discrepancies.extend(
            compare_group_maps(
                {(k,): v for k, v in oracle.refund_impact.items()},
                imp_actual,
                relation="mart_refund_impact",
            )
        )

        # 7) Capture explicit global totals across raw oracle, facts, economics, and marts for audit evidence.
        fact_paid = int(
            conn.execute(
                "SELECT COALESCE(SUM(captured_cents), 0) FROM facts.fact_payments WHERE status = 'SUCCEEDED'"
            ).fetchone()[0]
        )
        fact_refund = int(
            conn.execute(
                "SELECT COALESCE(SUM(effective_refund_cents), 0) FROM facts.fact_refunds WHERE status = 'SUCCEEDED'"
            ).fetchone()[0]
        )
        cohort_net = int(
            conn.execute("SELECT COALESCE(SUM(net_cents), 0) FROM marts.mart_booking_cohort_daily").fetchone()[0]
        )
        cash_net = int(
            conn.execute("SELECT COALESCE(SUM(net_flow_cents), 0) FROM marts.mart_cashflow_daily").fetchone()[0]
        )
        report.totals = {
            "oracle_paid_cents": oracle.summary["k01_paid_cents"],
            "oracle_refund_cents": oracle.summary["effective_refund_cents"],
            "oracle_net_cents": oracle.summary["k02_net_cents"],
            "fact_paid_cents": fact_paid,
            "fact_refund_cents": fact_refund,
            "cohort_net_cents": cohort_net,
            "cashflow_net_cents": cash_net,
            "bookings_created": oracle.summary["bookings_created"],
            "bookings_paid": oracle.summary["bookings_paid"],
            "flights_total": oracle.summary["k09_flight_den"],
        }
        if (
            fact_paid != oracle.summary["k01_paid_cents"]
            or fact_refund != oracle.summary["effective_refund_cents"]
            or cohort_net != oracle.summary["k02_net_cents"]
            or cash_net != oracle.summary["k02_net_cents"]
        ):
            report.discrepancies.append(
                GroupDiscrepancy(
                    relation="PORTFOLIO_TOTALS",
                    group_key=("TOTAL",),
                    kind="VALUE_MISMATCH",
                    field="net_cents",
                    expected=oracle.summary["k02_net_cents"],
                    actual=cohort_net,
                    delta=cohort_net - int(oracle.summary["k02_net_cents"]),
                )
            )
    finally:
        conn.close()

    return report, oracle


def evaluate_fanout_demo(candidate_db: Path, settings: RuntimeSettings) -> dict[str, int]:
    """Execute the isolated fanout_demo.sql query against a read-only database."""
    sql_path = settings.repo_root / "warehouse" / "analyses" / "fanout_demo.sql"
    raw_sql = sql_path.read_text(encoding="utf-8")
    # Resolve the four dbt ref() calls explicitly to their registered schema-qualified tables.
    rendered = (
        raw_sql.replace("{{ ref('fact_bookings') }}", "facts.fact_bookings")
        .replace("{{ ref('fact_payments') }}", "facts.fact_payments")
        .replace("{{ ref('fact_refunds') }}", "facts.fact_refunds")
        .replace("{{ ref('int_booking_economics') }}", "intermediate.int_booking_economics")
    )
    conn = duckdb.connect(str(candidate_db), read_only=True)
    try:
        conn.execute("SET TimeZone = 'UTC'")
        row = conn.execute(rendered).fetchone()
    finally:
        conn.close()
    assert row is not None
    return {
        "bad_left_join_capture_cents": int(row[0]),
        "incorrect_sum_distinct_capture_cents": int(row[1]),
        "correct_capture_cents": int(row[2]),
        "inflation_cents": int(row[3]),
        "correct_refund_cents": int(row[4]),
        "correct_net_cents": int(row[5]),
    }
