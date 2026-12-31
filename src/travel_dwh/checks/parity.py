"""Bidirectional multiset and canonical business-digest parity verification (T22)."""

from __future__ import annotations

import datetime as dt
import hashlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.config import RuntimeSettings
from travel_dwh.identity import canonical_json_bytes, sha256_canonical

# All 19 business warehouse relations covered by business_digest and T22 parity (excludes health/audit/raw).
BUSINESS_RELATIONS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("dimensions", "dim_date", ("date_day",)),
    ("dimensions", "dim_customer", ("customer_sk",)),
    ("dimensions", "dim_airline", ("airline_sk",)),
    ("dimensions", "dim_airport", ("airport_sk",)),
    ("dimensions", "dim_promotion", ("promo_sk",)),
    ("dimensions", "dim_payment_method", ("method_sk",)),
    ("facts", "fact_flight_operations", ("flight_id",)),
    ("facts", "fact_bookings", ("booking_id",)),
    ("facts", "fact_payments", ("payment_id",)),
    ("facts", "fact_refunds", ("refund_id",)),
    ("facts", "fact_booking_status_events", ("event_id",)),
    ("intermediate", "int_capture_by_booking", ("booking_id",)),
    ("intermediate", "int_refund_by_booking", ("booking_id",)),
    ("intermediate", "int_booking_economics", ("booking_id",)),
    ("marts", "mart_booking_cohort_daily", ("booking_date_utc", "origin", "destination", "airline_code")),
    ("marts", "mart_cashflow_daily", ("transaction_date_utc", "method")),
    ("marts", "mart_payment_daily", ("attempt_date_utc", "method")),
    ("marts", "mart_flight_daily", ("flight_date_local", "origin", "destination", "airline_code")),
    ("marts", "mart_refund_impact", ("booking_id",)),
)


@dataclass(frozen=True)
class RelationDigest:
    """Canonical row count and ordered stream digest for one business warehouse relation."""

    schema: str
    table: str
    row_count: int
    stream_digest: str

    @property
    def full_name(self) -> str:
        return f"{self.schema}.{self.table}"


@dataclass(frozen=True)
class BusinessDigestResult:
    """Deterministic business digest covering all 19 business relations."""

    business_digest: str
    relations: tuple[RelationDigest, ...]


@dataclass(frozen=True)
class RelationParityDiff:
    """Bidirectional difference discovered between two warehouse databases for one relation."""

    relation: str
    left_count: int
    right_count: int
    only_in_left_count: int
    only_in_right_count: int
    only_in_left_sample: tuple[str, ...]
    only_in_right_sample: tuple[str, ...]


@dataclass
class ParityReport:
    """Complete T22 multiset/digest comparison between two warehouse builds."""

    left_digest: str
    right_digest: str
    diffs: list[RelationParityDiff] = field(default_factory=list)
    mode: str = "multiset"

    @property
    def ok(self) -> bool:
        return self.left_digest == self.right_digest and len(self.diffs) == 0


def _normalize_db_cell(val: Any) -> Any:
    if isinstance(val, dt.datetime):
        return val.astimezone(dt.UTC)
    return val


def compute_business_digest(
    db_path: Path,
    settings: RuntimeSettings,
    *,
    fetch_batch_size: int = 10000,
) -> BusinessDigestResult:
    """Stream all 19 business relations in binary PK order and compute deterministic release business_digest."""
    conn = duckdb.connect(str(db_path), read_only=True)
    relation_digests: list[RelationDigest] = []
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")

        for schema, table, pk_cols in BUSINESS_RELATIONS:
            cols = [
                r[0]
                for r in conn.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
                    [schema, table],
                ).fetchall()
            ]
            col_sql = ", ".join(f'"{c}"' for c in cols)
            order_sql = ", ".join(f'"{c}" ASC' for c in pk_cols)
            cur = conn.execute(f'SELECT {col_sql} FROM "{schema}"."{table}" ORDER BY {order_sql}')

            hasher = hashlib.sha256()
            count = 0
            while True:
                chunk = cur.fetchmany(fetch_batch_size)
                if not chunk:
                    break
                for row in chunk:
                    count += 1
                    norm_row = [_normalize_db_cell(v) for v in row]
                    hasher.update(canonical_json_bytes(norm_row, allow_float=False))
                    hasher.update(b"\n")

            relation_digests.append(
                RelationDigest(
                    schema=schema,
                    table=table,
                    row_count=count,
                    stream_digest=hasher.hexdigest(),
                )
            )
    finally:
        conn.close()

    triples = sorted(
        [[r.full_name, r.row_count, r.stream_digest] for r in relation_digests],
        key=lambda item: item[0],
    )
    overall = sha256_canonical(["business_digest_v1", triples])
    return BusinessDigestResult(business_digest=overall, relations=tuple(relation_digests))


def compare_warehouses_parity(
    *,
    left_db: Path,
    right_db: Path,
    settings: RuntimeSettings,
    small_multiset_threshold: int = 50000,
) -> ParityReport:
    """Compare all 19 business relations between two closed DuckDB files (bidirectional EXCEPT ALL + digests)."""
    left_res = compute_business_digest(left_db, settings)
    right_res = compute_business_digest(right_db, settings)
    left_by_name = {r.full_name: r for r in left_res.relations}
    right_by_name = {r.full_name: r for r in right_res.relations}

    max_rows = max((r.row_count for r in left_res.relations), default=0)
    mode = "multiset" if max_rows <= small_multiset_threshold else "partition_digest"

    report = ParityReport(
        left_digest=left_res.business_digest,
        right_digest=right_res.business_digest,
        mode=mode,
    )

    if mode == "multiset" or left_res.business_digest != right_res.business_digest:
        conn = duckdb.connect(":memory:")
        try:
            conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
            conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
            conn.execute("SET TimeZone = 'UTC'")
            l_esc = left_db.resolve().as_posix().replace("'", "''")
            r_esc = right_db.resolve().as_posix().replace("'", "''")
            conn.execute(f"ATTACH '{l_esc}' AS left_db (READ_ONLY)")
            conn.execute(f"ATTACH '{r_esc}' AS right_db (READ_ONLY)")

            for schema, table, _ in BUSINESS_RELATIONS:
                full = f"{schema}.{table}"
                l_info = left_by_name[full]
                r_info = right_by_name[full]
                if mode != "multiset" and l_info.stream_digest == r_info.stream_digest and l_info.row_count == r_info.row_count:
                    continue

                only_left_rows = conn.execute(
                    f'SELECT * FROM left_db."{schema}"."{table}" '
                    f'EXCEPT ALL SELECT * FROM right_db."{schema}"."{table}"'
                ).fetchall()
                only_right_rows = conn.execute(
                    f'SELECT * FROM right_db."{schema}"."{table}" '
                    f'EXCEPT ALL SELECT * FROM left_db."{schema}"."{table}"'
                ).fetchall()

                if only_left_rows or only_right_rows or l_info.stream_digest != r_info.stream_digest:
                    report.diffs.append(
                        RelationParityDiff(
                            relation=full,
                            left_count=l_info.row_count,
                            right_count=r_info.row_count,
                            only_in_left_count=len(only_left_rows),
                            only_in_right_count=len(only_right_rows),
                            only_in_left_sample=tuple(str(r) for r in only_left_rows[:10]),
                            only_in_right_sample=tuple(str(r) for r in only_right_rows[:10]),
                        )
                    )
        finally:
            conn.close()

    return report
