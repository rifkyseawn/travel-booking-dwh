"""Offline BigQuery serving package exporter from verified immutable DuckDB releases."""

from __future__ import annotations

import datetime as dt
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.config import (
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    RuntimeSettings,
    validate_dataset_id,
)
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC, format_utc_timestamp, sha256_file
from travel_dwh.ingest.manifest import atomic_write_json
from travel_dwh.publish.freeze import ReleaseIntegrityError, verify_release_integrity
from travel_dwh.publish.pointer import resolve_active_release

DUCKDB_TO_BIGQUERY_TYPE_MAP: dict[str, str] = {
    "DATE": "DATE",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMP",
    "TIMESTAMPTZ": "TIMESTAMP",
    "BIGINT": "INT64",
    "INTEGER": "INT64",
    "INT": "INT64",
    "VARCHAR": "STRING",
    "BOOLEAN": "BOOL",
}

BIGQUERY_MAX_BYTES_BILLED_CAP = 100 * 1024 * 1024  # 100 MiB initial ceiling per docs/17

EXPORT_TABLE_SPECS: tuple[tuple[str, str], ...] = (
    (
        "mart_booking_cohort_daily",
        """
        SELECT
            booking_date_utc,
            origin,
            destination,
            airline_code,
            CAST(booking_count AS BIGINT) AS booking_count,
            CAST(paid_count AS BIGINT) AS paid_count,
            CAST(paid_cents AS BIGINT) AS paid_cents,
            CAST(refund_cents AS BIGINT) AS refund_cents,
            CAST(net_cents AS BIGINT) AS net_cents,
            CAST(refunded_paid_count AS BIGINT) AS refunded_paid_count
        FROM marts.mart_booking_cohort_daily
        ORDER BY booking_date_utc ASC, origin ASC, destination ASC, airline_code ASC
        """,
    ),
    (
        "mart_cashflow_daily",
        """
        SELECT
            transaction_date_utc,
            method,
            CAST(capture_cents AS BIGINT) AS capture_cents,
            CAST(refund_cents AS BIGINT) AS refund_cents,
            CAST(net_flow_cents AS BIGINT) AS net_flow_cents,
            CAST(successful_refund_count AS BIGINT) AS successful_refund_count,
            CAST(resolution_seconds AS BIGINT) AS resolution_seconds
        FROM marts.mart_cashflow_daily
        ORDER BY transaction_date_utc ASC, method ASC
        """,
    ),
    (
        "mart_payment_daily",
        """
        SELECT
            attempt_date_utc,
            method,
            CAST(attempt_count AS BIGINT) AS attempt_count,
            CAST(success_count AS BIGINT) AS success_count,
            CAST(failed_count AS BIGINT) AS failed_count,
            CAST(captured_cents AS BIGINT) AS captured_cents
        FROM marts.mart_payment_daily
        ORDER BY attempt_date_utc ASC, method ASC
        """,
    ),
    (
        "mart_flight_daily",
        """
        SELECT
            flight_date_local,
            origin,
            destination,
            airline_code,
            CAST(flight_count AS BIGINT) AS flight_count,
            CAST(cancelled_count AS BIGINT) AS cancelled_count,
            CAST(diverted_count AS BIGINT) AS diverted_count,
            CAST(eligible_count AS BIGINT) AS eligible_count,
            CAST(delayed_count AS BIGINT) AS delayed_count
        FROM marts.mart_flight_daily
        ORDER BY flight_date_local ASC, origin ASC, destination ASC, airline_code ASC
        """,
    ),
    (
        "fact_payments_partition_example",
        """
        SELECT
            payment_id,
            booking_id,
            method,
            attempt_date_utc,
            attempted_at_utc,
            status,
            CAST(requested_cents AS BIGINT) AS requested_cents,
            CAST(captured_cents AS BIGINT) AS captured_cents
        FROM facts.fact_payments
        ORDER BY attempt_date_utc ASC, payment_id ASC
        """,
    ),
)


@dataclass(frozen=True)
class CloudExportResult:
    """Result summary of an offline local BigQuery Parquet export package."""

    ok: bool
    exit_code: int
    dataset_id: str
    target: str
    release_id: str | None
    cutoff_utc: str | None
    export_dir: Path | None
    manifest_path: Path | None
    tables: tuple[dict[str, Any], ...]
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "exit_code": self.exit_code,
            "dataset_id": self.dataset_id,
            "target": self.target,
            "release_id": self.release_id,
            "cutoff_utc": self.cutoff_utc,
            "export_dir": str(self.export_dir) if self.export_dir else None,
            "manifest_path": str(self.manifest_path) if self.manifest_path else None,
            "tables": list(self.tables),
            "message": self.message,
        }


def map_duckdb_type_to_bigquery(duckdb_type: str) -> str:
    """Map an explicit DuckDB analytical type to its exact BigQuery Standard SQL target type."""
    norm = duckdb_type.strip().upper()
    if norm not in DUCKDB_TO_BIGQUERY_TYPE_MAP:
        raise ValueError(f"Unsupported DuckDB type for BigQuery export mapping: {duckdb_type!r}")
    return DUCKDB_TO_BIGQUERY_TYPE_MAP[norm]


def export_bigquery_package(
    *,
    dataset_id: str,
    settings: RuntimeSettings,
    output_dir: Path | None = None,
) -> CloudExportResult:
    """Export validated serving marts + synthetic payment partition example to Parquet with manifest (100% offline)."""
    valid_ds = validate_dataset_id(dataset_id)
    dataset_dir = settings.dataset_dir(valid_ds)
    active = resolve_active_release(dataset_dir)
    if active is None:
        return CloudExportResult(
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            dataset_id=valid_ds,
            target="bigquery",
            release_id=None,
            cutoff_utc=None,
            export_dir=None,
            manifest_path=None,
            tables=(),
            message=f"Dataset '{valid_ds}' has no active published release to export.",
        )

    ptr, frozen = active
    try:
        verified = verify_release_integrity(frozen.release_dir)
    except ReleaseIntegrityError as exc:
        return CloudExportResult(
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            dataset_id=valid_ds,
            target="bigquery",
            release_id=ptr.release_id,
            cutoff_utc=None,
            export_dir=None,
            manifest_path=None,
            tables=(),
            message=f"Active release '{ptr.release_id}' failed integrity check before export: {exc}",
        )

    release_id = verified.release_id
    cutoff_utc = str(verified.release_manifest["cutoff_utc"])
    business_digest = str(verified.release_manifest["business_digest"])
    warehouse_db = verified.release_dir / "warehouse.duckdb"

    target_dir = (
        output_dir.resolve()
        if output_dir is not None
        else (dataset_dir / "exports" / "bigquery" / release_id)
    )
    if target_dir.exists():
        shutil.rmtree(target_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    table_entries: list[dict[str, Any]] = []
    conn = duckdb.connect(str(warehouse_db), read_only=True)
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")

        for table_name, query in EXPORT_TABLE_SPECS:
            pq_path = target_dir / f"{table_name}.parquet"
            pq_posix = pq_path.resolve().as_posix().replace("'", "''")
            conn.execute(f"COPY ({query}) TO '{pq_posix}' (FORMAT PARQUET, COMPRESSION ZSTD)")

            # Inspect exported Parquet schema & compute exact integer-cent & row summaries!
            desc = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq_posix}')").fetchall()
            schema_cols = [
                {
                    "name": str(col_name),
                    "duckdb_type": str(col_type),
                    "bigquery_type": map_duckdb_type_to_bigquery(str(col_type)),
                }
                for col_name, col_type, *_ in desc
            ]
            row_count = int(conn.execute(f"SELECT COUNT(*) FROM read_parquet('{pq_posix}')").fetchone()[0])

            totals: dict[str, Any] = {}
            if table_name == "mart_booking_cohort_daily":
                bc, pc, paid_c, ref_c, net_c, rpc = conn.execute(
                    f"""
                    SELECT COALESCE(SUM(booking_count), 0), COALESCE(SUM(paid_count), 0),
                           COALESCE(SUM(paid_cents), 0), COALESCE(SUM(refund_cents), 0),
                           COALESCE(SUM(net_cents), 0), COALESCE(SUM(refunded_paid_count), 0)
                    FROM read_parquet('{pq_posix}')
                    """
                ).fetchone()
                totals = {
                    "booking_count": int(bc),
                    "paid_count": int(pc),
                    "paid_cents": int(paid_c),
                    "refund_cents": int(ref_c),
                    "net_cents": int(net_c),
                    "refunded_paid_count": int(rpc),
                }
            elif table_name == "mart_cashflow_daily":
                cap_c, ref_c, net_f, src, rsec, min_net = conn.execute(
                    f"""
                    SELECT COALESCE(SUM(capture_cents), 0), COALESCE(SUM(refund_cents), 0),
                           COALESCE(SUM(net_flow_cents), 0), COALESCE(SUM(successful_refund_count), 0),
                           COALESCE(SUM(resolution_seconds), 0), COALESCE(MIN(net_flow_cents), 0)
                    FROM read_parquet('{pq_posix}')
                    """
                ).fetchone()
                totals = {
                    "capture_cents": int(cap_c),
                    "refund_cents": int(ref_c),
                    "net_flow_cents": int(net_f),
                    "successful_refund_count": int(src),
                    "resolution_seconds": int(rsec),
                    "min_day_net_flow_cents": int(min_net),
                }
            elif table_name == "mart_payment_daily":
                ac, sc, fc, cc = conn.execute(
                    f"""
                    SELECT COALESCE(SUM(attempt_count), 0), COALESCE(SUM(success_count), 0),
                           COALESCE(SUM(failed_count), 0), COALESCE(SUM(captured_cents), 0)
                    FROM read_parquet('{pq_posix}')
                    """
                ).fetchone()
                totals = {
                    "attempt_count": int(ac),
                    "success_count": int(sc),
                    "failed_count": int(fc),
                    "captured_cents": int(cc),
                }
            elif table_name == "mart_flight_daily":
                fc, cc, dc, ec, delc = conn.execute(
                    f"""
                    SELECT COALESCE(SUM(flight_count), 0), COALESCE(SUM(cancelled_count), 0),
                           COALESCE(SUM(diverted_count), 0), COALESCE(SUM(eligible_count), 0),
                           COALESCE(SUM(delayed_count), 0)
                    FROM read_parquet('{pq_posix}')
                    """
                ).fetchone()
                totals = {
                    "flight_count": int(fc),
                    "cancelled_count": int(cc),
                    "diverted_count": int(dc),
                    "eligible_count": int(ec),
                    "delayed_count": int(delc),
                }
            elif table_name == "fact_payments_partition_example":
                req_c, cap_c = conn.execute(
                    f"""
                    SELECT COALESCE(SUM(requested_cents), 0),
                           COALESCE(SUM(CASE WHEN status = 'SUCCEEDED' THEN captured_cents ELSE 0 END), 0)
                    FROM read_parquet('{pq_posix}')
                    """
                ).fetchone()
                totals = {
                    "requested_cents": int(req_c),
                    "succeeded_captured_cents": int(cap_c),
                }

            table_entries.append(
                {
                    "table": table_name,
                    "filename": pq_path.name,
                    "bytes": pq_path.stat().st_size,
                    "sha256": sha256_file(pq_path),
                    "row_count": row_count,
                    "schema": schema_cols,
                    "totals": totals,
                }
            )
    finally:
        conn.close()

    manifest_path = target_dir / "export_manifest.json"
    manifest_doc = {
        "schema_version": SCHEMA_VERSION_V1,
        "target": "bigquery",
        "exported_at_utc": format_utc_timestamp(dt.datetime.now(UTC)),
        "dataset_id": valid_ds,
        "release_id": release_id,
        "cutoff_utc": cutoff_utc,
        "business_digest": business_digest,
        "sandbox_policy": {
            "dml_allowed": False,
            "billing_required": False,
            "reload_mode": "isolated_table_reload_only",
            "maximum_bytes_billed_ceiling": BIGQUERY_MAX_BYTES_BILLED_CAP,
        },
        "type_map": DUCKDB_TO_BIGQUERY_TYPE_MAP,
        "tables": table_entries,
    }
    atomic_write_json(manifest_path, manifest_doc)

    # Also update a convenience `latest` pointer copy inside datasets/<id>/exports/bigquery/latest
    if output_dir is None:
        latest_dir = dataset_dir / "exports" / "bigquery" / "latest"
        if latest_dir.exists():
            shutil.rmtree(latest_dir)
        shutil.copytree(target_dir, latest_dir)

    return CloudExportResult(
        ok=True,
        exit_code=EXIT_OK,
        dataset_id=valid_ds,
        target="bigquery",
        release_id=release_id,
        cutoff_utc=cutoff_utc,
        export_dir=target_dir,
        manifest_path=manifest_path,
        tables=tuple(table_entries),
        message=f"Exported {len(table_entries)} verified Parquet tables for '{valid_ds}' release '{release_id}' (offline BigQuery package).",
    )
