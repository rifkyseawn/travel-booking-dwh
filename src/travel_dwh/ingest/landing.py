"""Immutable source landing into originals and raw Parquet with last-step manifest sealing."""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.config import RuntimeSettings, validate_safe_id
from travel_dwh.contracts import (
    FEED_NAMES,
    FeedContract,
    iter_parsed_csv,
    load_all_feed_contracts,
)
from travel_dwh.identity import (
    SCHEMA_VERSION_V1,
    UTC,
    format_utc_timestamp,
    sha256_file,
)
from travel_dwh.ingest.manifest import (
    ManifestError,
    SealedBatch,
    SealingConflictError,
    atomic_write_json,
    compute_batch_hash,
    compute_feed_content_hash,
    ensure_dataset_identity,
    load_sealed_batch,
)


@dataclass(frozen=True)
class ReceiptRange:
    """Contiguous logical receipt window for rows [first_row, last_row] of one original file."""

    source_file: str
    first_row: int
    last_row: int
    received_at_utc: dt.datetime


@dataclass(frozen=True)
class FeedDeliveryInput:
    """Incoming files and logical timestamps for one feed within a batch delivery."""

    feed: str
    source_system: str  # GOLDEN | SIMULATOR | BTS | BTS_FIXTURE
    source_files: tuple[Path, ...]
    scheduled_at_utc: dt.datetime
    delivered_at_utc: dt.datetime
    period_start: dt.date
    period_end: dt.date
    default_received_at_utc: dt.datetime
    receipt_ranges: tuple[ReceiptRange, ...] = ()
    source_url: str | None = None
    accessed_on: dt.date | None = None
    acquisition_hash: str | None = None


@dataclass(frozen=True)
class BatchDeliveryInput:
    """Complete seven-feed delivery ready to be landed and sealed."""

    batch_id: str
    cutoff_utc: dt.datetime
    feeds: Mapping[str, FeedDeliveryInput]
    replaces_batch_id: str | None = None


def _parse_iso_utc(text: str) -> dt.datetime:
    if not text.endswith("Z"):
        raise ManifestError(f"Expected UTC Z timestamp, got {text!r}")
    body = text[:-1]
    if "." in body:
        head, frac = body.split(".", 1)
        body = f"{head}.{frac.ljust(6, '0')}"
    return dt.datetime.fromisoformat(body).replace(tzinfo=UTC)


def load_golden_batch_delivery(fixture_root: Path, batch_id: str) -> BatchDeliveryInput:
    """Build a BatchDeliveryInput from a hand-authored golden batch folder."""
    batch_dir = fixture_root / batch_id
    delivery_path = batch_dir / "delivery.json"
    if not delivery_path.is_file():
        raise ManifestError(
            f"Missing golden delivery descriptor at '{delivery_path}'.",
            check_id="T25",
            reason_code="FEED_MISSING",
        )
    meta = json.loads(delivery_path.read_text(encoding="utf-8"))
    cutoff_utc = _parse_iso_utc(meta["cutoff_utc"])
    scheduled_at_utc = _parse_iso_utc(meta["scheduled_at_utc"])
    delivered_at_utc = _parse_iso_utc(meta["delivered_at_utc"])
    received_at_utc = _parse_iso_utc(meta["received_at_utc"])
    period_start = dt.date.fromisoformat(meta["period_start"])
    period_end = dt.date.fromisoformat(meta["period_end"])
    source_system = str(meta["source_system"])
    replaces_batch_id = meta.get("replaces_batch_id")

    feeds: dict[str, FeedDeliveryInput] = {}
    for feed in FEED_NAMES:
        csv_path = batch_dir / f"{feed}.csv"
        if not csv_path.is_file():
            raise ManifestError(
                f"Missing feed CSV '{csv_path}' in golden batch '{batch_id}'.",
                check_id="T25",
                reason_code="FEED_MISSING",
            )
        feeds[feed] = FeedDeliveryInput(
            feed=feed,
            source_system=source_system,
            source_files=(csv_path,),
            scheduled_at_utc=scheduled_at_utc,
            delivered_at_utc=delivered_at_utc,
            period_start=period_start,
            period_end=period_end,
            default_received_at_utc=received_at_utc,
        )

    return BatchDeliveryInput(
        batch_id=str(meta["batch_id"]),
        cutoff_utc=cutoff_utc,
        feeds=feeds,
        replaces_batch_id=replaces_batch_id,
    )


def _resolve_receipt_for_row(
    source_file: str,
    row_number: int,
    feed_input: FeedDeliveryInput,
) -> dt.datetime:
    if not feed_input.receipt_ranges:
        return feed_input.default_received_at_utc
    for rr in feed_input.receipt_ranges:
        if rr.source_file == source_file and rr.first_row <= row_number <= rr.last_row:
            return rr.received_at_utc
    raise ManifestError(
        f"Receipt plan does not cover {feed_input.feed}/{source_file}:{row_number}.",
        check_id="T01",
        reason_code="SCHEMA_INVALID",
    )


def _compress_receipt_plan(
    row_receipts: Sequence[tuple[str, int, dt.datetime]],
) -> list[dict[str, Any]]:
    """Collapse per-row receipts into contiguous [first_row, last_row] ranges per file."""
    if not row_receipts:
        return []
    ranges: list[dict[str, Any]] = []
    cur_file, cur_first, cur_ts = row_receipts[0]
    cur_last = cur_first
    for src_file, row_num, ts in row_receipts[1:]:
        if src_file == cur_file and ts == cur_ts and row_num == cur_last + 1:
            cur_last = row_num
        else:
            ranges.append(
                {
                    "source_file": cur_file,
                    "first_row": cur_first,
                    "last_row": cur_last,
                    "received_at_utc": format_utc_timestamp(cur_ts),
                }
            )
            cur_file, cur_first, cur_last, cur_ts = src_file, row_num, row_num, ts
    ranges.append(
        {
            "source_file": cur_file,
            "first_row": cur_first,
            "last_row": cur_last,
            "received_at_utc": format_utc_timestamp(cur_ts),
        }
    )
    return ranges


def _write_raw_parquet(
    contract: FeedContract,
    rows: Sequence[tuple[Any, ...]],
    parquet_path: Path,
    settings: RuntimeSettings,
) -> None:
    """Write lossless nullable-text business fields + physical envelope to DuckDB Parquet."""
    import csv as _csv

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    # A short token preserves collision resistance for one writer while
    # keeping nested temporary paths portable on Windows.
    token = uuid.uuid4().hex[:8]
    tmp_parquet = parquet_path.parent / f".{parquet_path.name}.tmp_{token}.parquet"
    tmp_csv = parquet_path.parent / f".{parquet_path.name}.tmp_{token}.csv"
    null_sentinel = "__TDWH_NULL_SENTINEL_V1__"

    conn = duckdb.connect(":memory:")
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")

        biz_cols = [col.name for col in contract.columns]
        all_cols = [
            *biz_cols,
            "source_system",
            "batch_id",
            "source_file",
            "source_row_number",
            "ingested_at_utc",
            "received_at_utc",
            "payload_hash",
            "parse_error",
        ]

        if len(rows) <= 500:
            col_defs = [f'"{col}" VARCHAR' for col in biz_cols]
            col_defs.extend(
                [
                    '"source_system" VARCHAR',
                    '"batch_id" VARCHAR',
                    '"source_file" VARCHAR',
                    '"source_row_number" BIGINT',
                    '"ingested_at_utc" TIMESTAMPTZ',
                    '"received_at_utc" TIMESTAMPTZ',
                    '"payload_hash" VARCHAR',
                    '"parse_error" VARCHAR',
                ]
            )
            conn.execute(f"CREATE TABLE _landing_stage ({', '.join(col_defs)})")
            if rows:
                placeholders = ", ".join(["?"] * len(col_defs))
                conn.executemany(f"INSERT INTO _landing_stage VALUES ({placeholders})", rows)
            escaped_path = tmp_parquet.as_posix().replace("'", "''")
            conn.execute(
                f"COPY _landing_stage TO '{escaped_path}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
        else:
            with tmp_csv.open("w", encoding="utf-8", newline="") as handle:
                writer = _csv.writer(handle, lineterminator="\n")
                writer.writerow(all_cols)
                for row in rows:
                    out_row: list[str] = []
                    for val in row:
                        if val is None:
                            out_row.append(null_sentinel)
                        elif isinstance(val, dt.datetime):
                            out_row.append(format_utc_timestamp(val))
                        else:
                            out_row.append(str(val))
                    writer.writerow(out_row)

            csv_esc = tmp_csv.as_posix().replace("'", "''")
            pq_esc = tmp_parquet.as_posix().replace("'", "''")
            col_types = {c: "VARCHAR" for c in all_cols}
            col_types_sql = ", ".join(f"'{k}': '{v}'" for k, v in col_types.items())
            select_exprs = [f'"{c}"' for c in biz_cols]
            select_exprs.extend(
                [
                    '"source_system"',
                    '"batch_id"',
                    '"source_file"',
                    'CAST("source_row_number" AS BIGINT) AS "source_row_number"',
                    'CAST("ingested_at_utc" AS TIMESTAMPTZ) AS "ingested_at_utc"',
                    'CAST("received_at_utc" AS TIMESTAMPTZ) AS "received_at_utc"',
                    '"payload_hash"',
                    '"parse_error"',
                ]
            )
            conn.execute(
                f"COPY (SELECT {', '.join(select_exprs)} "
                f"FROM read_csv('{csv_esc}', header=true, columns={{{col_types_sql}}}, "
                f"nullstr='{null_sentinel}', quote='\"', escape='\"')) "
                f"TO '{pq_esc}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
    finally:
        conn.close()
        if tmp_csv.exists():
            try:
                tmp_csv.unlink()
            except OSError:
                pass

    os.replace(tmp_parquet, parquet_path)


def seal_batch_delivery(
    *,
    dataset_dir: Path,
    identity_doc: Mapping[str, Any],
    delivery: BatchDeliveryInput,
    settings: RuntimeSettings,
    ingested_at_utc: dt.datetime | None = None,
    simulate_crash_before_seal: bool = False,
) -> SealedBatch:
    """Land immutable originals and raw Parquet for all 7 feeds, sealing batch.json last.

    If batch_id is already sealed:
      - Identical batch_hash with intact files returns existing SealedBatch(reused=True).
      - Different batch_hash raises SealingConflictError (T04 KEY_CONFLICT).
      - Corrupted sealed files raise ManifestError (T01 SCHEMA_INVALID).
    """
    valid_batch = validate_safe_id(delivery.batch_id, label="batch_id")
    verified_identity = ensure_dataset_identity(dataset_dir, identity_doc)
    contracts = load_all_feed_contracts()

    missing_feeds = [f for f in FEED_NAMES if f not in delivery.feeds]
    if missing_feeds:
        raise ManifestError(
            f"Batch '{valid_batch}' is missing mandatory feed(s): {', '.join(missing_feeds)}.",
            check_id="T25",
            reason_code="FEED_MISSING",
        )

    ingest_ts = (
        ingested_at_utc.astimezone(UTC)
        if ingested_at_utc is not None
        else dt.datetime.now(UTC)
    )
    stage_token = uuid.uuid4().hex[:8]
    stage_raw_dir = dataset_dir / "raw" / f".staging_{valid_batch}_{stage_token}"
    stage_manifest_dir = dataset_dir / "manifests" / f".staging_{valid_batch}_{stage_token}"
    chunk_limit = max(1, int(settings.chunk_size))

    try:
        stage_raw_dir.mkdir(parents=True, exist_ok=True)
        stage_manifest_dir.mkdir(parents=True, exist_ok=True)

        feed_docs: dict[str, dict[str, Any]] = {}
        ordered_content_hashes: list[tuple[str, str]] = []

        for feed in FEED_NAMES:
            feed_input = delivery.feeds[feed]
            contract = contracts[feed]
            source_files = sorted(feed_input.source_files, key=lambda p: p.name)

            # Reject duplicate basenames within the same feed delivery.
            basenames = [p.name for p in source_files]
            if len(basenames) != len(set(basenames)):
                raise ManifestError(
                    f"Duplicate source filename(s) in feed '{feed}': {basenames}",
                    check_id="T01",
                    reason_code="SCHEMA_INVALID",
                )

            chunk_buffer: list[tuple[Any, ...]] = []
            parquet_part_idx = 0
            total_rows = 0
            row_receipts: list[tuple[str, int, dt.datetime]] = []
            original_entries_meta: list[dict[str, Any]] = []
            file_entries: list[dict[str, Any]] = []
            observed_header: list[str] = list(contract.column_names)

            def _flush_chunk(
                buf: list[tuple[Any, ...]] = chunk_buffer,
                feed_name: str = feed,
                feed_contract: FeedContract = contract,
                entries: list[dict[str, Any]] = file_entries,
            ) -> None:
                nonlocal parquet_part_idx
                if not buf:
                    return
                part_name = f"part-{parquet_part_idx:05d}.parquet"
                rel_pq = f"raw/{valid_batch}/{feed_name}/parquet/{part_name}"
                dest_pq = stage_raw_dir / feed_name / "parquet" / part_name
                _write_raw_parquet(feed_contract, buf, dest_pq, settings)
                entries.append(
                    {
                        "path": rel_pq,
                        "kind": "RAW",
                        "sha256": sha256_file(dest_pq),
                        "bytes": dest_pq.stat().st_size,
                        "rows": len(buf),
                    }
                )
                parquet_part_idx += 1
                buf.clear()

            for src_path in source_files:
                if not src_path.is_file():
                    raise ManifestError(
                        f"Source file not found for feed '{feed}': '{src_path}'.",
                        check_id="T01",
                        reason_code="SCHEMA_INVALID",
                    )
                header, header_err, row_iter = iter_parsed_csv(
                    contract, src_path, relative_path=src_path.name
                )
                if header_err is not None:
                    raise ManifestError(
                        header_err.message,
                        check_id=header_err.check_id,
                        reason_code=header_err.reason_code,
                    )
                observed_header = list(header)

                file_row_count = 0
                for parsed in row_iter:
                    file_row_count += 1
                    total_rows += 1
                    rec_ts = _resolve_receipt_for_row(
                        src_path.name, parsed.source_row_number, feed_input
                    )
                    row_receipts.append((src_path.name, parsed.source_row_number, rec_ts))
                    biz_cells = [parsed.raw_text[col.name] for col in contract.columns]
                    chunk_buffer.append(
                        (
                            *biz_cells,
                            feed_input.source_system,
                            valid_batch,
                            src_path.name,
                            parsed.source_row_number,
                            ingest_ts,
                            rec_ts,
                            parsed.payload_hash,
                            parsed.parse_error,
                        )
                    )
                    if len(chunk_buffer) >= chunk_limit:
                        _flush_chunk()

                if file_row_count == 0:
                    # Header-only empty CSV contributes zero rows and produces a zero-file manifest when all files are empty.
                    continue

                rel_orig_in_dataset = f"raw/{valid_batch}/{feed}/originals/{src_path.name}"
                dest_orig = stage_raw_dir / feed / "originals" / src_path.name
                dest_orig.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(src_path, dest_orig)

                orig_bytes = dest_orig.stat().st_size
                orig_sha = sha256_file(dest_orig)
                file_entries.append(
                    {
                        "path": rel_orig_in_dataset,
                        "kind": "ORIGINAL",
                        "sha256": orig_sha,
                        "bytes": orig_bytes,
                        "rows": file_row_count,
                    }
                )
                original_entries_meta.append(
                    {
                        "source_local_name": src_path.name,
                        "bytes": orig_bytes,
                        "sha256": orig_sha,
                        "rows": file_row_count,
                    }
                )

            _flush_chunk()

            file_entries.sort(key=lambda e: e["path"])
            receipt_plan = _compress_receipt_plan(row_receipts)
            cutoff_str = format_utc_timestamp(delivery.cutoff_utc)
            sched_str = format_utc_timestamp(feed_input.scheduled_at_utc)
            deliv_str = format_utc_timestamp(feed_input.delivered_at_utc)

            content_hash = compute_feed_content_hash(
                schema_version=SCHEMA_VERSION_V1,
                feed=feed,
                source_system=feed_input.source_system,
                cutoff_utc=cutoff_str,
                scheduled_at_utc=sched_str,
                delivered_at_utc=deliv_str,
                period_start=feed_input.period_start.isoformat(),
                period_end=feed_input.period_end.isoformat(),
                header=observed_header,
                original_files=original_entries_meta,
                receipt_plan=receipt_plan,
            )

            feed_doc: dict[str, Any] = {
                "schema_version": SCHEMA_VERSION_V1,
                "dataset_id": verified_identity["dataset_id"],
                "batch_id": valid_batch,
                "feed": feed,
                "source_system": feed_input.source_system,
                "cutoff_utc": cutoff_str,
                "scheduled_at_utc": sched_str,
                "delivered_at_utc": deliv_str,
                "receipt_plan": receipt_plan,
                "period_start": feed_input.period_start.isoformat(),
                "period_end": feed_input.period_end.isoformat(),
                "rows": total_rows,
                "files": file_entries,
                "source_url": feed_input.source_url,
                "accessed_on": feed_input.accessed_on.isoformat() if feed_input.accessed_on else None,
                "acquisition_hash": feed_input.acquisition_hash,
                "header": observed_header,
                "content_hash": content_hash,
            }
            feed_docs[feed] = feed_doc
            ordered_content_hashes.append((feed, content_hash))

        batch_hash = compute_batch_hash(
            identity_hash=verified_identity["identity_hash"],
            cutoff_utc=format_utc_timestamp(delivery.cutoff_utc),
            replaces_batch_id=delivery.replaces_batch_id,
            ordered_feed_content_hashes=ordered_content_hashes,
        )

        # Check for already-sealed batch under this batch_id before committing.
        final_manifest_dir = dataset_dir / "manifests" / valid_batch
        final_raw_dir = dataset_dir / "raw" / valid_batch
        if (final_manifest_dir / "batch.json").is_file():
            existing = load_sealed_batch(dataset_dir, valid_batch, verify=True)
            if existing.batch_manifest["batch_hash"] == batch_hash:
                return SealedBatch(
                    dataset_dir=existing.dataset_dir,
                    batch_id=existing.batch_id,
                    batch_manifest_path=existing.batch_manifest_path,
                    batch_manifest=existing.batch_manifest,
                    batch_manifest_sha256=existing.batch_manifest_sha256,
                    feed_manifests=existing.feed_manifests,
                    reused=True,
                )
            raise SealingConflictError(
                f"Batch '{valid_batch}' is already sealed with batch_hash "
                f"{existing.batch_manifest['batch_hash']}; refusing modified content ({batch_hash})."
            )

        # Write all seven feed manifests inside staging directory and hash them.
        batch_feeds_index: list[dict[str, Any]] = []
        for feed in FEED_NAMES:
            staged_f_path = stage_manifest_dir / f"{feed}.json"
            atomic_write_json(staged_f_path, feed_docs[feed])
            batch_feeds_index.append(
                {
                    "feed": feed,
                    "path": f"manifests/{valid_batch}/{feed}.json",
                    "manifest_hash": sha256_file(staged_f_path),
                    "content_hash": feed_docs[feed]["content_hash"],
                }
            )

        batch_doc: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION_V1,
            "dataset_id": verified_identity["dataset_id"],
            "batch_id": valid_batch,
            "identity_hash": verified_identity["identity_hash"],
            "cutoff_utc": format_utc_timestamp(delivery.cutoff_utc),
            "replaces_batch_id": delivery.replaces_batch_id,
            "feeds": batch_feeds_index,
            "batch_hash": batch_hash,
        }

        if simulate_crash_before_seal:
            raise RuntimeError(
                f"Simulated crash before sealing batch '{valid_batch}' (staging left unsealed)."
            )

        # Promote raw and feed manifests first; seal batch.json LAST.
        if final_raw_dir.exists():
            shutil.rmtree(final_raw_dir)
        final_raw_dir.parent.mkdir(parents=True, exist_ok=True)
        os.replace(stage_raw_dir, final_raw_dir)

        if final_manifest_dir.exists():
            shutil.rmtree(final_manifest_dir)
        final_manifest_dir.parent.mkdir(parents=True, exist_ok=True)
        os.replace(stage_manifest_dir, final_manifest_dir)

        atomic_write_json(final_manifest_dir / "batch.json", batch_doc)

    finally:
        # Clean up staging directories if they still exist (e.g., error or reuse path).
        if stage_raw_dir.exists():
            shutil.rmtree(stage_raw_dir, ignore_errors=True)
        if stage_manifest_dir.exists():
            shutil.rmtree(stage_manifest_dir, ignore_errors=True)

    return load_sealed_batch(dataset_dir, valid_batch, verify=True)
