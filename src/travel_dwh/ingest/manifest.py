"""Manifest schemas, atomic JSON serialization, dataset identity, and integrity verification."""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.config import validate_dataset_id, validate_safe_id
from travel_dwh.contracts import (
    FEED_NAMES,
    load_control_contracts,
    validate_control_record,
)
from travel_dwh.identity import (
    SCHEMA_VERSION_V1,
    compute_dataset_identity_hash,
    sha256_canonical,
    sha256_file,
)


class ManifestError(ValueError):
    """Raised when a manifest is missing, malformed, or fails integrity verification."""

    def __init__(self, message: str, *, check_id: str = "T01", reason_code: str = "SCHEMA_INVALID") -> None:
        self.check_id = check_id
        self.reason_code = reason_code
        super().__init__(message)


class SealingConflictError(ManifestError):
    """Raised when an existing sealed batch_id is resubmitted with different content (T04)."""

    def __init__(self, message: str) -> None:
        super().__init__(message, check_id="T04", reason_code="KEY_CONFLICT")


@dataclass(frozen=True)
class SealedBatch:
    """Verified sealed batch loaded strictly from its batch and feed manifests."""

    dataset_dir: Path
    batch_id: str
    batch_manifest_path: Path
    batch_manifest: dict[str, Any]
    batch_manifest_sha256: str
    feed_manifests: dict[str, dict[str, Any]]
    reused: bool = False


def atomic_write_bytes(target_path: Path, payload: bytes) -> None:
    """Write bytes to a sibling temporary file, flush, fsync, close, and atomically replace."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    # Keep the temporary suffix short so isolated Windows pytest paths remain
    # below the legacy MAX_PATH limit. The target content and atomic replace
    # semantics are unchanged.
    tmp_path = target_path.parent / f".{target_path.name}.tmp_{uuid.uuid4().hex[:8]}"
    try:
        with tmp_path.open("wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def atomic_write_json(target_path: Path, data: Mapping[str, Any]) -> None:
    """Write deterministic formatted UTF-8 JSON atomically."""
    text = json.dumps(data, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    atomic_write_bytes(target_path, text.encode("utf-8"))


def compute_golden_base_digest(fixture_root: Path) -> str:
    """Compute immutable base digest over ordered golden A/B/C/C2 CSV and delivery files."""
    entries: list[list[Any]] = []
    for batch_name in ("A", "B", "C", "C2"):
        bdir = fixture_root / batch_name
        if not bdir.is_dir():
            continue
        for file_path in sorted(bdir.iterdir(), key=lambda p: p.name):
            if file_path.is_file():
                rel = f"{batch_name}/{file_path.name}"
                entries.append([rel, file_path.stat().st_size, sha256_file(file_path)])
    if not entries:
        raise ManifestError(f"No golden fixture files found under '{fixture_root}'.")
    return sha256_canonical(["golden_base_v1", entries])


def build_identity_document(
    *,
    dataset_id: str,
    mode: str,
    base_digest: str,
    generator_version: str | None,
    seed: int | None,
    preset: str | None,
    business_parameters: Mapping[str, Any],
) -> dict[str, Any]:
    """Construct and validate a dataset identity.json document."""
    valid_dataset = validate_dataset_id(dataset_id)
    if mode not in {"golden", "synthetic", "bts"}:
        raise ManifestError(f"Unsupported dataset mode '{mode}'.")
    identity_hash = compute_dataset_identity_hash(
        mode=mode,
        schema_version=SCHEMA_VERSION_V1,
        base_digest=base_digest,
        generator_version=generator_version,
        seed=seed,
        preset=preset,
        business_parameters=business_parameters,
    )
    settings_doc = {
        "seed": seed,
        "preset": preset,
        "business_parameters": dict(business_parameters),
    }
    doc: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION_V1,
        "dataset_id": valid_dataset,
        "mode": mode,
        "identity_hash": identity_hash,
        "settings": settings_doc,
        "base_digest": base_digest,
        "generator_version": generator_version,
    }
    errors = validate_control_record("identity", doc)
    if errors:
        raise ManifestError(f"Invalid identity document: {'; '.join(errors)}")
    return doc


def ensure_dataset_identity(dataset_dir: Path, identity_doc: Mapping[str, Any]) -> dict[str, Any]:
    """Create identity.json if absent, or verify existing identity.json matches exactly."""
    identity_path = dataset_dir / "identity.json"
    if identity_path.is_file():
        existing = json.loads(identity_path.read_text(encoding="utf-8"))
        if existing.get("identity_hash") != identity_doc.get("identity_hash"):
            raise ManifestError(
                f"Dataset '{identity_doc['dataset_id']}' already bound to identity_hash "
                f"{existing.get('identity_hash')}, cannot switch to {identity_doc.get('identity_hash')}.",
                check_id="T04",
                reason_code="KEY_CONFLICT",
            )
        if existing.get("mode") != identity_doc.get("mode"):
            raise ManifestError(
                f"Dataset '{identity_doc['dataset_id']}' mode mismatch: "
                f"existing {existing.get('mode')!r} vs incoming {identity_doc.get('mode')!r}.",
                check_id="T04",
                reason_code="KEY_CONFLICT",
            )
        return existing

    dataset_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(identity_path, identity_doc)
    return dict(identity_doc)


def read_dataset_identity(dataset_dir: Path) -> dict[str, Any]:
    """Load and validate an existing dataset identity.json."""
    identity_path = dataset_dir / "identity.json"
    if not identity_path.is_file():
        raise ManifestError(f"Missing dataset identity file at '{identity_path}'.")
    doc = json.loads(identity_path.read_text(encoding="utf-8"))
    errors = validate_control_record("identity", doc)
    if errors:
        raise ManifestError(f"Corrupt identity.json: {'; '.join(errors)}")
    return doc


def compute_feed_content_hash(
    *,
    schema_version: int,
    feed: str,
    source_system: str,
    cutoff_utc: str,
    scheduled_at_utc: str,
    delivered_at_utc: str,
    period_start: str,
    period_end: str,
    header: Sequence[str],
    original_files: Sequence[Mapping[str, Any]],
    receipt_plan: Sequence[Mapping[str, Any]],
) -> str:
    """Compute logical feed content identity independent of batch_id, run_id, and RAW Parquet layout."""
    sorted_originals = sorted(
        (
            [str(entry["source_local_name"]), int(entry["bytes"]), str(entry["sha256"]), int(entry["rows"])]
            for entry in original_files
        ),
        key=lambda item: item[0],
    )
    sorted_receipts = sorted(
        (
            [
                str(r["source_file"]),
                int(r["first_row"]),
                int(r["last_row"]),
                str(r["received_at_utc"]),
            ]
            for r in receipt_plan
        ),
        key=lambda item: (item[0], item[1]),
    )
    return sha256_canonical(
        {
            "schema_version": schema_version,
            "feed": feed,
            "source_system": source_system,
            "cutoff_utc": cutoff_utc,
            "scheduled_at_utc": scheduled_at_utc,
            "delivered_at_utc": delivered_at_utc,
            "period_start": period_start,
            "period_end": period_end,
            "header": list(header),
            "originals": sorted_originals,
            "receipt_plan": sorted_receipts,
        }
    )


def compute_batch_hash(
    *,
    identity_hash: str,
    cutoff_utc: str,
    replaces_batch_id: str | None,
    ordered_feed_content_hashes: Sequence[tuple[str, str]],
) -> str:
    """Compute logical batch content hash over dataset identity, cutoff, replacement, and feed content hashes."""
    return sha256_canonical(
        {
            "schema_version": SCHEMA_VERSION_V1,
            "identity_hash": identity_hash,
            "cutoff_utc": cutoff_utc,
            "replaces_batch_id": replaces_batch_id,
            "feeds": [[feed, digest] for feed, digest in ordered_feed_content_hashes],
        }
    )


def load_sealed_batch(dataset_dir: Path, batch_id: str, *, verify: bool = True) -> SealedBatch:
    """Load a sealed batch strictly by its batch_id manifest (never by globbing)."""
    valid_batch = validate_safe_id(batch_id, label="batch_id")
    batch_path = dataset_dir / "manifests" / valid_batch / "batch.json"
    if not batch_path.is_file():
        raise ManifestError(
            f"Sealed batch manifest not found for batch '{valid_batch}' at '{batch_path}'.",
            check_id="T25",
            reason_code="FEED_MISSING",
        )
    try:
        batch_doc = json.loads(batch_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Unreadable batch manifest '{batch_path}': {exc}") from exc

    control_contracts = load_control_contracts()
    b_errs = validate_control_record("batch_manifest", batch_doc, contracts=control_contracts)
    if b_errs:
        raise ManifestError(f"Malformed batch manifest '{valid_batch}': {'; '.join(b_errs)}")

    feeds_entries = batch_doc["feeds"]
    if not isinstance(feeds_entries, list) or len(feeds_entries) != len(FEED_NAMES):
        raise ManifestError(
            f"Batch '{valid_batch}' must list exactly {len(FEED_NAMES)} feeds, found {len(feeds_entries) if isinstance(feeds_entries, list) else 'invalid'}.",
            check_id="T25",
            reason_code="FEED_MISSING",
        )

    listed_names = [entry["feed"] for entry in feeds_entries]
    if tuple(listed_names) != FEED_NAMES:
        raise ManifestError(
            f"Batch '{valid_batch}' feed list mismatch: expected {list(FEED_NAMES)}, got {listed_names}.",
            check_id="T25",
            reason_code="FEED_MISSING",
        )

    feed_manifests: dict[str, dict[str, Any]] = {}
    for entry in feeds_entries:
        feed = entry["feed"]
        rel_path = entry["path"]
        f_path = dataset_dir / rel_path
        if not f_path.is_file():
            raise ManifestError(
                f"Missing feed manifest '{rel_path}' referenced by batch '{valid_batch}'.",
                check_id="T25",
                reason_code="FEED_MISSING",
            )
        if verify:
            actual_manifest_sha = sha256_file(f_path)
            if actual_manifest_sha != entry["manifest_hash"]:
                raise ManifestError(
                    f"Feed manifest digest mismatch for '{rel_path}': expected {entry['manifest_hash']}, observed {actual_manifest_sha}.",
                    check_id="T01",
                    reason_code="SCHEMA_INVALID",
                )
        try:
            f_doc = json.loads(f_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ManifestError(f"Unreadable feed manifest '{rel_path}': {exc}") from exc

        f_errs = validate_control_record("feed_manifest", f_doc, contracts=control_contracts)
        if f_errs:
            raise ManifestError(f"Malformed feed manifest '{rel_path}': {'; '.join(f_errs)}")

        if f_doc["content_hash"] != entry["content_hash"]:
            raise ManifestError(
                f"Content hash mismatch between batch manifest and feed manifest for '{feed}'.",
                check_id="T01",
                reason_code="SCHEMA_INVALID",
            )

        if verify:
            verify_feed_manifest_files(dataset_dir, f_doc)
        feed_manifests[feed] = f_doc

    if verify:
        recomputed_batch_hash = compute_batch_hash(
            identity_hash=batch_doc["identity_hash"],
            cutoff_utc=batch_doc["cutoff_utc"],
            replaces_batch_id=batch_doc["replaces_batch_id"],
            ordered_feed_content_hashes=[
                (feed, feed_manifests[feed]["content_hash"]) for feed in FEED_NAMES
            ],
        )
        if recomputed_batch_hash != batch_doc["batch_hash"]:
            raise ManifestError(
                f"Batch hash verification failed for '{valid_batch}': expected {batch_doc['batch_hash']}, recomputed {recomputed_batch_hash}.",
                check_id="T01",
                reason_code="SCHEMA_INVALID",
            )

    return SealedBatch(
        dataset_dir=dataset_dir,
        batch_id=valid_batch,
        batch_manifest_path=batch_path,
        batch_manifest=batch_doc,
        batch_manifest_sha256=sha256_file(batch_path),
        feed_manifests=feed_manifests,
    )


def verify_feed_manifest_files(dataset_dir: Path, feed_doc: Mapping[str, Any]) -> None:
    """Verify every listed ORIGINAL and RAW file exists with exact byte length and SHA-256."""
    files = feed_doc["files"]
    if not isinstance(files, list):
        raise ManifestError(f"Feed '{feed_doc['feed']}' files field must be a list.")

    control_contracts = load_control_contracts()
    raw_rows_sum = 0
    original_summary_for_hash: list[dict[str, Any]] = []

    for f_entry in files:
        errs = validate_control_record("file_entry", f_entry, contracts=control_contracts)
        if errs:
            raise ManifestError(f"Malformed file entry in feed '{feed_doc['feed']}': {'; '.join(errs)}")
        rel = f_entry["path"]
        target = dataset_dir / rel
        if not target.is_file():
            raise ManifestError(
                f"Listed {f_entry['kind']} file missing for feed '{feed_doc['feed']}': '{rel}'.",
                check_id="T01",
                reason_code="SCHEMA_INVALID",
            )
        actual_bytes = target.stat().st_size
        if actual_bytes != f_entry["bytes"]:
            raise ManifestError(
                f"Byte size mismatch for '{rel}': expected {f_entry['bytes']}, observed {actual_bytes}.",
                check_id="T01",
                reason_code="SCHEMA_INVALID",
            )
        actual_sha = sha256_file(target)
        if actual_sha != f_entry["sha256"]:
            raise ManifestError(
                f"SHA-256 mismatch for '{rel}': expected {f_entry['sha256']}, observed {actual_sha}.",
                check_id="T01",
                reason_code="SCHEMA_INVALID",
            )
        if f_entry["kind"] == "RAW":
            raw_rows_sum += int(f_entry["rows"])
        elif f_entry["kind"] == "ORIGINAL":
            original_summary_for_hash.append(
                {
                    "source_local_name": Path(rel).name,
                    "bytes": actual_bytes,
                    "sha256": actual_sha,
                    "rows": int(f_entry["rows"]),
                }
            )
        else:
            raise ManifestError(f"Unsupported file entry kind '{f_entry['kind']}' in '{rel}'.")

    if raw_rows_sum != int(feed_doc["rows"]):
        raise ManifestError(
            f"Feed '{feed_doc['feed']}' logical row count ({feed_doc['rows']}) != sum of RAW files ({raw_rows_sum}).",
            check_id="T17",
            reason_code="ROW_IMBALANCE",
        )

    recomputed_content = compute_feed_content_hash(
        schema_version=int(feed_doc["schema_version"]),
        feed=str(feed_doc["feed"]),
        source_system=str(feed_doc["source_system"]),
        cutoff_utc=str(feed_doc["cutoff_utc"]),
        scheduled_at_utc=str(feed_doc["scheduled_at_utc"]),
        delivered_at_utc=str(feed_doc["delivered_at_utc"]),
        period_start=str(feed_doc["period_start"]),
        period_end=str(feed_doc["period_end"]),
        header=feed_doc["header"],
        original_files=original_summary_for_hash,
        receipt_plan=feed_doc["receipt_plan"],
    )
    if recomputed_content != feed_doc["content_hash"]:
        raise ManifestError(
            f"Feed '{feed_doc['feed']}' content_hash mismatch: expected {feed_doc['content_hash']}, recomputed {recomputed_content}.",
            check_id="T01",
            reason_code="SCHEMA_INVALID",
        )
