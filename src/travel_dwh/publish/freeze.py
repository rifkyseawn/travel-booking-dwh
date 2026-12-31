"""Immutable versioned release freezing and inventory integrity verification."""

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

from travel_dwh.checks.parity import compute_business_digest
from travel_dwh.checks.reconcile import ReconciliationReport
from travel_dwh.config import RuntimeSettings, validate_safe_id
from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC, sha256_file
from travel_dwh.ingest.manifest import SealedBatch, atomic_write_bytes, atomic_write_json
from travel_dwh.publish.gate import GateEvaluation


class ReleaseIntegrityError(RuntimeError):
    """Raised when a frozen release fails manifest, WAL, or file inventory integrity checks."""


@dataclass(frozen=True)
class FrozenRelease:
    """Verified immutable release directory ready for atomic pointer promotion."""

    release_id: str
    release_dir: Path
    release_manifest_path: Path
    release_manifest: dict[str, Any]
    release_hash: str


def generate_release_id(dataset_id: str, batch_id: str | None = None) -> str:
    """Generate a unique immutable release folder name."""
    stamp = dt.datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    tag = f"{batch_id}_" if batch_id else ""
    return f"rel_{dataset_id}_{tag}{stamp}_{uuid.uuid4().hex[:8]}"


def _checkpoint_and_verify_no_wal(db_path: Path, settings: RuntimeSettings) -> None:
    conn = duckdb.connect(str(db_path))
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")
        conn.execute("CHECKPOINT")
    finally:
        conn.close()

    wal_path = Path(f"{db_path}.wal")
    if wal_path.exists():
        raise ReleaseIntegrityError(
            f"Candidate database '{db_path.name}' still has a pending WAL file after checkpoint/close."
        )


def _build_inventory(release_dir: Path) -> list[dict[str, Any]]:
    """Hash every artifact under release_dir excluding release.json itself."""
    entries: list[dict[str, Any]] = []
    for path in sorted(release_dir.rglob("*"), key=lambda p: p.relative_to(release_dir).as_posix()):
        if not path.is_file():
            continue
        rel = path.relative_to(release_dir).as_posix()
        if rel == "release.json":
            continue
        entries.append(
            {
                "path": rel,
                "bytes": path.stat().st_size,
                "sha256": sha256_file(path),
            }
        )
    return entries


def freeze_release(
    *,
    dataset_dir: Path,
    dataset_id: str,
    run_id: str,
    identity_hash: str,
    transform_hash: str,
    parent_release: str | None,
    cutoff_utc: str,
    accepted_batches: Sequence[SealedBatch],
    candidate_db: Path,
    gate: GateEvaluation,
    reconciliation: ReconciliationReport,
    settings: RuntimeSettings,
    release_id: str | None = None,
    extra_evidence: Mapping[str, Any] | None = None,
) -> FrozenRelease:
    """Freeze a fully attested candidate into an immutable versioned releases/<release_id>/ directory."""
    if not gate.passed or gate.render_output is None:
        raise ReleaseIntegrityError(
            f"Refusing to freeze unattested candidate (reason={gate.primary_reason_code})."
        )

    rel_id = validate_safe_id(
        release_id if release_id is not None else generate_release_id(dataset_id, accepted_batches[-1].batch_id if accepted_batches else None),
        label="release_id",
    )
    _checkpoint_and_verify_no_wal(candidate_db, settings)

    releases_root = dataset_dir / "releases"
    releases_root.mkdir(parents=True, exist_ok=True)
    # Avoid needlessly long nested paths on Windows. The release ID already
    # contains a unique suffix and the staging token only distinguishes an
    # in-progress writer.
    stage_dir = releases_root / f".staging_{rel_id}_{uuid.uuid4().hex[:8]}"
    final_dir = releases_root / rel_id
    if final_dir.exists():
        raise ReleaseIntegrityError(f"Release folder '{rel_id}' already exists; releases are immutable.")

    try:
        stage_dir.mkdir(parents=True, exist_ok=True)
        evidence_dir = stage_dir / "evidence"
        evidence_dir.mkdir(parents=True, exist_ok=True)

        # 1) Copy closed checkpointed database cleanly and verify no WAL exists.
        frozen_db = stage_dir / "warehouse.duckdb"
        shutil.copyfile(candidate_db, frozen_db)
        if Path(f"{frozen_db}.wal").exists():
            raise ReleaseIntegrityError("Unexpected WAL appeared beside frozen warehouse.duckdb.")

        # 2) Compute canonical business_digest over the frozen read-only database.
        digest_res = compute_business_digest(frozen_db, settings)

        # 3) Write rendered static HTML snapshot.
        atomic_write_bytes(stage_dir / "index.html", gate.render_output.html_bytes)

        # 4) Write sanitized evidence files.
        checks_with_release = []
        for chk in gate.check_records:
            updated = dict(chk)
            updated["release_id"] = rel_id
            checks_with_release.append(updated)

        atomic_write_json(
            evidence_dir / "checks.json",
            {
                "schema_version": SCHEMA_VERSION_V1,
                "run_id": run_id,
                "release_id": rel_id,
                "passed": gate.passed,
                "checks": checks_with_release,
            },
        )
        atomic_write_json(evidence_dir / "reconciliation.json", reconciliation.to_dict())
        atomic_write_json(
            evidence_dir / "business_digest.json",
            {
                "schema_version": SCHEMA_VERSION_V1,
                "business_digest": digest_res.business_digest,
                "relations": [
                    {
                        "relation": r.full_name,
                        "row_count": r.row_count,
                        "stream_digest": r.stream_digest,
                    }
                    for r in digest_res.relations
                ],
            },
        )
        if extra_evidence:
            atomic_write_json(evidence_dir / "metadata.json", dict(extra_evidence))

        # 5) Build complete artifact inventory excluding release.json itself.
        inventory = _build_inventory(stage_dir)

        accepted_pairs = [
            {"batch_id": b.batch_id, "manifest_hash": b.batch_manifest_sha256}
            for b in accepted_batches
        ]
        checks_summary = {
            "passed": gate.passed,
            "total": len(checks_with_release),
            "warnings": len(gate.warnings),
            "check_ids": [c["check_id"] for c in checks_with_release],
            "payload_digest": gate.render_output.payload_digest,
        }

        release_doc: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION_V1,
            "dataset_id": dataset_id,
            "release_id": rel_id,
            "parent_release": parent_release,
            "identity_hash": identity_hash,
            "transform_hash": transform_hash,
            "business_digest": digest_res.business_digest,
            "cutoff_utc": cutoff_utc,
            "watermark_utc": cutoff_utc,
            "accepted": accepted_pairs,
            "inventory": inventory,
            "checks": checks_summary,
            "run_id": run_id,
        }
        errs = validate_control_record("release_manifest", release_doc)
        if errs:
            raise ReleaseIntegrityError(f"Invalid release manifest: {'; '.join(errs)}")

        atomic_write_json(stage_dir / "release.json", release_doc)
        os.replace(stage_dir, final_dir)
    finally:
        if stage_dir.exists():
            shutil.rmtree(stage_dir, ignore_errors=True)

    return verify_release_integrity(final_dir)


def verify_release_integrity(release_dir: Path) -> FrozenRelease:
    """Re-verify release.json schema, absence of WAL, and every listed artifact's byte size and SHA-256."""
    manifest_path = release_dir / "release.json"
    if not manifest_path.is_file():
        raise ReleaseIntegrityError(f"Missing release.json in '{release_dir}'.")
    try:
        doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ReleaseIntegrityError(f"Corrupt release.json in '{release_dir}': {exc}") from exc

    errs = validate_control_record("release_manifest", doc)
    if errs:
        raise ReleaseIntegrityError(f"Malformed release.json: {'; '.join(errs)}")

    db_wal = release_dir / "warehouse.duckdb.wal"
    if db_wal.exists():
        raise ReleaseIntegrityError(f"Sealed release '{release_dir.name}' contains an illegal WAL file.")

    inventory = doc["inventory"]
    if not isinstance(inventory, list) or not inventory:
        raise ReleaseIntegrityError(f"Release '{release_dir.name}' has an empty inventory.")

    listed_paths: set[str] = set()
    for entry in inventory:
        rel = str(entry["path"])
        listed_paths.add(rel)
        target = release_dir / rel
        if not target.is_file():
            raise ReleaseIntegrityError(f"Release artifact missing: '{rel}' in '{release_dir.name}'.")
        actual_bytes = target.stat().st_size
        if actual_bytes != int(entry["bytes"]):
            raise ReleaseIntegrityError(
                f"Release artifact byte mismatch for '{rel}': expected {entry['bytes']}, observed {actual_bytes}."
            )
        actual_sha = sha256_file(target)
        if actual_sha != str(entry["sha256"]):
            raise ReleaseIntegrityError(
                f"Release artifact SHA-256 mismatch for '{rel}': expected {entry['sha256']}, observed {actual_sha}."
            )

    for required_file in ("warehouse.duckdb", "index.html", "evidence/checks.json"):
        if required_file not in listed_paths:
            raise ReleaseIntegrityError(
                f"Release '{release_dir.name}' inventory missing mandatory artifact '{required_file}'."
            )

    return FrozenRelease(
        release_id=str(doc["release_id"]),
        release_dir=release_dir,
        release_manifest_path=manifest_path,
        release_manifest=doc,
        release_hash=sha256_file(manifest_path),
    )
