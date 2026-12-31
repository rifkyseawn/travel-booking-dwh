"""Owned HTML export with marker/digest protection and pinned report regeneration."""

from __future__ import annotations

import datetime as dt
import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.batch.lock import DatasetLock
from travel_dwh.config import (
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_USAGE_OR_CONFIG,
    RuntimeSettings,
)
from travel_dwh.identity import (
    SCHEMA_VERSION_V1,
    UTC,
    format_utc_timestamp,
    sha256_bytes,
    sha256_file,
)
from travel_dwh.ingest.manifest import atomic_write_bytes, atomic_write_json
from travel_dwh.publish.freeze import ReleaseIntegrityError
from travel_dwh.publish.pointer import resolve_active_release
from travel_dwh.report.health import HealthProjection
from travel_dwh.report.render import DASHBOARD_OWNERSHIP_MARKER, render_dataset_dashboard


class UnownedExportError(RuntimeError):
    """Raised when an export target exists without ownership marker or with unrecorded manual edits."""

    exit_code = EXIT_EXECUTION_OR_INTEGRITY


@dataclass(frozen=True)
class ReportResult:
    """Outcome of rebuilding derived HTML, health scratch DB, and optional review from pinned evidence."""

    dataset_id: str
    ok: bool
    exit_code: int
    release_id: str | None
    dataset_export_path: Path | None
    public_export_path: Path | None
    health_db_path: Path | None
    review_path: Path | None
    payload_digest: str | None
    t27_passed: bool
    t28_passed: bool
    message: str
    health: HealthProjection | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset_id": self.dataset_id,
            "ok": self.ok,
            "exit_code": self.exit_code,
            "release_id": self.release_id,
            "dataset_export_path": str(self.dataset_export_path) if self.dataset_export_path else None,
            "public_export_path": str(self.public_export_path) if self.public_export_path else None,
            "health_db_path": str(self.health_db_path) if self.health_db_path else None,
            "review_path": str(self.review_path) if self.review_path else None,
            "payload_digest": self.payload_digest,
            "t27_passed": self.t27_passed,
            "t28_passed": self.t28_passed,
            "message": self.message,
        }


def _git_tracked_sha256(repo_root: Path, target_path: Path) -> str | None:
    """Return SHA-256 of the file in local project git HEAD if tracked, else None."""
    try:
        rel = target_path.resolve().relative_to(repo_root.resolve()).as_posix()
    except ValueError:
        return None
    if not (repo_root / ".git").is_dir():
        return None
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "show", f"HEAD:{rel}"],
        capture_output=True,
        check=False,
        timeout=5,
    )
    if proc.returncode != 0:
        return None
    return sha256_bytes(proc.stdout)


def _read_export_receipts(dataset_dir: Path) -> dict[str, dict[str, Any]]:
    receipt_path = dataset_dir / "exports" / "export_receipts.json"
    if not receipt_path.is_file():
        return {}
    try:
        doc = json.loads(receipt_path.read_text(encoding="utf-8"))
        return dict(doc.get("targets", {}))
    except (OSError, json.JSONDecodeError):
        return {}


def _write_export_receipt(
    dataset_dir: Path,
    target_path: Path,
    *,
    sha256_hex: str,
    release_id: str,
) -> None:
    receipt_path = dataset_dir / "exports" / "export_receipts.json"
    targets = _read_export_receipts(dataset_dir)
    key = target_path.resolve().as_posix()
    targets[key] = {
        "sha256": sha256_hex,
        "release_id": release_id,
        "exported_at_utc": format_utc_timestamp(dt.datetime.now(UTC)),
    }
    atomic_write_json(
        receipt_path,
        {
            "schema_version": SCHEMA_VERSION_V1,
            "targets": targets,
        },
    )


def export_dashboard_html(
    *,
    target_path: Path,
    html_bytes: bytes,
    dataset_dir: Path,
    release_id: str,
    settings: RuntimeSettings,
) -> Path:
    """Atomically replace an owned HTML export path after checking ownership marker and intact digest.

    Never overwrites a user-created or manually edited file.
    """
    if DASHBOARD_OWNERSHIP_MARKER.encode("utf-8") not in html_bytes:
        raise UnownedExportError("Rendered HTML is missing the mandatory ownership marker.")

    resolved_target = target_path.resolve()
    if resolved_target.is_symlink():
        raise UnownedExportError(
            f"Refusing to overwrite symlink export target '{target_path}'. Pass a clean --output path."
        )

    export_lock_dir = dataset_dir / "exports"
    export_lock_dir.mkdir(parents=True, exist_ok=True)
    with DatasetLock(export_lock_dir, run_id=f"export_{release_id}", operation="export"):
        if resolved_target.exists():
            if not resolved_target.is_file():
                raise UnownedExportError(f"Export target '{target_path}' exists and is not a regular file.")
            existing_bytes = resolved_target.read_bytes()
            if DASHBOARD_OWNERSHIP_MARKER.encode("utf-8") not in existing_bytes:
                raise UnownedExportError(
                    f"Refusing to overwrite unowned file '{target_path}' (missing ownership marker). "
                    "Use --output <alternate-path>."
                )
            existing_sha = sha256_bytes(existing_bytes)
            receipts = _read_export_receipts(dataset_dir)
            recorded = receipts.get(resolved_target.as_posix())
            recorded_sha = str(recorded["sha256"]) if isinstance(recorded, dict) and recorded.get("sha256") else None
            git_sha = _git_tracked_sha256(settings.repo_root, resolved_target)
            if existing_sha not in {recorded_sha, git_sha}:
                raise UnownedExportError(
                    f"Refusing to overwrite modified export '{target_path}': current SHA-256 "
                    f"({existing_sha[:12]}...) does not match previously exported or tracked digest. "
                    "Use --output <alternate-path>."
                )

        atomic_write_bytes(resolved_target, html_bytes)
        new_sha = sha256_file(resolved_target)
        _write_export_receipt(
            dataset_dir,
            resolved_target,
            sha256_hex=new_sha,
            release_id=release_id,
        )
    return resolved_target


def rebuild_dataset_report(
    *,
    dataset_id: str,
    settings: RuntimeSettings,
    output_path: Path | None = None,
    allow_public_golden_export: bool = True,
) -> ReportResult:
    """Rebuild derived HTML, mart_run_health scratch DB, and automated review from pinned release & journal.

    Never reruns inputs and never modifies sealed releases or current.json.
    """
    dataset_dir = settings.dataset_dir(dataset_id)
    if not dataset_dir.is_dir():
        return ReportResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            release_id=None,
            dataset_export_path=None,
            public_export_path=None,
            health_db_path=None,
            review_path=None,
            payload_digest=None,
            t27_passed=False,
            t28_passed=False,
            message=f"Dataset '{dataset_id}' not found under '{settings.data_root}'.",
        )

    try:
        active = resolve_active_release(dataset_dir)
    except ReleaseIntegrityError as exc:
        return ReportResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            release_id=None,
            dataset_export_path=None,
            public_export_path=None,
            health_db_path=None,
            review_path=None,
            payload_digest=None,
            t27_passed=False,
            t28_passed=False,
            message=str(exc),
        )

    if active is None:
        return ReportResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            release_id=None,
            dataset_export_path=None,
            public_export_path=None,
            health_db_path=None,
            review_path=None,
            payload_digest=None,
            t27_passed=False,
            t28_passed=False,
            message=f"Dataset '{dataset_id}' has no active release to report.",
        )

    pointer, _ = active
    health_db = dataset_dir / "reports" / "health.duckdb"
    rendered, health = render_dataset_dashboard(
        dataset_id=dataset_id,
        settings=settings,
        scratch_health_db=health_db,
    )

    if not rendered.t27_passed or not rendered.t28_passed:
        return ReportResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            release_id=pointer.release_id,
            dataset_export_path=None,
            public_export_path=None,
            health_db_path=health_db,
            review_path=None,
            payload_digest=rendered.payload_digest,
            t27_passed=rendered.t27_passed,
            t28_passed=rendered.t28_passed,
            message=f"Report gate blocked export: T27={rendered.t27_detail}; T28={rendered.t28_detail}",
            health=health,
        )

    dataset_export = dataset_dir / "exports" / "index.html"
    public_export: Path | None = None
    try:
        export_dashboard_html(
            target_path=dataset_export,
            html_bytes=rendered.html_bytes,
            dataset_dir=dataset_dir,
            release_id=pointer.release_id,
            settings=settings,
        )
        if output_path is not None:
            public_export = export_dashboard_html(
                target_path=output_path,
                html_bytes=rendered.html_bytes,
                dataset_dir=dataset_dir,
                release_id=pointer.release_id,
                settings=settings,
            )
        elif (
            allow_public_golden_export
            and dataset_id == "golden"
            and settings.data_root.resolve() == (settings.repo_root / "var").resolve()
        ):
            public_export = export_dashboard_html(
                target_path=settings.repo_root / "dashboard" / "index.html",
                html_bytes=rendered.html_bytes,
                dataset_dir=dataset_dir,
                release_id=pointer.release_id,
                settings=settings,
            )
    except UnownedExportError as exc:
        return ReportResult(
            dataset_id=dataset_id,
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            release_id=pointer.release_id,
            dataset_export_path=dataset_export if dataset_export.is_file() else None,
            public_export_path=None,
            health_db_path=health_db,
            review_path=None,
            payload_digest=rendered.payload_digest,
            t27_passed=rendered.t27_passed,
            t28_passed=rendered.t28_passed,
            message=f"Post-commit export refused for committed release '{pointer.release_id}': {exc}",
            health=health,
        )

    # Optionally generate the 17-item automated review once the report.review module is installed.
    review_path: Path | None = None
    try:
        from travel_dwh.report.review import generate_dataset_review

        review_path = generate_dataset_review(
            dataset_id=dataset_id,
            settings=settings,
            write_public_example=(
                allow_public_golden_export
                and dataset_id == "golden"
                and output_path is None
                and settings.data_root.resolve() == (settings.repo_root / "var").resolve()
            ),
        )
    except ImportError:
        review_path = None

    return ReportResult(
        dataset_id=dataset_id,
        ok=True,
        exit_code=EXIT_OK,
        release_id=pointer.release_id,
        dataset_export_path=dataset_export,
        public_export_path=public_export,
        health_db_path=health_db,
        review_path=review_path,
        payload_digest=rendered.payload_digest,
        t27_passed=rendered.t27_passed,
        t28_passed=rendered.t28_passed,
        message=f"Rebuilt verified offline report for '{dataset_id}' release '{pointer.release_id}'.",
        health=health,
    )
