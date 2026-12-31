"""Run execution context, pointer generation pinning, git revision, and transform hashing."""

from __future__ import annotations

import datetime as dt
import json
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.config import EXIT_TRANSIENT_OR_LOCK, RuntimeSettings, validate_dataset_id
from travel_dwh.identity import UTC, sha256_canonical, sha256_file


class StaleGenerationError(RuntimeError):
    """Raised when current.json pointer generation advanced concurrently beneath a pinned run."""

    exit_code = EXIT_TRANSIENT_OR_LOCK


@dataclass(frozen=True)
class PinnedPointer:
    """Immutable snapshot of current.json captured when starting a run or reading a release."""

    dataset_id: str
    release_id: str
    release_hash: str
    generation: int


@dataclass(frozen=True)
class RunContext:
    """Bound execution identity for a single CLI or stage attempt."""

    run_id: str
    dataset_id: str
    dataset_dir: Path
    run_dir: Path
    operation: str
    pinned_pointer: PinnedPointer | None
    git_revision: str | None
    transform_hash: str
    settings: RuntimeSettings


def read_current_pointer(dataset_dir: Path) -> PinnedPointer | None:
    """Open current.json once, copy small contents, immediately close handle, and return PinnedPointer."""
    pointer_path = dataset_dir / "current.json"
    if not pointer_path.is_file():
        return None
    raw_text = pointer_path.read_text(encoding="utf-8")
    doc = json.loads(raw_text)
    return PinnedPointer(
        dataset_id=str(doc["dataset_id"]),
        release_id=str(doc["release_id"]),
        release_hash=str(doc["release_hash"]),
        generation=int(doc["generation"]),
    )


def assert_pointer_unchanged(dataset_dir: Path, expected: PinnedPointer | None) -> None:
    """Verify current.json matches the pinned pointer generation and digest before committing."""
    actual = read_current_pointer(dataset_dir)
    if actual != expected:
        raise StaleGenerationError(
            f"Pointer changed concurrently: expected {expected}, observed {actual}."
        )


def detect_git_revision(repo_root: Path) -> str | None:
    """Return local project HEAD commit SHA if an isolated local .git directory exists, else None."""
    local_git = repo_root / ".git"
    if not local_git.is_dir():
        return None
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "--short=12", "HEAD"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if proc.returncode == 0:
            rev = proc.stdout.strip()
            return rev or None
    except OSError:
        return None
    return None


def compute_transform_hash(repo_root: Path) -> str:
    """Compute a deterministic digest of warehouse SQL/YML, contracts, app code, config defaults, and uv.lock."""
    entries: list[list[Any]] = []
    tracked_roots = [
        repo_root / "warehouse" / "dbt_project.yml",
        repo_root / "warehouse" / "models",
        repo_root / "warehouse" / "macros",
        repo_root / "warehouse" / "tests",
        repo_root / "config" / "contracts" / "v1",
        repo_root / "config" / "defaults.yml",
        repo_root / "src" / "travel_dwh",
        repo_root / "uv.lock",
    ]
    files: list[Path] = []
    for root in tracked_roots:
        if root.is_file():
            files.append(root)
        elif root.is_dir():
            for child in root.rglob("*"):
                if child.is_file() and "__pycache__" not in child.parts and child.suffix != ".pyc":
                    files.append(child)

    for fpath in sorted(set(files), key=lambda p: p.relative_to(repo_root).as_posix()):
        rel = fpath.relative_to(repo_root).as_posix()
        entries.append([rel, sha256_file(fpath)])

    return sha256_canonical(["transform_v1", entries])


def generate_run_id(operation: str) -> str:
    """Create a portable, unique, filesystem-safe run identifier."""
    stamp = dt.datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    op_clean = "".join(ch if ch.isalnum() else "_" for ch in operation.lower())[:20] or "run"
    return f"run_{op_clean}_{stamp}_{uuid.uuid4().hex[:8]}"


def create_run_context(
    *,
    dataset_id: str,
    operation: str,
    settings: RuntimeSettings,
    run_id: str | None = None,
) -> RunContext:
    """Pin the active pointer generation, compute transform hash, and prepare run directory identity."""
    valid_ds = validate_dataset_id(dataset_id)
    dataset_dir = settings.dataset_dir(valid_ds)
    rid = run_id if run_id is not None else generate_run_id(operation)
    run_dir = dataset_dir / "runs" / rid
    pinned = read_current_pointer(dataset_dir)
    git_rev = detect_git_revision(settings.repo_root)
    t_hash = compute_transform_hash(settings.repo_root)
    return RunContext(
        run_id=rid,
        dataset_id=valid_ds,
        dataset_dir=dataset_dir,
        run_dir=run_dir,
        operation=operation,
        pinned_pointer=pinned,
        git_revision=git_rev,
        transform_hash=t_hash,
        settings=settings,
    )
