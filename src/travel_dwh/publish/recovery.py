"""Crash reconciliation, ancestor verification, and locked rollback recovery (T23, T24)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.batch.context import PinnedPointer, create_run_context
from travel_dwh.batch.journal import (
    RunJournal,
    find_interrupted_runs,
    read_dataset_journal,
)
from travel_dwh.batch.lock import DatasetLock
from travel_dwh.config import EXIT_OK, EXIT_USAGE_OR_CONFIG, RuntimeSettings
from travel_dwh.publish.freeze import (
    FrozenRelease,
    ReleaseIntegrityError,
    verify_release_integrity,
)
from travel_dwh.publish.pointer import commit_release_pointer, resolve_active_release


@dataclass(frozen=True)
class CrashRepairAction:
    """Recorded reconciliation action taken on an interrupted run discovered at startup."""

    run_id: str
    kind: str  # POST_COMMIT_REPAIRED | PRE_COMMIT_MARKED_INTERRUPTED
    release_id: str | None
    message: str


@dataclass(frozen=True)
class RollbackResult:
    """Outcome of a locked ancestor rollback operation."""

    run_id: str
    previous_pointer: PinnedPointer
    new_pointer: PinnedPointer
    restored_release: FrozenRelease
    reason: str
    exit_code: int = EXIT_OK


def reconcile_interrupted_runs(
    dataset_dir: Path,
    settings: RuntimeSettings,
    *,
    dataset_id: str | None = None,
) -> list[CrashRepairAction]:
    """Reconcile any STARTED/RUNNING interrupted runs against current.json before advancing.

    - If current.json already points to a release created by the interrupted run_id:
      record missing terminal SUCCEEDED audit step (post-commit repair, NO double load).
    - Otherwise:
      mark the interrupted run INTERRUPTED and preserve the prior active release intact.
    """
    interrupted = find_interrupted_runs(dataset_dir)
    if not interrupted:
        return []

    active = resolve_active_release(dataset_dir)
    active_run_id = active[1].release_manifest.get("run_id") if active is not None else None
    active_release_id = active[0].release_id if active is not None else None
    active_cutoff = active[1].release_manifest.get("cutoff_utc") if active is not None else None

    actions: list[CrashRepairAction] = []
    for rec in interrupted:
        rid = str(rec["run_id"])
        ds_id = dataset_id or str(rec["dataset_id"])
        journal = RunJournal(
            dataset_dir=dataset_dir,
            dataset_id=ds_id,
            run_id=rid,
            operation=str(rec["operation"]),
            git_revision=rec.get("git_revision"),
            parameters=rec.get("parameters") or {},
            batch_id=rec.get("batch_id"),
            parent_release=rec.get("parent_release"),
            data_cutoff_utc=rec.get("data_cutoff_utc"),
        )
        if active_run_id is not None and rid == active_run_id:
            journal.record_step(
                stage="repair",
                status="SUCCEEDED",
                release_id=active_release_id,
                data_cutoff_utc=active_cutoff,
                evidence={"repaired_from_pointer": True, "release_id": active_release_id},
            )
            actions.append(
                CrashRepairAction(
                    run_id=rid,
                    kind="POST_COMMIT_REPAIRED",
                    release_id=active_release_id,
                    message=f"Reconciled missing terminal audit step for already-committed release '{active_release_id}'.",
                )
            )
        else:
            journal.record_step(
                stage="recover",
                status="INTERRUPTED",
                release_id=None,
                reason_code="PRE_COMMIT_INTERRUPTED",
                error_summary="Previous attempt terminated before pointer replacement; prior release preserved.",
                evidence={"active_release": active_release_id},
            )
            actions.append(
                CrashRepairAction(
                    run_id=rid,
                    kind="PRE_COMMIT_MARKED_INTERRUPTED",
                    release_id=active_release_id,
                    message=f"Marked uncommitted interrupted run '{rid}' INTERRUPTED; active release remains '{active_release_id}'.",
                )
            )
    return actions


def collect_rejected_batch_ids(dataset_dir: Path) -> set[str]:
    """Return batch IDs recorded as deterministically FAILED in the dataset journal."""
    rejected: set[str] = set()
    for rec in read_dataset_journal(dataset_dir):
        if rec.get("status") == "FAILED" and rec.get("batch_id"):
            rejected.add(str(rec["batch_id"]))
    return rejected


def _verify_ancestor_chain(
    dataset_dir: Path,
    current_release: FrozenRelease,
    target_release_id: str,
) -> FrozenRelease:
    """Walk parent_release chain from current_release to verify target_release_id is an intact ancestor."""
    if target_release_id == current_release.release_id:
        raise ValueError(f"Release '{target_release_id}' is already the active release.")

    visited: set[str] = {current_release.release_id}
    cursor = current_release.release_manifest.get("parent_release")
    while cursor is not None:
        if cursor in visited:
            raise ReleaseIntegrityError(f"Cycle detected in release parent chain at '{cursor}'.")
        visited.add(cursor)
        rel_dir = dataset_dir / "releases" / str(cursor)
        frozen = verify_release_integrity(rel_dir)
        if frozen.release_id == target_release_id:
            return frozen
        cursor = frozen.release_manifest.get("parent_release")

    raise ReleaseIntegrityError(
        f"Release '{target_release_id}' is not an intact ancestor of active release '{current_release.release_id}'."
    )


def rollback_to_release(
    *,
    dataset_id: str,
    target_release_id: str,
    reason: str,
    settings: RuntimeSettings,
    on_export_refresh: Callable[[PinnedPointer, FrozenRelease], Any] | None = None,
) -> RollbackResult:
    """Repoint current.json under lock to an intact ancestor release, advancing pointer generation."""
    if not reason or not reason.strip():
        raise ValueError("Rollback requires a non-empty --reason explanation for the audit journal.")

    ctx = create_run_context(dataset_id=dataset_id, operation="rollback", settings=settings)
    with DatasetLock(ctx.dataset_dir, run_id=ctx.run_id, operation="rollback"):
        reconcile_interrupted_runs(ctx.dataset_dir, settings, dataset_id=dataset_id)
        active = resolve_active_release(ctx.dataset_dir)
        if active is None:
            raise ReleaseIntegrityError(
                f"Dataset '{dataset_id}' has no active release to roll back from."
            )
        prev_pointer, prev_frozen = active

        journal = RunJournal(
            dataset_dir=ctx.dataset_dir,
            dataset_id=ctx.dataset_id,
            run_id=ctx.run_id,
            operation="rollback",
            git_revision=ctx.git_revision,
            parameters={"target_release_id": target_release_id, "reason": reason.strip()},
            parent_release=prev_pointer.release_id,
            data_cutoff_utc=prev_frozen.release_manifest["cutoff_utc"],
        )
        journal.record_step(stage="validate_ancestor", status="STARTED")

        try:
            target_frozen = _verify_ancestor_chain(ctx.dataset_dir, prev_frozen, target_release_id)
            new_pointer = commit_release_pointer(
                dataset_dir=ctx.dataset_dir,
                dataset_id=ctx.dataset_id,
                frozen=target_frozen,
                expected_parent=prev_pointer,
            )
            if on_export_refresh is not None:
                on_export_refresh(new_pointer, target_frozen)
        except Exception as exc:
            journal.record_step(
                stage="rollback",
                status="FAILED",
                reason_code="ROLLBACK_FAILED",
                error_summary=str(exc),
            )
            raise

        journal.record_step(
            stage="rollback",
            status="SUCCEEDED",
            release_id=target_frozen.release_id,
            data_cutoff_utc=target_frozen.release_manifest["cutoff_utc"],
            evidence={
                "previous_release": prev_pointer.release_id,
                "previous_generation": prev_pointer.generation,
                "restored_release": target_frozen.release_id,
                "new_generation": new_pointer.generation,
                "reason": reason.strip(),
                "restored_watermark_utc": target_frozen.release_manifest["watermark_utc"],
            },
        )
        return RollbackResult(
            run_id=ctx.run_id,
            previous_pointer=prev_pointer,
            new_pointer=new_pointer,
            restored_release=target_frozen,
            reason=reason.strip(),
            exit_code=EXIT_OK if new_pointer.generation > prev_pointer.generation else EXIT_USAGE_OR_CONFIG,
        )
