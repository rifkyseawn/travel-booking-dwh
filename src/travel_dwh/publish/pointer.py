"""Atomic current.json pointer commit, generation monotonicity, and pinned read-only resolution."""

from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path

from travel_dwh.batch.context import (
    PinnedPointer,
    StaleGenerationError,
    assert_pointer_unchanged,
    read_current_pointer,
)
from travel_dwh.config import EXIT_TRANSIENT_OR_LOCK
from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import SCHEMA_VERSION_V1
from travel_dwh.publish.freeze import (
    FrozenRelease,
    ReleaseIntegrityError,
    verify_release_integrity,
)


class PointerCommitError(RuntimeError):
    """Raised when atomic current.json replacement fails transiently (e.g. sharing lock) or permanently."""

    def __init__(self, message: str, *, transient: bool = False) -> None:
        self.transient = transient
        self.exit_code = EXIT_TRANSIENT_OR_LOCK if transient else 5
        super().__init__(message)


def commit_release_pointer(
    *,
    dataset_dir: Path,
    dataset_id: str,
    frozen: FrozenRelease,
    expected_parent: PinnedPointer | None,
    simulate_crash_before_replace: bool = False,
    replace_fn=os.replace,
    max_transient_attempts: int = 3,
    retry_delay_seconds: float = 0.05,
) -> PinnedPointer:
    """Atomically advance current.json under an active DatasetLock after re-verifying generation and inventory.

    Never unlinks current.json; retries only verified transient sharing conflicts while pointer is unchanged.
    """
    assert_pointer_unchanged(dataset_dir, expected_parent)
    verified = verify_release_integrity(frozen.release_dir)

    next_generation = (expected_parent.generation + 1) if expected_parent is not None else 1
    pointer_doc = {
        "schema_version": SCHEMA_VERSION_V1,
        "dataset_id": dataset_id,
        "release_id": verified.release_id,
        "release_hash": verified.release_hash,
        "generation": next_generation,
    }
    errs = validate_control_record("current_pointer", pointer_doc)
    if errs:
        raise ReleaseIntegrityError(f"Invalid current_pointer document: {'; '.join(errs)}")

    pointer_path = dataset_dir / "current.json"
    tmp_path = dataset_dir / f".current.json.tmp_{uuid.uuid4().hex[:8]}"
    payload = (json.dumps(pointer_doc, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")

    try:
        with tmp_path.open("wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())

        if simulate_crash_before_replace:
            raise RuntimeError(
                f"Simulated crash immediately before atomic pointer replace for release '{verified.release_id}'."
            )

        last_err: OSError | None = None
        for attempt in range(1, max_transient_attempts + 1):
            try:
                replace_fn(tmp_path, pointer_path)
                last_err = None
                break
            except PermissionError as exc:
                last_err = exc
                # Disambiguate by re-reading pointer: if pointer changed concurrently, fail stale!
                current_now = read_current_pointer(dataset_dir)
                if current_now != expected_parent:
                    raise StaleGenerationError(
                        f"Pointer changed during sharing conflict: expected {expected_parent}, now {current_now}."
                    ) from exc
                if attempt < max_transient_attempts:
                    time.sleep(retry_delay_seconds)
            except OSError as exc:
                raise PointerCommitError(
                    f"Atomic pointer replace failed for '{pointer_path.name}': {exc}",
                    transient=False,
                ) from exc

        if last_err is not None:
            raise PointerCommitError(
                f"Pointer replacement denied after {max_transient_attempts} attempt(s) "
                f"(possible active reader holding current.json): {last_err}",
                transient=True,
            ) from last_err
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass

    return PinnedPointer(
        dataset_id=dataset_id,
        release_id=verified.release_id,
        release_hash=verified.release_hash,
        generation=next_generation,
    )


def resolve_active_release(dataset_dir: Path) -> tuple[PinnedPointer, FrozenRelease] | None:
    """Open current.json once, close immediately, and verify the pinned release manifest and inventory."""
    pointer = read_current_pointer(dataset_dir)
    if pointer is None:
        return None
    release_dir = dataset_dir / "releases" / pointer.release_id
    frozen = verify_release_integrity(release_dir)
    if frozen.release_hash != pointer.release_hash:
        raise ReleaseIntegrityError(
            f"Active pointer release_hash mismatch for '{pointer.release_id}': "
            f"pointer={pointer.release_hash}, actual={frozen.release_hash}."
        )
    return pointer, frozen
