"""Cross-platform nonblocking OS dataset writer lock (docs/runbook.md)."""

from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
from typing import Any

from travel_dwh.config import EXIT_TRANSIENT_OR_LOCK
from travel_dwh.identity import UTC, format_utc_timestamp
from travel_dwh.ingest.manifest import atomic_write_json


class WriterLockError(RuntimeError):
    """Raised when another writer actively holds the OS lock for a dataset."""

    exit_code = EXIT_TRANSIENT_OR_LOCK


class DatasetLock:
    """Context manager holding a nonblocking OS exclusive lock on <dataset_dir>/writer.lock.

    Never deletes writer.lock and never breaks a live lock based on age or stale owner text.
    """

    def __init__(
        self,
        dataset_dir: Path,
        *,
        run_id: str,
        operation: str,
        lock_filename: str = "writer.lock",
        owner_filename: str = "writer.owner.json",
    ) -> None:
        self.dataset_dir = dataset_dir
        self.run_id = run_id
        self.operation = operation
        self.lock_path = dataset_dir / lock_filename
        self.owner_path = dataset_dir / owner_filename
        self._fd: int | None = None

    def acquire(self) -> None:
        self.dataset_dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            if os.fstat(fd).st_size == 0:
                os.write(fd, b"\x00")
                os.fsync(fd)
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                try:
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    raise WriterLockError(
                        f"Writer lock '{self.lock_path.name}' is currently held by another process ({exc})."
                    ) from exc
            else:
                import fcntl

                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise WriterLockError(
                        f"Writer lock '{self.lock_path.name}' is currently held by another active writer."
                    ) from exc
                except OSError as exc:
                    raise WriterLockError(
                        f"OS locking failed for '{self.lock_path.name}': {exc}"
                    ) from exc
        except Exception:
            os.close(fd)
            raise

        self._fd = fd
        # Write owner diagnostic metadata separately; stale owner text is overwritten only AFTER OS lock acquisition.
        owner_doc: dict[str, Any] = {
            "pid": os.getpid(),
            "run_id": self.run_id,
            "operation": self.operation,
            "acquired_at_utc": format_utc_timestamp(dt.datetime.now(UTC)),
        }
        atomic_write_json(self.owner_path, owner_doc)

    def release(self) -> None:
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                try:
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                import fcntl

                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def __enter__(self) -> DatasetLock:
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()
