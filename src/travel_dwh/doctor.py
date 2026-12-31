"""Environment and readiness diagnostics (`travel-dwh doctor`).

Doctor inspects runtime prerequisites, packages, paths, disk/RAM headroom, and
active writer lock contention without modifying any existing warehouse database.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import json
import os
import platform
import shutil
import struct
import sys
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from travel_dwh.config import (
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    EXIT_USAGE_OR_CONFIG,
    RuntimeSettings,
)

REQUIRED_DISTRIBUTIONS: tuple[str, ...] = (
    "duckdb",
    "dbt-core",
    "dbt-duckdb",
    "PyYAML",
)

OPTIONAL_EXTENSIONS: tuple[tuple[str, str], ...] = (
    ("apache-airflow", "P1 Linux orchestration (separate environment)"),
    ("google-cloud-bigquery", "P2 optional live BigQuery integration"),
    ("playwright", "Optional headless browser screenshot validation"),
)


@dataclass(frozen=True)
class DoctorCheck:
    """Single diagnostic observation returned by doctor."""

    name: str
    status: str  # PASS | WARN | FAIL | INFO
    detail: str
    remedy: str | None = None
    exit_code: int = EXIT_OK


@dataclass(frozen=True)
class DoctorReport:
    """Aggregate report returned by doctor."""

    checks: tuple[DoctorCheck, ...]
    exit_code: int
    settings: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "exit_code": self.exit_code,
            "settings": self.settings,
            "checks": [asdict(check) for check in self.checks],
        }

    def format_text(self) -> str:
        lines = ["travel-dwh doctor"]
        for check in self.checks:
            lines.append(f"  [{check.status:4s}] {check.name}: {check.detail}")
            if check.remedy:
                lines.append(f"         Remedy: {check.remedy}")
        lines.append(f"Result: {'OK' if self.exit_code == EXIT_OK else 'FAILED'} (exit {self.exit_code})")
        return "\n".join(lines)


def _probe_nonblocking_file_lock(lock_path: Path) -> tuple[bool, str]:
    """Attempt to acquire and immediately release an OS nonblocking exclusive lock.

    Returns (acquired, detail). Never deletes lock_path.
    """
    fd: int | None = None
    try:
        # Open read/write without truncating so existing lock bytes remain intact.
        fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o600)
        if os.fstat(fd).st_size == 0:
            os.write(fd, b"\x00")
            os.fsync(fd)
        if os.name == "nt":
            import msvcrt

            os.lseek(fd, 0, os.SEEK_SET)
            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                return False, f"Lock held by another process ({exc})"
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            except OSError:
                pass
            return True, "Nonblocking byte-range lock available"
        else:
            import fcntl

            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False, "Lock held by another active writer"
            except OSError as exc:
                return False, f"OS file locking failed ({exc})"
            finally:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            return True, "POSIX flock nonblocking lock available"
    except OSError as exc:
        return False, f"Unable to open lock file '{lock_path.name}': {exc}"
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass


def _read_available_ram_mib() -> int | None:
    """Return currently available physical RAM in MiB, or None if unsupported."""
    if os.name == "nt":
        try:
            import ctypes

            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
                return int(stat.ullAvailPhys // (1024 * 1024))
        except Exception:
            return None
        return None

    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        try:
            for line in meminfo.read_text(encoding="utf-8").splitlines():
                if line.startswith("MemAvailable:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return int(parts[1]) // 1024
        except OSError:
            return None
    return None


def _check_python_runtime(
    *,
    version_info: tuple[int, int, int] | None = None,
    pointer_bits: int | None = None,
) -> DoctorCheck:
    ver = version_info if version_info is not None else sys.version_info[:3]
    bits = pointer_bits if pointer_bits is not None else (struct.calcsize("P") * 8)
    ok = ver[:2] == (3, 11) and bits == 64
    detail = f"Python {ver[0]}.{ver[1]}.{ver[2]} ({bits}-bit) on {platform.system()} {platform.machine()}"
    if ok:
        return DoctorCheck(name="python_runtime", status="PASS", detail=detail)
    return DoctorCheck(
        name="python_runtime",
        status="FAIL",
        detail=f"{detail} (requires 64-bit Python 3.11)",
        remedy="Install 64-bit Python 3.11 and recreate the environment with `uv sync --locked`.",
        exit_code=EXIT_USAGE_OR_CONFIG,
    )


def _check_packages(
    *,
    required_distributions: tuple[str, ...] = REQUIRED_DISTRIBUTIONS,
    adapter_module: str = "dbt.adapters.duckdb",
) -> DoctorCheck:
    versions: list[str] = []
    missing: list[str] = []
    for dist_name in required_distributions:
        try:
            ver = importlib.metadata.version(dist_name)
            versions.append(f"{dist_name}=={ver}")
        except importlib.metadata.PackageNotFoundError:
            missing.append(dist_name)

    if missing:
        return DoctorCheck(
            name="packages",
            status="FAIL",
            detail=f"Missing required distribution(s): {', '.join(missing)}",
            remedy="Run `uv sync --locked` from the project root to install locked dependencies.",
            exit_code=EXIT_USAGE_OR_CONFIG,
        )

    try:
        importlib.import_module(adapter_module)
    except Exception as exc:
        return DoctorCheck(
            name="packages",
            status="FAIL",
            detail=f"Failed to import dbt DuckDB adapter ({adapter_module}): {exc}",
            remedy="Verify dbt-core and dbt-duckdb compatibility and rerun `uv sync --locked`.",
            exit_code=EXIT_USAGE_OR_CONFIG,
        )

    return DoctorCheck(
        name="packages",
        status="PASS",
        detail=", ".join(versions),
    )


def _nearest_existing_dir(path: Path) -> Path:
    current = path
    while not current.exists() and current.parent != current:
        current = current.parent
    return current


def _check_writable_paths(settings: RuntimeSettings) -> DoctorCheck:
    targets: list[tuple[str, Path]] = [("data_root", settings.data_root)]
    if settings.spill_dir is not None:
        targets.append(("spill_dir", settings.spill_dir))

    checked: list[str] = []
    for label, target in targets:
        if target.exists() and not target.is_dir():
            return DoctorCheck(
                name="writable_paths",
                status="FAIL",
                detail=f"{label} '{target}' exists as a file, not a directory",
                remedy=f"Remove the conflicting file or set --data-root / TRAVEL_DWH_{label.upper()} to a directory.",
                exit_code=EXIT_USAGE_OR_CONFIG,
            )
        try:
            target.mkdir(parents=True, exist_ok=True)
            probe_file = target / f".doctor_probe_{uuid.uuid4().hex}.tmp"
            probe_file.write_text("ok", encoding="utf-8")
            probe_file.unlink()
        except OSError as exc:
            return DoctorCheck(
                name="writable_paths",
                status="FAIL",
                detail=f"{label} '{target}' is not writable: {exc}",
                remedy="Grant write permissions or point --data-root to a local writable folder.",
                exit_code=EXIT_USAGE_OR_CONFIG,
            )
        checked.append(f"{label}={settings.relative_display(target)}")

    return DoctorCheck(
        name="writable_paths",
        status="PASS",
        detail=f"Writable scratch probe passed ({', '.join(checked)})",
    )


def _check_disk_space(
    settings: RuntimeSettings,
    *,
    disk_usage_fn: Any = shutil.disk_usage,
) -> DoctorCheck:
    target = _nearest_existing_dir(settings.data_root)
    try:
        usage = disk_usage_fn(target)
    except OSError as exc:
        return DoctorCheck(
            name="disk_space",
            status="FAIL",
            detail=f"Unable to measure free disk space on '{target}': {exc}",
            remedy="Check storage availability and pass a local --data-root.",
            exit_code=EXIT_USAGE_OR_CONFIG,
        )

    free_gib = usage.free / (1024**3)
    if free_gib < settings.disk_floor_gib:
        return DoctorCheck(
            name="disk_space",
            status="FAIL",
            detail=(
                f"Free disk space {free_gib:.2f} GiB is below configured floor "
                f"{settings.disk_floor_gib:.2f} GiB"
            ),
            remedy=(
                "Free disk space, choose a volume with more headroom via --data-root, "
                "or lower TRAVEL_DWH_DISK_FLOOR_GIB only for tiny isolated tests."
            ),
            exit_code=EXIT_USAGE_OR_CONFIG,
        )
    return DoctorCheck(
        name="disk_space",
        status="PASS",
        detail=f"{free_gib:.2f} GiB free (floor {settings.disk_floor_gib:.2f} GiB)",
    )


def _check_memory_headroom(
    settings: RuntimeSettings,
    *,
    available_ram_mib: int | None = None,
) -> DoctorCheck:
    avail = _read_available_ram_mib() if available_ram_mib is None else available_ram_mib
    if avail is None:
        return DoctorCheck(
            name="memory_headroom",
            status="INFO",
            detail=f"Available physical RAM metric unavailable; DuckDB cap set to {settings.memory_limit}",
        )
    if avail < settings.low_memory_warn_mib:
        return DoctorCheck(
            name="memory_headroom",
            status="WARN",
            detail=(
                f"Only {avail} MiB available RAM (warn threshold {settings.low_memory_warn_mib} MiB); "
                f"DuckDB cap is {settings.memory_limit}"
            ),
            remedy=(
                "Close other applications or lower limits: TRAVEL_DWH_DUCKDB_THREADS=1 "
                "TRAVEL_DWH_MEMORY_LIMIT=1GB TRAVEL_DWH_CHUNK_SIZE=5000."
            ),
        )
    return DoctorCheck(
        name="memory_headroom",
        status="PASS",
        detail=f"{avail} MiB available RAM; DuckDB cap {settings.memory_limit}, threads {settings.duckdb_threads}",
    )


def _check_writer_locks(settings: RuntimeSettings) -> DoctorCheck:
    # First test OS locking on a disposable scratch file in data_root.
    scratch_lock = settings.data_root / f".doctor_lock_{uuid.uuid4().hex}.lock"
    try:
        settings.data_root.mkdir(parents=True, exist_ok=True)
        acquired, detail = _probe_nonblocking_file_lock(scratch_lock)
    finally:
        if scratch_lock.exists():
            try:
                scratch_lock.unlink()
            except OSError:
                pass

    if not acquired:
        return DoctorCheck(
            name="writer_locks",
            status="FAIL",
            detail=f"OS file lock probe failed on data_root: {detail}",
            remedy="Use a local filesystem supporting OS file locks (avoid network shares or synced folders).",
            exit_code=EXIT_TRANSIENT_OR_LOCK,
        )

    # Next inspect existing dataset writer.lock files non-destructively (never delete them).
    busy_datasets: list[str] = []
    if settings.datasets_root.is_dir():
        for dataset_dir in sorted(settings.datasets_root.iterdir()):
            if not dataset_dir.is_dir():
                continue
            lock_file = dataset_dir / "writer.lock"
            if lock_file.is_file():
                ok, _ = _probe_nonblocking_file_lock(lock_file)
                if not ok:
                    busy_datasets.append(dataset_dir.name)

    if busy_datasets:
        return DoctorCheck(
            name="writer_locks",
            status="FAIL",
            detail=f"Active competing writer lock held on dataset(s): {', '.join(busy_datasets)}",
            remedy="Wait for the running travel-dwh process to finish before starting another writer.",
            exit_code=EXIT_TRANSIENT_OR_LOCK,
        )

    return DoctorCheck(
        name="writer_locks",
        status="PASS",
        detail="OS locking available; no active competing dataset writer locks detected",
    )


def _check_optional_extensions() -> DoctorCheck:
    found: list[str] = []
    absent: list[str] = []
    for dist_name, purpose in OPTIONAL_EXTENSIONS:
        try:
            ver = importlib.metadata.version(dist_name)
            found.append(f"{dist_name}=={ver}")
        except importlib.metadata.PackageNotFoundError:
            absent.append(f"{dist_name} ({purpose})")
    parts: list[str] = []
    if found:
        parts.append(f"installed: {', '.join(found)}")
    if absent:
        parts.append(f"not installed (optional): {', '.join(absent)}")
    return DoctorCheck(
        name="optional_extensions",
        status="INFO",
        detail="; ".join(parts) if parts else "none configured",
    )


def run_doctor(
    settings: RuntimeSettings,
    *,
    version_info: tuple[int, int, int] | None = None,
    pointer_bits: int | None = None,
    required_distributions: tuple[str, ...] = REQUIRED_DISTRIBUTIONS,
    adapter_module: str = "dbt.adapters.duckdb",
    disk_usage_fn: Any = shutil.disk_usage,
    available_ram_mib: int | None = None,
) -> DoctorReport:
    """Execute all non-mutating environment and readiness checks."""
    checks: list[DoctorCheck] = [
        _check_python_runtime(version_info=version_info, pointer_bits=pointer_bits),
        _check_packages(
            required_distributions=required_distributions,
            adapter_module=adapter_module,
        ),
        _check_writable_paths(settings),
        _check_disk_space(settings, disk_usage_fn=disk_usage_fn),
        _check_memory_headroom(settings, available_ram_mib=available_ram_mib),
    ]

    # Only probe locks if data_root passed writability.
    if checks[2].status == "PASS":
        checks.append(_check_writer_locks(settings))
    else:
        checks.append(
            DoctorCheck(
                name="writer_locks",
                status="INFO",
                detail="Skipped because data_root is not writable",
            )
        )

    checks.append(_check_optional_extensions())

    exit_code = EXIT_OK
    for check in checks:
        if check.status == "FAIL":
            if exit_code == EXIT_OK:
                exit_code = check.exit_code
            elif check.exit_code == EXIT_USAGE_OR_CONFIG:
                exit_code = EXIT_USAGE_OR_CONFIG

    return DoctorReport(
        checks=tuple(checks),
        exit_code=exit_code,
        settings=settings.to_sanitized_dict(),
    )


def format_doctor_json(report: DoctorReport) -> str:
    """Render DoctorReport as formatted JSON."""
    return json.dumps(report.to_dict(), indent=2, sort_keys=True)
