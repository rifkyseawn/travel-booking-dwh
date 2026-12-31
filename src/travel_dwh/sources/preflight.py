"""Conservative disk, memory, and peak-RSS preflight controls for bounded medium and scale runs."""

from __future__ import annotations

import os
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.config import RuntimeSettings

# Conservative empirical per-booking byte estimates covering:
# staged CSVs + raw Parquet + candidate DB + full-rebuild comparison + spill headroom (2x variable factor).
BYTES_PER_BOOKING_ESTIMATE = 6_500  # ~65 MiB for 10k, ~650 MiB for 100k, ~6.5 GiB for 1M
BYTES_PER_FLIGHT_ESTIMATE = 900
MIN_RESERVE_BYTES = 1 * (1024**3)  # 1 GiB mandatory reserve per docs/model.md


@dataclass(frozen=True)
class ScalePreflightReport:
    """Resource headroom assessment executed before allocating bounded generation or copy buffers."""

    ok: bool
    preset: str
    booking_target: int
    flight_count: int
    estimated_required_bytes: int
    free_disk_bytes: int
    available_ram_mib: int | None
    warnings: tuple[str, ...]
    error_message: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "preset": self.preset,
            "booking_target": self.booking_target,
            "flight_count": self.flight_count,
            "estimated_required_bytes": self.estimated_required_bytes,
            "estimated_required_mib": round(self.estimated_required_bytes / (1024**2), 2),
            "free_disk_bytes": self.free_disk_bytes,
            "free_disk_gib": round(self.free_disk_bytes / (1024**3), 2),
            "available_ram_mib": self.available_ram_mib,
            "warnings": list(self.warnings),
            "error_message": self.error_message,
        }


def probe_available_ram_mib() -> int | None:
    """Best-effort available physical RAM in MiB without extra dependencies."""
    if sys.platform.startswith("linux"):
        meminfo = Path("/proc/meminfo")
        if meminfo.is_file():
            for line in meminfo.read_text(encoding="utf-8", errors="ignore").splitlines():
                if line.startswith("MemAvailable:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        return int(parts[1]) // 1024
    return None


def probe_peak_rss_mib() -> float | None:
    """Return peak resident set size (self + children) in MiB on POSIX, or None if unavailable."""
    try:
        import resource

        self_max = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        child_max = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        # Linux reports KiB; macOS reports bytes.
        divisor = (1024.0 * 1024.0) if sys.platform == "darwin" else 1024.0
        return round(max(self_max, child_max) / divisor, 2)
    except (ImportError, OSError, ValueError):
        return None


def _existing_ancestor(path: Path) -> Path:
    cur = path.resolve()
    while not cur.exists() and cur.parent != cur:
        cur = cur.parent
    return cur


def check_scale_preflight(
    *,
    preset: str,
    booking_target: int,
    flight_count: int,
    target_dir: Path,
    settings: RuntimeSettings,
    free_bytes_override: int | None = None,
    available_ram_mib_override: int | None = None,
) -> ScalePreflightReport:
    """Evaluate disk and memory headroom conservatively BEFORE allocating generation/copy output."""
    variable_bytes = (
        booking_target * BYTES_PER_BOOKING_ESTIMATE + flight_count * BYTES_PER_FLIGHT_ESTIMATE
    )
    # 2x headroom on variable footprint + configured disk reserve (min 1 GiB) and disk floor.
    reserve_bytes = max(MIN_RESERVE_BYTES, int(settings.disk_reserve_gib * (1024**3)))
    floor_bytes = int(settings.disk_floor_gib * (1024**3))
    estimated_required = max(floor_bytes, (2 * variable_bytes) + reserve_bytes)

    if free_bytes_override is not None:
        free_bytes = int(free_bytes_override)
    else:
        usage = shutil.disk_usage(_existing_ancestor(target_dir))
        free_bytes = int(usage.free)

    avail_ram = (
        available_ram_mib_override
        if available_ram_mib_override is not None
        else probe_available_ram_mib()
    )

    warnings: list[str] = []
    if avail_ram is not None and avail_ram < settings.low_memory_warn_mib:
        warnings.append(
            f"Low available physical RAM ({avail_ram} MiB < {settings.low_memory_warn_mib} MiB threshold). "
            "Consider --duckdb-threads 1 --memory-limit 1GB --chunk-size 5000."
        )
    if preset == "scale" and os.environ.get("TRAVEL_DWH_ALLOW_SCALE", "") != "1":
        warnings.append(
            "Scale preset (1,000,000 bookings) is a manual experiment; verify disk and RAM headroom explicitly."
        )

    if free_bytes < estimated_required:
        req_gib = estimated_required / (1024**3)
        free_gib = free_bytes / (1024**3)
        err = (
            f"Insufficient free disk space for preset '{preset}' ({booking_target} bookings, "
            f"{flight_count} flights): {free_gib:.2f} GiB free < {req_gib:.2f} GiB conservative requirement "
            f"(includes 2x variable headroom + {reserve_bytes / (1024**3):.2f} GiB reserve). "
            "Aborting before allocation; free disk space or select a smaller preset."
        )
        return ScalePreflightReport(
            ok=False,
            preset=preset,
            booking_target=booking_target,
            flight_count=flight_count,
            estimated_required_bytes=estimated_required,
            free_disk_bytes=free_bytes,
            available_ram_mib=avail_ram,
            warnings=tuple(warnings),
            error_message=err,
        )

    return ScalePreflightReport(
        ok=True,
        preset=preset,
        booking_target=booking_target,
        flight_count=flight_count,
        estimated_required_bytes=estimated_required,
        free_disk_bytes=free_bytes,
        available_ram_mib=avail_ram,
        warnings=tuple(warnings),
        error_message=None,
    )
