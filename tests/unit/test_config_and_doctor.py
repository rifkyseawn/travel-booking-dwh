"""Unit and CLI tests for public test suite (typed configuration and doctor)."""

from __future__ import annotations

import json
import subprocess
import sys
from collections import namedtuple
from pathlib import Path

import pytest

from travel_dwh.cli import main as cli_main
from travel_dwh.config import (
    EXIT_OK,
    EXIT_TRANSIENT_OR_LOCK,
    EXIT_USAGE_OR_CONFIG,
    ConfigError,
    load_yaml_strict,
    resolve_safe_path,
    resolve_settings,
    validate_dataset_id,
)
from travel_dwh.doctor import run_doctor

DiskUsage = namedtuple("DiskUsage", ["total", "used", "free"])
@pytest.mark.unit
def test_config_precedence_cli_env_preset_defaults(tmp_path: Path) -> None:
    """Verify CLI > allowlisted env > preset > defaults precedence."""
    settings = resolve_settings(
        preset_overrides={"duckdb_threads": 4, "chunk_size": 5000, "memory_limit": "1GB"},
        env={
            "TRAVEL_DWH_DUCKDB_THREADS": "3",
            "TRAVEL_DWH_MEMORY_LIMIT": "3GB",
            "TRAVEL_DWH_DATA_ROOT": str(tmp_path / "env root"),
        },
        cli_overrides={"duckdb_threads": 1},
    )
    assert settings.duckdb_threads == 1  # CLI wins
    assert settings.memory_limit == "3GB"  # env wins over preset
    assert settings.chunk_size == 5000  # preset wins over default
    assert settings.dbt_threads == 1  # default retained
    assert settings.data_root == (tmp_path / "env root").resolve()
@pytest.mark.unit
def test_yaml_rejects_duplicate_keys(tmp_path: Path) -> None:
    """Confirm strict YAML loader rejects duplicate keys."""
    dup_file = tmp_path / "dup.yml"
    dup_file.write_text("duckdb_threads: 2\nduckdb_threads: 4\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="Duplicate YAML key"):
        load_yaml_strict(dup_file)
@pytest.mark.unit
def test_config_rejects_unknown_keys_and_bad_types() -> None:
    """Confirm unknown env/override keys and out-of-range types fail with remedies."""
    with pytest.raises(ConfigError, match="Unknown TRAVEL_DWH_\\*"):
        resolve_settings(env={"TRAVEL_DWH_BOGUS": "1"})

    with pytest.raises(ConfigError, match="Unknown configuration key"):
        resolve_settings(cli_overrides={"nonexistent_key": 1})

    with pytest.raises(ConfigError, match="Invalid memory_limit"):
        resolve_settings(cli_overrides={"memory_limit": "2TB"})

    with pytest.raises(ConfigError, match="out of allowed range"):
        resolve_settings(cli_overrides={"chunk_size": 50001})

    with pytest.raises(ConfigError, match="expects an integer"):
        resolve_settings(cli_overrides={"duckdb_threads": True})
@pytest.mark.unit
def test_dataset_id_and_symlink_escape_guards(tmp_path: Path) -> None:
    """Confirm safe dataset identifiers and symlink/traversal rejection."""
    assert validate_dataset_id("golden") == "golden"
    assert validate_dataset_id("bts_2025-01") == "bts_2025-01"

    for bad in ("", "Golden", "1abc", "con", "NUL", "../escape", "a" * 41, "has space"):
        with pytest.raises(ConfigError):
            validate_dataset_id(bad)

    base = tmp_path / "base"
    outside = tmp_path / "outside"
    base.mkdir()
    outside.mkdir()
    escape_link = base / "link"
    try:
        escape_link.symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        # Windows without Developer Mode or SeCreateSymbolicLinkPrivilege
        # cannot create the fixture. The production guard is exercised on
        # Linux and on privileged Windows runners.
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("symlink creation requires Windows symbolic-link privilege")
        raise

    with pytest.raises(ConfigError, match="escapes allowed root"):
        resolve_safe_path("link/file.txt", base_dir=base, must_stay_within_base=True)

    with pytest.raises(ConfigError, match="Path traversal"):
        resolve_safe_path("../outside", base_dir=base, must_stay_within_base=True)
@pytest.mark.unit
def test_doctor_valid_local_profile_with_spaces_and_no_db_mutation(tmp_path: Path) -> None:
    """Confirm doctor exits 0 on valid path with spaces and leaves existing DB untouched."""
    spaced_root = tmp_path / "folder with spaces" / "var"
    db_dir = spaced_root / "datasets" / "golden" / "releases" / "r1"
    db_dir.mkdir(parents=True)
    fake_db = db_dir / "warehouse.duckdb"
    sentinel_bytes = b"immutable-db-sentinel"
    fake_db.write_bytes(sentinel_bytes)

    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(spaced_root), "disk_floor_gib": 0.01},
    )
    report = run_doctor(settings)

    assert report.exit_code == EXIT_OK
    assert fake_db.read_bytes() == sentinel_bytes
    statuses = {c.name: c.status for c in report.checks}
    assert statuses["python_runtime"] == "PASS"
    assert statuses["packages"] == "PASS"
    assert statuses["writable_paths"] == "PASS"
    assert statuses["disk_space"] == "PASS"
    assert statuses["writer_locks"] == "PASS"
    assert statuses["optional_extensions"] == "INFO"
@pytest.mark.unit
def test_doctor_detects_wrong_runtime_missing_dependency_and_low_disk(tmp_path: Path) -> None:
    """Confirm actionable remedies on 32-bit/wrong Python, missing package, and low disk."""
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 3.0},
    )
    report = run_doctor(
        settings,
        version_info=(3, 12, 0),
        pointer_bits=32,
        required_distributions=("definitely-not-installed-pkg-xyz",),
        disk_usage_fn=lambda _p: DiskUsage(total=10 * 1024**3, used=9 * 1024**3, free=512 * 1024**2),
        available_ram_mib=512,
    )
    assert report.exit_code == EXIT_USAGE_OR_CONFIG
    by_name = {c.name: c for c in report.checks}
    assert by_name["python_runtime"].status == "FAIL"
    assert by_name["python_runtime"].remedy
    assert by_name["packages"].status == "FAIL"
    assert by_name["packages"].remedy
    assert by_name["disk_space"].status == "FAIL"
    assert by_name["disk_space"].remedy
    assert by_name["memory_headroom"].status == "WARN"
    assert by_name["memory_headroom"].remedy
@pytest.mark.unit
def test_doctor_detects_unwritable_data_root(tmp_path: Path) -> None:
    """Confirm conflicting file at data_root fails cleanly with remedy."""
    blocking_file = tmp_path / "not_a_dir"
    blocking_file.write_text("file", encoding="utf-8")
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(blocking_file), "disk_floor_gib": 0.0},
    )
    report = run_doctor(settings)
    assert report.exit_code == EXIT_USAGE_OR_CONFIG
    by_name = {c.name: c for c in report.checks}
    assert by_name["writable_paths"].status == "FAIL"
    assert by_name["writable_paths"].remedy
@pytest.mark.unit
def test_doctor_detects_active_writer_lock_conflict(tmp_path: Path) -> None:
    """Confirm doctor reports exit code 4 when another process holds a dataset writer.lock."""
    data_root = tmp_path / "var"
    lock_dir = data_root / "datasets" / "golden"
    lock_dir.mkdir(parents=True)
    lock_file = lock_dir / "writer.lock"
    lock_file.write_bytes(b"\x00")

    # Hold the OS lock in a child Python process so POSIX/Windows lock semantics are tested realistically.
    holder_code = (
        "import os, sys, time\n"
        "p = sys.argv[1]\n"
        "fd = os.open(p, os.O_RDWR | os.O_CREAT, 0o600)\n"
        "if os.name == 'nt':\n"
        "    import msvcrt; os.lseek(fd, 0, os.SEEK_SET); msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)\n"
        "else:\n"
        "    import fcntl; fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "print('LOCKED', flush=True)\n"
        "sys.stdin.readline()\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", holder_code, str(lock_file)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        ready = proc.stdout.readline().strip() if proc.stdout else ""
        assert ready == "LOCKED", proc.stderr.read() if proc.stderr else ""

        settings = resolve_settings(
            env={},
            cli_overrides={"data_root": str(data_root), "disk_floor_gib": 0.0},
        )
        report = run_doctor(settings)
        assert report.exit_code == EXIT_TRANSIENT_OR_LOCK
        by_name = {c.name: c for c in report.checks}
        assert by_name["writer_locks"].status == "FAIL"
        assert "golden" in by_name["writer_locks"].detail
        assert lock_file.is_file()  # doctor must never delete writer.lock
    finally:
        if proc.stdin:
            proc.stdin.write("release\n")
            proc.stdin.flush()
        proc.wait(timeout=5)
@pytest.mark.unit
def test_cli_doctor_json_and_bad_override(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Confirm CLI doctor exits 0 on valid profile and 2 on invalid override."""
    rc = cli_main(["--data-root", str(tmp_path / "var"), "doctor", "--json"])
    assert rc == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["exit_code"] == 0

    rc_bad = cli_main(["--memory-limit", "INVALID", "doctor"])
    assert rc_bad == EXIT_USAGE_OR_CONFIG
    err = capsys.readouterr().err
    assert "Remedy:" in err
