"""Bootstrap and packaging verification tests for the project."""

from __future__ import annotations

import importlib
import struct
import subprocess
import sys

import pytest

from travel_dwh.cli import PLANNED_COMMANDS


@pytest.mark.unit
def test_interpreter_is_x64_python_311() -> None:
    """Confirm the locked test environment runs 64-bit Python 3.11."""
    assert sys.version_info[:2] == (3, 11), f"Expected Python 3.11, got {sys.version}"
    assert struct.calcsize("P") == 8, "Expected 64-bit Python interpreter"
@pytest.mark.unit
def test_core_dependencies_importable() -> None:
    """Confirm core locked dependencies import cleanly without external services."""
    duckdb = importlib.import_module("duckdb")
    yaml = importlib.import_module("yaml")
    dbt_duckdb = importlib.import_module("dbt.adapters.duckdb")

    assert duckdb.__version__
    assert hasattr(yaml, "safe_load")
    assert dbt_duckdb is not None
@pytest.mark.unit
def test_cli_help_lists_planned_commands() -> None:
    """Confirm travel-dwh --help exits 0 and documents every planned command."""
    proc = subprocess.run(
        [sys.executable, "-m", "travel_dwh.cli", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    for command_name in PLANNED_COMMANDS:
        assert command_name in proc.stdout, f"Missing command '{command_name}' in --help output"
@pytest.mark.unit
def test_cli_unknown_argument_returns_exit_code_2() -> None:
    """Confirm unknown CLI arguments fail cleanly with exit code 2."""
    proc = subprocess.run(
        [sys.executable, "-m", "travel_dwh.cli", "--not-a-valid-flag"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
    assert "unrecognized arguments" in proc.stderr
@pytest.mark.unit
def test_cli_unknown_subcommand_returns_exit_code_2() -> None:
    """Confirm an unknown subcommand fails cleanly with exit code 2."""
    proc = subprocess.run(
        [sys.executable, "-m", "travel_dwh.cli", "nonexistent-subcommand"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
