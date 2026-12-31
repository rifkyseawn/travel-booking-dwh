"""Integration tests for public test suite (OS writer lock contention, journal durability, redaction, stale generation)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from travel_dwh.batch.context import (
    PinnedPointer,
    StaleGenerationError,
    assert_pointer_unchanged,
    create_run_context,
)
from travel_dwh.batch.journal import (
    RunJournal,
    find_interrupted_runs,
    read_dataset_journal,
)
from travel_dwh.batch.lock import DatasetLock, WriterLockError
from travel_dwh.config import resolve_settings
from travel_dwh.ingest.manifest import atomic_write_json


@pytest.mark.integration
def test_concurrent_writer_lock_serializes_two_processes_and_handles_stale_owner(tmp_path: Path) -> None:
    """Race two writers: second exits with WriterLockError (code 4); stale owner text never blocks after crash."""
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    dataset_dir = settings.dataset_dir("golden")
    dataset_dir.mkdir(parents=True)

    # Plant stale owner text from a dead PID without holding the OS lock -> must NOT block!
    atomic_write_json(
        dataset_dir / "writer.owner.json",
        {"pid": 999999, "run_id": "dead_run", "operation": "crashed"},
    )
    with DatasetLock(dataset_dir, run_id="run_recover", operation="test"):
        assert (dataset_dir / "writer.lock").is_file()

    # Hold lock in child subprocess -> parent acquisition MUST fail with WriterLockError (exit_code 4).
    holder_script = (
        "import sys\n"
        "from pathlib import Path\n"
        "from travel_dwh.batch.lock import DatasetLock\n"
        "ds = Path(sys.argv[1])\n"
        "with DatasetLock(ds, run_id='child_holder', operation='demo'):\n"
        "    print('LOCKED', flush=True)\n"
        "    sys.stdin.readline()\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", holder_script, str(dataset_dir)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        ready = proc.stdout.readline().strip() if proc.stdout else ""
        assert ready == "LOCKED", proc.stderr.read() if proc.stderr else ""

        with pytest.raises(WriterLockError) as exc_info:
            with DatasetLock(dataset_dir, run_id="contender", operation="run"):
                pass
        assert exc_info.value.exit_code == 4
    finally:
        if proc.stdin:
            proc.stdin.write("done\n")
            proc.stdin.flush()
        proc.wait(timeout=5)

    # Once child exits, lock is immediately acquirable and writer.lock still exists (never deleted).
    assert (dataset_dir / "writer.lock").is_file()
    with DatasetLock(dataset_dir, run_id="after_release", operation="run"):
        pass
@pytest.mark.integration
def test_journal_durability_redaction_abrupt_exit_and_stale_generation(tmp_path: Path) -> None:
    """Confirm redacted error logging, reopened journal after abrupt exit, stage receipts, and generation check."""
    settings = resolve_settings(
        env={},
        cli_overrides={"data_root": str(tmp_path / "var"), "disk_floor_gib": 0.0},
    )
    ctx = create_run_context(dataset_id="golden", operation="run", settings=settings, run_id="run_abrupt_1")
    journal = RunJournal(
        dataset_dir=ctx.dataset_dir,
        dataset_id=ctx.dataset_id,
        run_id=ctx.run_id,
        operation=ctx.operation,
        git_revision=ctx.git_revision,
        parameters=settings.to_sanitized_dict(),
        batch_id="A",
    )
    journal.record_step(stage="ingest", status="STARTED", input_rows=34)
    receipt_path = journal.write_stage_receipt("ingest", {"batch_id": "A", "status": "OK"})
    assert receipt_path.is_file()

    # Simulate abrupt exit before terminal step -> reopened journal detects interrupted run!
    interrupted = find_interrupted_runs(ctx.dataset_dir)
    assert len(interrupted) == 1
    assert interrupted[0]["run_id"] == "run_abrupt_1"

    # Reopen journal on same run_id and mark INTERRUPTED with secret-shaped error text -> must redact!
    reopened = RunJournal(
        dataset_dir=ctx.dataset_dir,
        dataset_id=ctx.dataset_id,
        run_id=ctx.run_id,
        operation=ctx.operation,
        git_revision=ctx.git_revision,
        parameters=settings.to_sanitized_dict(),
        batch_id="A",
    )
    rec = reopened.record_step(
        stage="recover",
        status="INTERRUPTED",
        error_summary="Crash at /home/alice/secret with api_key=SUPERSECRET123 and C:\\Users\\Rifky\\file",
        reason_code="INTERRUPTED",
    )
    assert rec["step_no"] == 2
    assert "SUPERSECRET123" not in rec["error_summary"]
    assert "/home/alice" not in rec["error_summary"]
    assert "C:\\Users\\Rifky" not in rec["error_summary"]
    assert find_interrupted_runs(ctx.dataset_dir) == []
    assert len(read_dataset_journal(ctx.dataset_dir)) == 2

    # Stale pointer generation check catches concurrent promotion!
    assert_pointer_unchanged(ctx.dataset_dir, None)
    atomic_write_json(
        ctx.dataset_dir / "current.json",
        {
            "schema_version": 1,
            "dataset_id": "golden",
            "release_id": "rel_1",
            "release_hash": "a" * 64,
            "generation": 1,
        },
    )
    with pytest.raises(StaleGenerationError):
        assert_pointer_unchanged(ctx.dataset_dir, None)
    assert_pointer_unchanged(
        ctx.dataset_dir,
        PinnedPointer(dataset_id="golden", release_id="rel_1", release_hash="a" * 64, generation=1),
    )
