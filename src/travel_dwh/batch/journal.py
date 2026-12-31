"""Durable run journal, stage receipts, redaction, and restart inspection."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC, format_utc_timestamp
from travel_dwh.ingest.manifest import atomic_write_json

VALID_RUN_STATUSES = frozenset({"STARTED", "RUNNING", "SUCCEEDED", "NO_OP", "FAILED", "INTERRUPTED"})
TERMINAL_RUN_STATUSES = frozenset({"SUCCEEDED", "NO_OP", "FAILED", "INTERRUPTED"})

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(api[_-]?key|token|secret|password|passwd)\s*[:=]\s*[^\s,;\"']+"), r"\1=[REDACTED]"),
    (re.compile(r"(?i)bearer\s+[A-Za-z0-9._-]+"), "Bearer [REDACTED]"),
    (re.compile(r"[A-Za-z]:\\Users\\[^\\/\s]+"), "<USER_HOME>"),
    (re.compile(r"/home/[^/\s]+"), "<USER_HOME>"),
    (re.compile(r"/Users/[^/\s]+"), "<USER_HOME>"),
)


def redact_text(text: str | None) -> str | None:
    """Redact potential host home paths, tokens, and secret-like values from logs/diagnostics."""
    if text is None:
        return None
    out = text
    for pattern, repl in _SECRET_PATTERNS:
        out = pattern.sub(repl, out)
    return out


def redact_structure(value: Any) -> Any:
    """Recursively redact sensitive strings inside JSON-serializable mappings and lists."""
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, list):
        return [redact_structure(v) for v in value]
    if isinstance(value, tuple):
        return [redact_structure(v) for v in value]
    if isinstance(value, Mapping):
        return {str(k): redact_structure(v) for k, v in value.items()}
    return value


class RunJournal:
    """Durable step-by-step audit journal for one dataset run."""

    def __init__(
        self,
        *,
        dataset_dir: Path,
        dataset_id: str,
        run_id: str,
        operation: str,
        git_revision: str | None,
        parameters: Mapping[str, Any],
        batch_id: str | None = None,
        parent_release: str | None = None,
        data_cutoff_utc: str | None = None,
    ) -> None:
        self.dataset_dir = dataset_dir
        self.dataset_id = dataset_id
        self.run_id = run_id
        self.operation = operation
        self.git_revision = git_revision
        self.parameters = redact_structure(dict(parameters))
        self.batch_id = batch_id
        self.parent_release = parent_release
        self.data_cutoff_utc = data_cutoff_utc
        self.started_at_utc = format_utc_timestamp(dt.datetime.now(UTC))

        self.run_audit_dir = dataset_dir / "runs" / run_id / "audit"
        self.run_journal_path = self.run_audit_dir / "journal.jsonl"
        self.dataset_journal_path = dataset_dir / "audit" / "journal.jsonl"
        self._step_no = self._load_existing_max_step()

    def _load_existing_max_step(self) -> int:
        if not self.run_journal_path.is_file():
            return 0
        max_step = 0
        for line in self.run_journal_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            rec = json.loads(line)
            max_step = max(max_step, int(rec.get("step_no", 0)))
        return max_step

    def record_step(
        self,
        *,
        stage: str,
        status: str,
        batch_id: str | None = None,
        release_id: str | None = None,
        data_cutoff_utc: str | None = None,
        input_rows: int | None = None,
        duplicates: int | None = None,
        quarantined_rows: int | None = None,
        output_rows: int | None = None,
        changed_keys: int | None = None,
        error_summary: str | None = None,
        reason_code: str | None = None,
        counts_by_feed: Mapping[str, Any] | None = None,
        evidence: Mapping[str, Any] | None = None,
        finished: bool | None = None,
    ) -> dict[str, Any]:
        """Append one validated control-schema journal record durably to run and dataset logs."""
        if status not in VALID_RUN_STATUSES:
            raise ValueError(f"Unsupported run journal status '{status}'")
        self._step_no += 1
        is_terminal = status in TERMINAL_RUN_STATUSES if finished is None else finished
        finished_ts = format_utc_timestamp(dt.datetime.now(UTC)) if is_terminal else None

        eff_error = redact_text(error_summary)
        if status == "FAILED" and not eff_error:
            eff_error = f"Run failed at stage '{stage}' (reason={reason_code or 'UNKNOWN'})."

        record: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION_V1,
            "run_id": self.run_id,
            "dataset_id": self.dataset_id,
            "operation": self.operation,
            "stage": stage,
            "status": status,
            "step_no": self._step_no,
            "batch_id": batch_id if batch_id is not None else self.batch_id,
            "parent_release": self.parent_release,
            "release_id": release_id,
            "git_revision": self.git_revision,
            "started_at_utc": self.started_at_utc,
            "finished_at_utc": finished_ts,
            "data_cutoff_utc": data_cutoff_utc if data_cutoff_utc is not None else self.data_cutoff_utc,
            "input_rows": input_rows,
            "duplicates": duplicates,
            "quarantined_rows": quarantined_rows,
            "output_rows": output_rows,
            "changed_keys": changed_keys,
            "error_summary": eff_error,
            "reason_code": reason_code,
            "parameters": self.parameters,
            "counts_by_feed": redact_structure(dict(counts_by_feed or {})),
            "evidence": redact_structure(dict(evidence or {})),
        }
        errs = validate_control_record("run_journal", record)
        assert errs == [], f"Invalid run_journal record: {errs}"

        line = json.dumps(record, sort_keys=True, ensure_ascii=False) + "\n"
        for path in (self.run_journal_path, self.dataset_journal_path):
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())
        return record

    def write_stage_receipt(self, stage: str, receipt: Mapping[str, Any]) -> Path:
        """Persist a sealed stage receipt inside runs/<run_id>/audit/stage_<stage>.json."""
        target = self.run_audit_dir / f"stage_{stage}.json"
        atomic_write_json(target, redact_structure(dict(receipt)))
        return target


def read_dataset_journal(dataset_dir: Path) -> list[dict[str, Any]]:
    """Read all recorded journal entries across the dataset in append order."""
    path = dataset_dir / "audit" / "journal.jsonl"
    if not path.is_file():
        return []
    entries: list[dict[str, Any]] = []
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        entries.append(json.loads(line))
    return entries


def latest_run_records(dataset_dir: Path) -> dict[str, dict[str, Any]]:
    """Return the latest step record per run_id across the dataset."""
    latest: dict[str, dict[str, Any]] = {}
    for entry in read_dataset_journal(dataset_dir):
        rid = str(entry["run_id"])
        prev = latest.get(rid)
        if prev is None or int(entry["step_no"]) >= int(prev["step_no"]):
            latest[rid] = entry
    return latest


def find_interrupted_runs(dataset_dir: Path) -> list[dict[str, Any]]:
    """Return runs whose last journaled status is still STARTED or RUNNING (e.g., after abrupt crash)."""
    return [
        rec
        for rec in latest_run_records(dataset_dir).values()
        if rec.get("status") in {"STARTED", "RUNNING"}
    ]
