"""Reporter-owned mart_run_health projection built in a private scratch DuckDB over audit snapshots.

Never mutates a sealed release database. Implements the single mart_run_health schema from
docs/model.md and docs/model.md.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from travel_dwh.batch.context import read_current_pointer
from travel_dwh.batch.journal import latest_run_records, read_dataset_journal, redact_structure
from travel_dwh.config import RuntimeSettings


@dataclass
class HealthProjection:
    """Materialized mart_run_health rows and summarized pipeline/incident context for reporting."""

    dataset_id: str
    active_release_id: str | None
    active_generation: int | None
    latest_attempt: dict[str, Any] | None
    runs: list[dict[str, Any]] = field(default_factory=list)
    health_rows: list[dict[str, Any]] = field(default_factory=list)
    incidents: list[dict[str, Any]] = field(default_factory=list)
    latest_c_incident: dict[str, Any] | None = None
    replay_summary: dict[str, Any] = field(default_factory=dict)
    late_business_events_total: int = 0
    delivery_warnings_total: int = 0
    failed_checks_total: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset_id": self.dataset_id,
            "active_release_id": self.active_release_id,
            "active_generation": self.active_generation,
            "latest_attempt": self.latest_attempt,
            "runs": self.runs,
            "mart_run_health": self.health_rows,
            "incidents": self.incidents,
            "latest_c_incident": self.latest_c_incident,
            "replay_summary": self.replay_summary,
            "late_business_events_total": self.late_business_events_total,
            "delivery_warnings_total": self.delivery_warnings_total,
            "failed_checks_total": self.failed_checks_total,
        }


def _collect_check_snapshots(dataset_dir: Path) -> list[dict[str, Any]]:
    """Collect check_result records across runs/*/evidence/checks.json and releases/*/evidence/checks.json."""
    by_key: dict[tuple[str, str], dict[str, Any]] = {}

    # Read run-level check snapshots first, then release-level (which fill release_id cleanly).
    candidate_files: list[Path] = []
    runs_dir = dataset_dir / "runs"
    if runs_dir.is_dir():
        for p in sorted(runs_dir.glob("*/evidence/checks.json")):
            candidate_files.append(p)
    releases_dir = dataset_dir / "releases"
    if releases_dir.is_dir():
        for p in sorted(releases_dir.glob("*/evidence/checks.json")):
            candidate_files.append(p)

    for path in candidate_files:
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for rec in doc.get("checks", []):
            if not isinstance(rec, dict):
                continue
            rid = str(rec.get("run_id", ""))
            cid = str(rec.get("check_id", ""))
            if not rid or not cid:
                continue
            by_key[(rid, cid)] = redact_structure(rec)

    return [by_key[k] for k in sorted(by_key.keys())]


def _collect_quarantine_incidents(dataset_dir: Path) -> list[dict[str, Any]]:
    """Collect persisted quarantine evidence artifacts across quarantine/*/quarantine.json."""
    incidents: list[dict[str, Any]] = []
    q_root = dataset_dir / "quarantine"
    if not q_root.is_dir():
        return incidents
    for q_file in sorted(q_root.glob("*/quarantine.json")):
        try:
            doc = json.loads(q_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        rel = q_file.relative_to(dataset_dir).as_posix()
        incidents.append(
            redact_structure(
                {
                    "run_id": doc.get("run_id"),
                    "evidence_path": rel,
                    "record_count": doc.get("record_count", 0),
                    "accounting": doc.get("accounting", {}),
                    "records": doc.get("records", [])[:25],
                }
            )
        )
    return incidents


def build_mart_run_health(
    *,
    dataset_dir: Path,
    dataset_id: str,
    settings: RuntimeSettings,
    scratch_db: Path | None = None,
    inline_checks: list[dict[str, Any]] | None = None,
) -> HealthProjection:
    """Build mart_run_health in a private reporter scratch DuckDB from audit/check snapshots."""
    pointer = read_current_pointer(dataset_dir)
    all_journal = read_dataset_journal(dataset_dir)
    latest_by_run = latest_run_records(dataset_dir)
    check_records = _collect_check_snapshots(dataset_dir)

    if inline_checks:
        existing_keys = {(str(r["run_id"]), str(r["check_id"])) for r in check_records}
        for rec in inline_checks:
            key = (str(rec.get("run_id", "")), str(rec.get("check_id", "")))
            if key not in existing_keys and key[0] and key[1]:
                check_records.append(redact_structure(rec))

    incidents = _collect_quarantine_incidents(dataset_dir)

    db_target = str(scratch_db) if scratch_db is not None else ":memory:"
    if scratch_db is not None:
        scratch_db.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(db_target)
    health_rows: list[dict[str, Any]] = []
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")

        conn.execute(
            """
            CREATE OR REPLACE TABLE raw_check_snapshots (
                run_id VARCHAR,
                check_id VARCHAR,
                dataset_id VARCHAR,
                batch_id VARCHAR,
                release_id VARCHAR,
                status VARCHAR,
                population BIGINT,
                failures BIGINT,
                threshold BIGINT,
                reason_code VARCHAR,
                evidence_path VARCHAR,
                checked_at_utc VARCHAR,
                severity VARCHAR,
                observed_json VARCHAR,
                expected_json VARCHAR
            )
            """
        )
        if check_records:
            conn.executemany(
                "INSERT INTO raw_check_snapshots VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        str(r.get("run_id", "")),
                        str(r.get("check_id", "")),
                        str(r.get("dataset_id", dataset_id)),
                        r.get("batch_id"),
                        r.get("release_id"),
                        str(r.get("status", "NOT_RUN")),
                        int(r["population"]) if r.get("population") is not None else None,
                        int(r["failures"]) if r.get("failures") is not None else None,
                        int(r["threshold"]) if r.get("threshold") is not None else None,
                        r.get("reason_code"),
                        r.get("evidence_path"),
                        str(r.get("checked_at_utc", "")),
                        str(r.get("severity", "ERROR")),
                        json.dumps(r.get("observed"), sort_keys=True, ensure_ascii=False),
                        json.dumps(r.get("expected"), sort_keys=True, ensure_ascii=False),
                    )
                    for r in check_records
                ],
            )

        # Single authoritative reporter SQL projection for mart_run_health (docs/model.md).
        conn.execute(
            """
            CREATE OR REPLACE TABLE mart_run_health AS
            WITH ranked AS (
                SELECT
                    run_id,
                    check_id,
                    dataset_id,
                    batch_id,
                    release_id,
                    status,
                    population,
                    failures,
                    threshold,
                    reason_code,
                    evidence_path,
                    CAST(checked_at_utc AS TIMESTAMPTZ) AS checked_at_utc,
                    severity,
                    observed_json,
                    expected_json,
                    ROW_NUMBER() OVER (
                        PARTITION BY run_id, check_id
                        ORDER BY checked_at_utc DESC, CASE WHEN release_id IS NOT NULL THEN 0 ELSE 1 END ASC
                    ) AS rn
                FROM raw_check_snapshots
            )
            SELECT
                run_id,
                check_id,
                dataset_id,
                batch_id,
                release_id,
                status,
                population,
                failures,
                threshold,
                reason_code,
                evidence_path,
                checked_at_utc,
                severity,
                observed_json,
                expected_json
            FROM ranked
            WHERE rn = 1
            ORDER BY checked_at_utc DESC, run_id DESC, check_id ASC
            """
        )
        rows = conn.execute(
            """
            SELECT
                run_id, check_id, dataset_id, batch_id, release_id, status,
                population, failures, threshold, reason_code, evidence_path,
                strftime(checked_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%S.%fZ') AS checked_at_utc,
                severity, observed_json, expected_json
            FROM mart_run_health
            """
        ).fetchall()
        for row in rows:
            health_rows.append(
                {
                    "run_id": row[0],
                    "check_id": row[1],
                    "dataset_id": row[2],
                    "batch_id": row[3],
                    "release_id": row[4],
                    "status": row[5],
                    "population": row[6],
                    "failures": row[7],
                    "threshold": row[8],
                    "reason_code": row[9],
                    "evidence_path": row[10],
                    "checked_at_utc": row[11],
                    "severity": row[12],
                    "observed": json.loads(row[13]) if row[13] else None,
                    "expected": json.loads(row[14]) if row[14] else None,
                }
            )
    finally:
        conn.close()

    # Order run summaries newest-first by started_at_utc and step order.
    runs_ordered = sorted(
        (redact_structure(rec) for rec in latest_by_run.values()),
        key=lambda r: (str(r.get("started_at_utc") or ""), str(r.get("run_id") or "")),
        reverse=True,
    )
    latest_attempt = runs_ordered[0] if runs_ordered else None

    # Compute replay, late business events, delivery warnings, and latest C/rejection incident.
    replays_total = 0
    late_events_total = 0
    for rec in all_journal:
        ev = rec.get("evidence") or {}
        if rec.get("stage") == "validate" and isinstance(ev.get("late_business_events"), int):
            late_events_total += int(ev["late_business_events"])
    for rec in runs_ordered:
        if rec.get("status") == "SUCCEEDED" and rec.get("duplicates"):
            replays_total += int(rec["duplicates"])

    delivery_warnings = sum(
        1 for h in health_rows if h["status"] == "WARN" and h.get("reason_code") == "FEED_LATE"
    )
    failed_checks = sum(1 for h in health_rows if h["status"] == "FAIL")

    # Find latest failed run (especially T10 OVER_REFUND on batch C) for persistent incident overlay.
    latest_c_incident: dict[str, Any] | None = None
    for rec in runs_ordered:
        if rec.get("status") == "FAILED":
            rid = str(rec["run_id"])
            ev = rec.get("evidence") or {}
            matching_q = next((q for q in incidents if q.get("run_id") == rid), None)
            matching_fail_chk = next(
                (h for h in health_rows if h["run_id"] == rid and h["status"] == "FAIL"),
                None,
            )
            latest_c_incident = {
                "run_id": rid,
                "batch_id": rec.get("batch_id"),
                "stage": rec.get("stage"),
                "reason_code": rec.get("reason_code"),
                "check_id": ev.get("primary_check_id")
                or (matching_fail_chk["check_id"] if matching_fail_chk else None),
                "error_summary": rec.get("error_summary"),
                "quarantined_rows": rec.get("quarantined_rows"),
                "evidence_path": ev.get("quarantine_path") or ev.get("checks_path"),
                "checks_path": ev.get("checks_path"),
                "quarantine_records": (matching_q or {}).get("records", []),
                "active_release_preserved": pointer.release_id if pointer else None,
                "started_at_utc": rec.get("started_at_utc"),
                "finished_at_utc": rec.get("finished_at_utc"),
            }
            break

    return HealthProjection(
        dataset_id=dataset_id,
        active_release_id=pointer.release_id if pointer else None,
        active_generation=pointer.generation if pointer else None,
        latest_attempt=latest_attempt,
        runs=runs_ordered,
        health_rows=health_rows,
        incidents=incidents,
        latest_c_incident=latest_c_incident,
        replay_summary={"total_audited_replays": replays_total},
        late_business_events_total=late_events_total,
        delivery_warnings_total=delivery_warnings,
        failed_checks_total=failed_checks,
    )
