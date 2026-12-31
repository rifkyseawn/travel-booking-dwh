"""Quarantine persistence and exclusive single-count row disposition reconciliation (T17)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from travel_dwh.config import validate_safe_id
from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import SCHEMA_VERSION_V1
from travel_dwh.ingest.admission import (
    AdmissionIssue,
    AdmissionResult,
    DispositionRecord,
    FeedAdmissionAccounting,
)
from travel_dwh.ingest.freshness import FreshnessCheckResult
from travel_dwh.ingest.manifest import atomic_write_json


@dataclass(frozen=True)
class QuarantineArtifact:
    """Persisted quarantine evidence and reconciled exclusive dispositions for a run."""

    run_id: str
    evidence_rel_path: str
    evidence_abs_path: Path
    records: tuple[dict[str, Any], ...]
    reconciled_dispositions: tuple[DispositionRecord, ...]
    reconciled_accounting: dict[tuple[str, str], FeedAdmissionAccounting]


def reconcile_and_persist_quarantine(
    *,
    dataset_dir: Path,
    run_id: str,
    admission_result: AdmissionResult,
    additional_row_issues: Sequence[AdmissionIssue] = (),
    batch_level_failures: Sequence[FreshnessCheckResult] = (),
) -> QuarantineArtifact:
    """Apply extra row/batch violations without double-counting rows and persist quarantine evidence.

    Guarantees T17:
    - Each physical row (batch_id, feed, source_file, source_row_number) has at most one disposition.
    - A row failing multiple rules emits one quarantine record per distinct reason_code,
      but increments quarantined_rows ONCE (moving from ACCEPTED or REPLAY -> QUARANTINED once).
    """
    valid_run = validate_safe_id(run_id, label="run_id")
    evidence_rel = f"quarantine/{valid_run}/quarantine.json"
    evidence_abs = dataset_dir / evidence_rel

    all_row_issues: list[AdmissionIssue] = [
        *admission_result.issues,
        *additional_row_issues,
    ]

    # Map physical row key -> primary reason_code for rows newly quarantined by downstream checks.
    newly_quarantined_reason: dict[tuple[str, str, str, int], str] = {}
    for issue in additional_row_issues:
        if issue.source_file is not None and issue.source_row_number is not None:
            pkey = (issue.batch_id, issue.feed, issue.source_file, issue.source_row_number)
            newly_quarantined_reason.setdefault(pkey, issue.reason_code)

    # Reconcile dispositions exclusively: each physical key transitions to QUARANTINED at most once.
    reconciled_dispositions: list[DispositionRecord] = []
    counts: dict[tuple[str, str], list[int]] = {
        key: [0, 0, 0, 0] for key in admission_result.accounting
    }
    seen_physical_keys: set[tuple[str, str, str, int]] = set()

    for disp in admission_result.dispositions:
        pkey = (disp.batch_id, disp.feed, disp.source_file, disp.source_row_number)
        assert pkey not in seen_physical_keys, f"Duplicate physical disposition key {pkey}"
        seen_physical_keys.add(pkey)

        if disp.disposition != "QUARANTINED" and pkey in newly_quarantined_reason:
            updated = DispositionRecord(
                schema_version=disp.schema_version,
                batch_id=disp.batch_id,
                feed=disp.feed,
                source_file=disp.source_file,
                source_row_number=disp.source_row_number,
                disposition="QUARANTINED",
                reason_code=newly_quarantined_reason[pkey],
                winner_locator=None if disp.disposition == "ACCEPTED" else disp.winner_locator,
                payload_hash=disp.payload_hash,
                business_key_json=disp.business_key_json,
                received_at_utc=disp.received_at_utc,
            )
            # Remove quarantined winner from accepted winners_by_feed if it came from this row.
            if disp.disposition == "ACCEPTED" and disp.business_key_json is not None:
                winners = admission_result.winners_by_feed.get(disp.feed, {})
                existing_w = winners.get(disp.business_key_json)
                if (
                    existing_w is not None
                    and existing_w.locator.batch_id == disp.batch_id
                    and existing_w.locator.source_file == disp.source_file
                    and existing_w.locator.source_row_number == disp.source_row_number
                ):
                    del winners[disp.business_key_json]
        else:
            updated = disp

        reconciled_dispositions.append(updated)
        bucket = counts.setdefault((updated.batch_id, updated.feed), [0, 0, 0, 0])
        bucket[0] += 1  # physical
        if updated.disposition == "ACCEPTED":
            bucket[1] += 1
        elif updated.disposition == "REPLAY":
            bucket[2] += 1
        elif updated.disposition == "QUARANTINED":
            bucket[3] += 1
        else:
            raise ValueError(f"Unknown disposition '{updated.disposition}'")

    reconciled_accounting: dict[tuple[str, str], FeedAdmissionAccounting] = {}
    for (bid, feed), (phys, acc, rep, quar) in sorted(counts.items()):
        acct = FeedAdmissionAccounting(
            batch_id=bid,
            feed=feed,
            physical_rows=phys,
            accepted_unique=acc,
            replay_rows=rep,
            quarantined_rows=quar,
        )
        assert acct.balanced, f"Quarantine reconciliation broke T17 balance for {bid}/{feed}: {acct}"
        reconciled_accounting[(bid, feed)] = acct

    # Build deduplicated control_records.yml 'quarantine' entries keyed by (run_id, feed, batch_id, file, row, reason_code).
    seen_q_keys: set[tuple[str, str, str | None, int | None, str]] = set()
    q_records: list[dict[str, Any]] = []

    for issue in all_row_issues:
        q_key = (issue.feed, issue.batch_id, issue.source_file, issue.source_row_number, issue.reason_code)
        if q_key in seen_q_keys:
            continue
        seen_q_keys.add(q_key)
        rec = {
            "schema_version": SCHEMA_VERSION_V1,
            "run_id": valid_run,
            "feed": issue.feed,
            "batch_id": issue.batch_id,
            "reason_code": issue.reason_code,
            "evidence_path": evidence_rel,
            "source_file": issue.source_file,
            "source_row_number": issue.source_row_number,
            "business_key": issue.business_key,
            "observed": {"value": issue.observed, "message": issue.message},
            "expected": {"value": issue.expected, "check_id": issue.check_id},
        }
        errs = validate_control_record("quarantine", rec)
        assert errs == [], f"Invalid quarantine record: {errs}"
        q_records.append(rec)

    for fail in batch_level_failures:
        if fail.status != "FAIL":
            continue
        feed_label = fail.feed or "__batch__"
        reason = fail.reason_code or "FEED_MISSING"
        q_key = (feed_label, fail.batch_id, None, None, reason)
        if q_key in seen_q_keys:
            continue
        seen_q_keys.add(q_key)
        rec = {
            "schema_version": SCHEMA_VERSION_V1,
            "run_id": valid_run,
            "feed": feed_label,
            "batch_id": fail.batch_id,
            "reason_code": reason,
            "evidence_path": evidence_rel,
            "source_file": None,
            "source_row_number": None,
            "business_key": None,
            "observed": {"value": fail.observed, "message": fail.message},
            "expected": {"value": fail.expected, "check_id": fail.check_id},
        }
        errs = validate_control_record("quarantine", rec)
        assert errs == [], f"Invalid batch quarantine record: {errs}"
        q_records.append(rec)

    payload = {
        "schema_version": SCHEMA_VERSION_V1,
        "run_id": valid_run,
        "record_count": len(q_records),
        "accounting": {
            f"{bid}/{feed}": {
                "physical_rows": a.physical_rows,
                "accepted_unique": a.accepted_unique,
                "replay_rows": a.replay_rows,
                "quarantined_rows": a.quarantined_rows,
            }
            for (bid, feed), a in reconciled_accounting.items()
        },
        "records": q_records,
    }
    atomic_write_json(evidence_abs, payload)

    return QuarantineArtifact(
        run_id=valid_run,
        evidence_rel_path=evidence_rel,
        evidence_abs_path=evidence_abs,
        records=tuple(q_records),
        reconciled_dispositions=tuple(reconciled_dispositions),
        reconciled_accounting=reconciled_accounting,
    )
