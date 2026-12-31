"""Deterministic admission classification: winners, exact replays, and key conflicts (T02-T04, T17)."""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import duckdb

from travel_dwh.config import RuntimeSettings
from travel_dwh.contracts import (
    FEED_NAMES,
    FeedContract,
    load_all_feed_contracts,
    parse_row,
)
from travel_dwh.identity import SCHEMA_VERSION_V1, UTC
from travel_dwh.ingest.manifest import SealedBatch


@dataclass(frozen=True)
class PhysicalLocator:
    """Unique physical key for one source row within a sealed delivery."""

    batch_id: str
    feed: str
    source_file: str
    source_row_number: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "feed": self.feed,
            "source_file": self.source_file,
            "source_row_number": self.source_row_number,
        }


@dataclass(frozen=True)
class DispositionRecord:
    """Single row disposition adhering to config/contracts/v1/control_records.yml."""

    schema_version: int
    batch_id: str
    feed: str
    source_file: str
    source_row_number: int
    disposition: str  # ACCEPTED | REPLAY | QUARANTINED
    reason_code: str | None
    winner_locator: dict[str, Any] | None
    payload_hash: str | None
    business_key_json: str | None = None
    received_at_utc: dt.datetime | None = None

    def to_control_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "batch_id": self.batch_id,
            "feed": self.feed,
            "source_file": self.source_file,
            "source_row_number": self.source_row_number,
            "disposition": self.disposition,
            "reason_code": self.reason_code,
            "winner_locator": self.winner_locator,
            "payload_hash": self.payload_hash,
        }


@dataclass(frozen=True)
class WinnerRecord:
    """Accepted unique business row and its winning physical locator."""

    feed: str
    business_key_json: str
    payload_hash: str
    ordered_values: tuple[Any, ...]
    values: dict[str, Any]
    locator: PhysicalLocator
    received_at_utc: dt.datetime


@dataclass(frozen=True)
class FeedAdmissionAccounting:
    """Exclusive per-batch, per-feed row disposition counts (T17)."""

    batch_id: str
    feed: str
    physical_rows: int
    accepted_unique: int
    replay_rows: int
    quarantined_rows: int

    @property
    def balanced(self) -> bool:
        return self.physical_rows == (
            self.accepted_unique + self.replay_rows + self.quarantined_rows
        )


@dataclass(frozen=True)
class AdmissionIssue:
    """Quarantined row or admission failure with locator and stable reason code."""

    check_id: str
    reason_code: str
    batch_id: str
    feed: str
    source_file: str | None
    source_row_number: int | None
    business_key: str | None
    message: str
    observed: Any = None
    expected: Any = None


@dataclass
class AdmissionResult:
    """Complete deterministic admission classification over an ordered sequence of sealed batches."""

    batch_ids: tuple[str, ...]
    dispositions: list[DispositionRecord] = field(default_factory=list)
    accounting: dict[tuple[str, str], FeedAdmissionAccounting] = field(default_factory=dict)
    winners_by_feed: dict[str, dict[str, WinnerRecord]] = field(default_factory=dict)
    issues: list[AdmissionIssue] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return len(self.issues) == 0


def _read_raw_feed_rows(
    sealed_batch: SealedBatch,
    feed: str,
    contract: FeedContract,
    settings: RuntimeSettings,
) -> list[tuple[str, int, dt.datetime, list[str], str | None, str | None]]:
    """Read physical rows from listed RAW Parquet files in deterministic manifest-path then row-number order."""
    fm = sealed_batch.feed_manifests[feed]
    raw_entries = sorted(
        (e for e in fm["files"] if e["kind"] == "RAW"),
        key=lambda e: e["path"],
    )
    if not raw_entries:
        return []

    col_select = ", ".join(f'"{c.name}"' for c in contract.columns)
    sql = (
        f"SELECT source_file, source_row_number, received_at_utc, payload_hash, parse_error, {col_select} "
        f"FROM read_parquet(?) ORDER BY source_file ASC, source_row_number ASC"
    )

    result_rows: list[tuple[str, int, dt.datetime, list[str], str | None, str | None]] = []
    conn = duckdb.connect(":memory:")
    try:
        conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
        conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
        conn.execute("SET TimeZone = 'UTC'")
        for entry in raw_entries:
            pq_path = str(sealed_batch.dataset_dir / entry["path"])
            fetched = conn.execute(sql, [pq_path]).fetchall()
            for tup in fetched:
                src_file = str(tup[0])
                row_num = int(tup[1])
                rec_ts = tup[2]
                if isinstance(rec_ts, dt.datetime):
                    rec_ts = rec_ts.astimezone(UTC)
                stored_hash = tup[3]
                stored_err = tup[4]
                raw_cells = ["" if v is None else str(v) for v in tup[5:]]
                result_rows.append((src_file, row_num, rec_ts, raw_cells, stored_hash, stored_err))
    finally:
        conn.close()

    return result_rows


def classify_sealed_batches(
    sealed_batches: Sequence[SealedBatch],
    settings: RuntimeSettings,
) -> AdmissionResult:
    """Classify all physical rows across ordered sealed batches into ACCEPTED, REPLAY, or QUARANTINED.

    Rules (docs/test-matrix.md):
    1. Exclude unparseable or missing-key rows first -> QUARANTINED (T01 SCHEMA_INVALID).
    2. Group remaining incoming rows by canonical business_key_json.
    3. If incoming group has >1 distinct payload (digest or tuple) -> quarantine ENTIRE group (T04 KEY_CONFLICT).
    4. If incoming group conflicts with a previously accepted winner -> keep history untouched,
       quarantine ENTIRE incoming group (T04 KEY_CONFLICT).
    5. If incoming group matches a previously accepted winner -> all rows REPLAY pointing to prior winner.
    6. Otherwise first row by (source_file, source_row_number) is ACCEPTED; remaining rows are REPLAY.
    """
    contracts = load_all_feed_contracts()
    result = AdmissionResult(
        batch_ids=tuple(b.batch_id for b in sealed_batches),
        winners_by_feed={feed: {} for feed in FEED_NAMES},
    )

    for sealed in sealed_batches:
        batch_id = sealed.batch_id
        for feed in FEED_NAMES:
            contract = contracts[feed]
            expected_rows = int(sealed.feed_manifests[feed]["rows"])
            raw_rows = _read_raw_feed_rows(sealed, feed, contract, settings)

            if len(raw_rows) != expected_rows:
                result.issues.append(
                    AdmissionIssue(
                        check_id="T17",
                        reason_code="ROW_IMBALANCE",
                        batch_id=batch_id,
                        feed=feed,
                        source_file=None,
                        source_row_number=None,
                        business_key=None,
                        message=(
                            f"RAW Parquet row count ({len(raw_rows)}) != manifest rows ({expected_rows}) "
                            f"for {batch_id}/{feed}"
                        ),
                        observed=len(raw_rows),
                        expected=expected_rows,
                    )
                )

            incoming_groups: dict[str, list[tuple[PhysicalLocator, dt.datetime, str, tuple[Any, ...], dict[str, Any]]]] = defaultdict(list)
            batch_dispositions: list[DispositionRecord] = []
            accepted_count = 0
            replay_count = 0
            quarantined_count = 0

            for src_file, row_num, rec_ts, raw_cells, stored_hash, stored_err in raw_rows:
                locator = PhysicalLocator(
                    batch_id=batch_id,
                    feed=feed,
                    source_file=src_file,
                    source_row_number=row_num,
                )
                parsed = parse_row(
                    contract, raw_cells, source_file=src_file, source_row_number=row_num
                )
                if not parsed.ok or stored_err is not None or parsed.values is None or parsed.payload_hash is None or parsed.business_key_json is None:
                    quarantined_count += 1
                    err_msg = parsed.parse_error or stored_err or "Missing required key or parse error"
                    batch_dispositions.append(
                        DispositionRecord(
                            schema_version=SCHEMA_VERSION_V1,
                            batch_id=batch_id,
                            feed=feed,
                            source_file=src_file,
                            source_row_number=row_num,
                            disposition="QUARANTINED",
                            reason_code="SCHEMA_INVALID",
                            winner_locator=None,
                            payload_hash=None,
                            business_key_json=None,
                            received_at_utc=rec_ts,
                        )
                    )
                    result.issues.append(
                        AdmissionIssue(
                            check_id="T01",
                            reason_code="SCHEMA_INVALID",
                            batch_id=batch_id,
                            feed=feed,
                            source_file=src_file,
                            source_row_number=row_num,
                            business_key=None,
                            message=err_msg,
                            observed=raw_cells,
                            expected=list(contract.column_names),
                        )
                    )
                    continue

                # Verify landed payload_hash matches recomputed hash.
                if stored_hash is not None and stored_hash != parsed.payload_hash:
                    quarantined_count += 1
                    batch_dispositions.append(
                        DispositionRecord(
                            schema_version=SCHEMA_VERSION_V1,
                            batch_id=batch_id,
                            feed=feed,
                            source_file=src_file,
                            source_row_number=row_num,
                            disposition="QUARANTINED",
                            reason_code="SCHEMA_INVALID",
                            winner_locator=None,
                            payload_hash=None,
                            business_key_json=parsed.business_key_json,
                            received_at_utc=rec_ts,
                        )
                    )
                    result.issues.append(
                        AdmissionIssue(
                            check_id="T01",
                            reason_code="SCHEMA_INVALID",
                            batch_id=batch_id,
                            feed=feed,
                            source_file=src_file,
                            source_row_number=row_num,
                            business_key=parsed.business_key_json,
                            message=(
                                f"Landed payload_hash mismatch at {src_file}:{row_num}: "
                                f"stored {stored_hash} vs recomputed {parsed.payload_hash}"
                            ),
                            observed=stored_hash,
                            expected=parsed.payload_hash,
                        )
                    )
                    continue

                ordered_vals = tuple(parsed.values[col.name] for col in contract.columns)
                incoming_groups[parsed.business_key_json].append(
                    (locator, rec_ts, parsed.payload_hash, ordered_vals, parsed.values)
                )

            prior_winners = result.winners_by_feed[feed]

            for bkey_json in sorted(incoming_groups.keys()):
                group = sorted(
                    incoming_groups[bkey_json],
                    key=lambda item: (item[0].source_file, item[0].source_row_number),
                )
                distinct_payloads = {(item[2], item[3]) for item in group}
                prior = prior_winners.get(bkey_json)

                if len(distinct_payloads) > 1:
                    # Conflicting payloads within the same incoming batch -> quarantine entire group.
                    prior_loc_dict = prior.locator.to_dict() if prior is not None else None
                    for loc, rec_ts, p_hash, _, _ in group:
                        quarantined_count += 1
                        batch_dispositions.append(
                            DispositionRecord(
                                schema_version=SCHEMA_VERSION_V1,
                                batch_id=batch_id,
                                feed=feed,
                                source_file=loc.source_file,
                                source_row_number=loc.source_row_number,
                                disposition="QUARANTINED",
                                reason_code="KEY_CONFLICT",
                                winner_locator=prior_loc_dict,
                                payload_hash=p_hash,
                                business_key_json=bkey_json,
                                received_at_utc=rec_ts,
                            )
                        )
                        result.issues.append(
                            AdmissionIssue(
                                check_id="T04",
                                reason_code="KEY_CONFLICT",
                                batch_id=batch_id,
                                feed=feed,
                                source_file=loc.source_file,
                                source_row_number=loc.source_row_number,
                                business_key=bkey_json,
                                message=(
                                    f"Conflicting payloads within incoming batch '{batch_id}' "
                                    f"for {feed} key {bkey_json}; entire group quarantined."
                                ),
                                observed=p_hash,
                                expected="single consistent payload per business key",
                            )
                        )
                    continue

                only_hash, only_tuple = next(iter(distinct_payloads))

                if prior is not None:
                    if prior.payload_hash == only_hash and prior.ordered_values == only_tuple:
                        # Exact replay of previously accepted winner.
                        prior_loc_dict = prior.locator.to_dict()
                        for loc, rec_ts, p_hash, _, _ in group:
                            replay_count += 1
                            batch_dispositions.append(
                                DispositionRecord(
                                    schema_version=SCHEMA_VERSION_V1,
                                    batch_id=batch_id,
                                    feed=feed,
                                    source_file=loc.source_file,
                                    source_row_number=loc.source_row_number,
                                    disposition="REPLAY",
                                    reason_code=None,
                                    winner_locator=prior_loc_dict,
                                    payload_hash=p_hash,
                                    business_key_json=bkey_json,
                                    received_at_utc=rec_ts,
                                )
                            )
                    else:
                        # Conflict with previously accepted winner -> preserve prior, quarantine incoming.
                        prior_loc_dict = prior.locator.to_dict()
                        for loc, rec_ts, p_hash, _, _ in group:
                            quarantined_count += 1
                            batch_dispositions.append(
                                DispositionRecord(
                                    schema_version=SCHEMA_VERSION_V1,
                                    batch_id=batch_id,
                                    feed=feed,
                                    source_file=loc.source_file,
                                    source_row_number=loc.source_row_number,
                                    disposition="QUARANTINED",
                                    reason_code="KEY_CONFLICT",
                                    winner_locator=prior_loc_dict,
                                    payload_hash=p_hash,
                                    business_key_json=bkey_json,
                                    received_at_utc=rec_ts,
                                )
                            )
                            result.issues.append(
                                AdmissionIssue(
                                    check_id="T04",
                                    reason_code="KEY_CONFLICT",
                                    batch_id=batch_id,
                                    feed=feed,
                                    source_file=loc.source_file,
                                    source_row_number=loc.source_row_number,
                                    business_key=bkey_json,
                                    message=(
                                        f"Incoming {feed} key {bkey_json} in batch '{batch_id}' conflicts with "
                                        f"accepted winner at {prior.locator.batch_id}/{prior.locator.source_file}:{prior.locator.source_row_number}."
                                    ),
                                    observed=p_hash,
                                    expected=prior.payload_hash,
                                )
                            )
                else:
                    # First appearance: earliest (source_file, source_row_number) wins; duplicates are REPLAY.
                    win_loc, win_ts, win_hash, win_tuple, win_values = group[0]
                    win_loc_dict = win_loc.to_dict()
                    prior_winners[bkey_json] = WinnerRecord(
                        feed=feed,
                        business_key_json=bkey_json,
                        payload_hash=win_hash,
                        ordered_values=win_tuple,
                        values=win_values,
                        locator=win_loc,
                        received_at_utc=win_ts,
                    )
                    accepted_count += 1
                    batch_dispositions.append(
                        DispositionRecord(
                            schema_version=SCHEMA_VERSION_V1,
                            batch_id=batch_id,
                            feed=feed,
                            source_file=win_loc.source_file,
                            source_row_number=win_loc.source_row_number,
                            disposition="ACCEPTED",
                            reason_code=None,
                            winner_locator=win_loc_dict,
                            payload_hash=win_hash,
                            business_key_json=bkey_json,
                            received_at_utc=win_ts,
                        )
                    )
                    for dup_loc, dup_ts, dup_hash, _, _ in group[1:]:
                        replay_count += 1
                        batch_dispositions.append(
                            DispositionRecord(
                                schema_version=SCHEMA_VERSION_V1,
                                batch_id=batch_id,
                                feed=feed,
                                source_file=dup_loc.source_file,
                                source_row_number=dup_loc.source_row_number,
                                disposition="REPLAY",
                                reason_code=None,
                                winner_locator=win_loc_dict,
                                payload_hash=dup_hash,
                                business_key_json=bkey_json,
                                received_at_utc=dup_ts,
                            )
                        )

            batch_dispositions.sort(key=lambda d: (d.source_file, d.source_row_number))
            result.dispositions.extend(batch_dispositions)

            acct = FeedAdmissionAccounting(
                batch_id=batch_id,
                feed=feed,
                physical_rows=len(raw_rows),
                accepted_unique=accepted_count,
                replay_rows=replay_count,
                quarantined_rows=quarantined_count,
            )
            assert acct.balanced, f"Internal row accounting imbalance for {batch_id}/{feed}: {acct}"
            result.accounting[(batch_id, feed)] = acct

    return result
