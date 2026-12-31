"""Candidate DuckDB preparation, run-local dbt profile generation, and dbt subprocess runner."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import yaml

from travel_dwh.config import RuntimeSettings
from travel_dwh.contracts import FEED_NAMES, FeedContract, load_all_feed_contracts
from travel_dwh.ingest.admission import DispositionRecord
from travel_dwh.ingest.manifest import SealedBatch


@dataclass(frozen=True)
class ImpactRow:
    """Single impacted entity key or partition slice loaded into raw.raw_impact."""

    entity: str
    entity_key: str
    side: str  # OLD | NEW
    reasons_json: str


@dataclass(frozen=True)
class DbtInvocationResult:
    """Captured result and archived artifacts from one dbt subprocess invocation."""

    name: str
    command: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str
    evidence_dir: Path
    manifest_path: Path | None
    run_results_path: Path | None
    catalog_path: Path | None
    node_statuses: dict[str, str]
    skipped_nodes: tuple[str, ...]
    failed_nodes: tuple[str, ...]


def resolve_dbt_executable() -> Path:
    """Locate the bundled dbt CLI executable inside the active Python environment."""
    exe_name = "dbt.exe" if os.name == "nt" else "dbt"
    bin_dir = "Scripts" if os.name == "nt" else "bin"
    for candidate in (
        Path(sys.executable).parent / exe_name,
        Path(sys.prefix) / bin_dir / exe_name,
        Path(sys.executable).resolve().parent / exe_name,
    ):
        if candidate.is_file():
            return candidate
    found = shutil.which("dbt")
    if found:
        return Path(found).resolve()
    raise FileNotFoundError(
        f"Unable to locate bundled dbt executable next to '{sys.executable}'."
    )


def _configure_duckdb_conn(
    conn: duckdb.DuckDBPyConnection,
    settings: RuntimeSettings,
    spill_dir: Path,
) -> dict[str, Any]:
    spill_dir.mkdir(parents=True, exist_ok=True)
    escaped_spill = spill_dir.resolve().as_posix().replace("'", "''")
    conn.execute(f"SET threads TO {int(settings.duckdb_threads)}")
    conn.execute(f"SET memory_limit = '{settings.memory_limit}'")
    conn.execute(f"SET temp_directory = '{escaped_spill}'")
    conn.execute("SET TimeZone = 'UTC'")
    row = conn.execute(
        "SELECT current_setting('TimeZone'), current_setting('threads'), "
        "current_setting('memory_limit'), current_setting('temp_directory')"
    ).fetchone()
    assert row is not None
    return {
        "TimeZone": str(row[0]),
        "threads": int(row[1]),
        "memory_limit": str(row[2]),
        "temp_directory": str(row[3]),
    }


def _create_empty_raw_table(conn: duckdb.DuckDBPyConnection, contract: FeedContract) -> None:
    col_defs = [f'"{col.name}" VARCHAR' for col in contract.columns]
    col_defs.extend(
        [
            '"source_system" VARCHAR',
            '"batch_id" VARCHAR',
            '"source_file" VARCHAR',
            '"source_row_number" BIGINT',
            '"ingested_at_utc" TIMESTAMPTZ',
            '"received_at_utc" TIMESTAMPTZ',
            '"payload_hash" VARCHAR',
            '"parse_error" VARCHAR',
        ]
    )
    conn.execute(f'CREATE OR REPLACE TABLE raw."raw_{contract.feed}" ({", ".join(col_defs)})')


def _ensure_raw_table_exists(conn: duckdb.DuckDBPyConnection, contract: FeedContract) -> None:
    col_defs = [f'"{col.name}" VARCHAR' for col in contract.columns]
    col_defs.extend(
        [
            '"source_system" VARCHAR',
            '"batch_id" VARCHAR',
            '"source_file" VARCHAR',
            '"source_row_number" BIGINT',
            '"ingested_at_utc" TIMESTAMPTZ',
            '"received_at_utc" TIMESTAMPTZ',
            '"payload_hash" VARCHAR',
            '"parse_error" VARCHAR',
        ]
    )
    conn.execute(f'CREATE TABLE IF NOT EXISTS raw."raw_{contract.feed}" ({", ".join(col_defs)})')


def prepare_candidate_db(
    *,
    run_dir: Path,
    sealed_batches: Sequence[SealedBatch],
    dispositions: Sequence[DispositionRecord],
    settings: RuntimeSettings,
    parent_release_db: Path | None = None,
    append_batches_only: Sequence[SealedBatch] | None = None,
    impact_rows: Sequence[ImpactRow] = (),
) -> tuple[Path, dict[str, Any]]:
    """Create or copy a private candidate warehouse.duckdb, bind native raw relations, checkpoint, and close.

    Never attaches the parent database and never leaves an open writer handle on return.
    """
    candidate_dir = run_dir / "candidate"
    spill_dir = settings.spill_dir if settings.spill_dir is not None else (run_dir / "spill")
    candidate_dir.mkdir(parents=True, exist_ok=True)
    spill_dir.mkdir(parents=True, exist_ok=True)

    candidate_db = candidate_dir / "warehouse.duckdb"
    if candidate_db.exists():
        candidate_db.unlink()
    candidate_wal = candidate_dir / "warehouse.duckdb.wal"
    if candidate_wal.exists():
        candidate_wal.unlink()

    if parent_release_db is not None:
        parent_wal = Path(f"{parent_release_db}.wal")
        if parent_wal.exists():
            raise RuntimeError(
                f"Sealed parent release '{parent_release_db}' has an unexpected WAL file; refusing copy."
            )
        shutil.copyfile(parent_release_db, candidate_db)

    contracts = load_all_feed_contracts()
    conn = duckdb.connect(str(candidate_db))
    try:
        effective_settings = _configure_duckdb_conn(conn, settings, spill_dir)
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw")

        if parent_release_db is not None and append_batches_only is not None:
            # Incremental copy: append only newly sealed batch Parquet files into existing raw tables.
            batches_to_load = list(append_batches_only)
            for feed in FEED_NAMES:
                _ensure_raw_table_exists(conn, contracts[feed])
        else:
            batches_to_load = list(sealed_batches)
            for feed in FEED_NAMES:
                _create_empty_raw_table(conn, contracts[feed])

        for sealed in batches_to_load:
            for feed in FEED_NAMES:
                fm = sealed.feed_manifests[feed]
                raw_entries = sorted(
                    (e for e in fm["files"] if e["kind"] == "RAW"),
                    key=lambda e: e["path"],
                )
                for entry in raw_entries:
                    pq_path = (sealed.dataset_dir / entry["path"]).resolve().as_posix().replace("'", "''")
                    conn.execute(
                        f'INSERT INTO raw."raw_{feed}" SELECT * FROM read_parquet(\'{pq_path}\')'
                    )

        # Materialize raw.raw_dispositions (full deterministic disposition log across candidate batches).
        conn.execute(
            """
            CREATE OR REPLACE TABLE raw.raw_dispositions (
                batch_id VARCHAR,
                feed VARCHAR,
                source_file VARCHAR,
                source_row_number BIGINT,
                disposition VARCHAR,
                reason_code VARCHAR,
                winner_locator VARCHAR,
                payload_hash VARCHAR
            )
            """
        )
        if dispositions:
            if len(dispositions) <= 500:
                disp_tuples = [
                    (
                        d.batch_id,
                        d.feed,
                        d.source_file,
                        d.source_row_number,
                        d.disposition,
                        d.reason_code,
                        json.dumps(d.winner_locator, sort_keys=True) if d.winner_locator is not None else None,
                        d.payload_hash,
                    )
                    for d in dispositions
                ]
                conn.executemany(
                    "INSERT INTO raw.raw_dispositions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    disp_tuples,
                )
            else:
                import csv as _csv
                import uuid as _uuid

                null_tok = "__TDWH_NULL_SENTINEL_V1__"
                tmp_disp = candidate_dir / f".disp_{_uuid.uuid4().hex[:8]}.csv"
                try:
                    with tmp_disp.open("w", encoding="utf-8", newline="") as handle:
                        writer = _csv.writer(handle, lineterminator="\n")
                        writer.writerow(
                            [
                                "batch_id",
                                "feed",
                                "source_file",
                                "source_row_number",
                                "disposition",
                                "reason_code",
                                "winner_locator",
                                "payload_hash",
                            ]
                        )
                        for d in dispositions:
                            writer.writerow(
                                [
                                    d.batch_id,
                                    d.feed,
                                    d.source_file,
                                    str(d.source_row_number),
                                    d.disposition,
                                    null_tok if d.reason_code is None else d.reason_code,
                                    null_tok
                                    if d.winner_locator is None
                                    else json.dumps(d.winner_locator, sort_keys=True),
                                    null_tok if d.payload_hash is None else d.payload_hash,
                                ]
                            )
                    d_esc = tmp_disp.resolve().as_posix().replace("'", "''")
                    conn.execute(
                        f"INSERT INTO raw.raw_dispositions "
                        f"SELECT batch_id, feed, source_file, CAST(source_row_number AS BIGINT), "
                        f"disposition, reason_code, winner_locator, payload_hash "
                        f"FROM read_csv('{d_esc}', header=true, columns={{"
                        f"'batch_id':'VARCHAR','feed':'VARCHAR','source_file':'VARCHAR',"
                        f"'source_row_number':'VARCHAR','disposition':'VARCHAR','reason_code':'VARCHAR',"
                        f"'winner_locator':'VARCHAR','payload_hash':'VARCHAR'}}, "
                        f"nullstr='{null_tok}', quote='\"', escape='\"')"
                    )
                finally:
                    if tmp_disp.exists():
                        tmp_disp.unlink()

        # Materialize raw.raw_impact (empty for full builds; populated for incremental/backfill builds).
        conn.execute(
            """
            CREATE OR REPLACE TABLE raw.raw_impact (
                entity VARCHAR,
                entity_key VARCHAR,
                side VARCHAR,
                reasons VARCHAR
            )
            """
        )
        if impact_rows:
            if len(impact_rows) <= 500:
                conn.executemany(
                    "INSERT INTO raw.raw_impact VALUES (?, ?, ?, ?)",
                    [(r.entity, r.entity_key, r.side, r.reasons_json) for r in impact_rows],
                )
            else:
                import csv as _csv
                import uuid as _uuid

                tmp_imp = candidate_dir / f".imp_{_uuid.uuid4().hex[:8]}.csv"
                try:
                    with tmp_imp.open("w", encoding="utf-8", newline="") as handle:
                        writer = _csv.writer(handle, lineterminator="\n")
                        writer.writerow(["entity", "entity_key", "side", "reasons"])
                        for r in impact_rows:
                            writer.writerow([r.entity, r.entity_key, r.side, r.reasons_json])
                    i_esc = tmp_imp.resolve().as_posix().replace("'", "''")
                    conn.execute(
                        f"INSERT INTO raw.raw_impact "
                        f"SELECT entity, entity_key, side, reasons "
                        f"FROM read_csv('{i_esc}', header=true, columns={{"
                        f"'entity':'VARCHAR','entity_key':'VARCHAR','side':'VARCHAR','reasons':'VARCHAR'}}, "
                        f"quote='\"', escape='\"')"
                    )
                finally:
                    if tmp_imp.exists():
                        tmp_imp.unlink()

        conn.execute("CHECKPOINT")
    finally:
        conn.close()

    return candidate_db, effective_settings


def generate_run_profile(
    *,
    run_dir: Path,
    candidate_db: Path,
    settings: RuntimeSettings,
) -> Path:
    """Render an isolated run-local profiles.yml for dbt-duckdb with explicit UTC and resource limits."""
    profiles_dir = run_dir / "profiles"
    spill_dir = settings.spill_dir if settings.spill_dir is not None else (run_dir / "spill")
    profiles_dir.mkdir(parents=True, exist_ok=True)
    spill_dir.mkdir(parents=True, exist_ok=True)

    profile_doc = {
        "travel_dwh": {
            "target": "local",
            "outputs": {
                "local": {
                    "type": "duckdb",
                    "path": candidate_db.resolve().as_posix(),
                    "schema": "main",
                    "threads": int(settings.dbt_threads),
                    "settings": {
                        "threads": int(settings.duckdb_threads),
                        "memory_limit": settings.memory_limit,
                        "temp_directory": spill_dir.resolve().as_posix(),
                        "TimeZone": "UTC",
                    },
                }
            },
        }
    }
    profiles_path = profiles_dir / "profiles.yml"
    profiles_path.write_text(
        yaml.safe_dump(profile_doc, sort_keys=False),
        encoding="utf-8",
    )
    return profiles_path


def _parse_run_results(run_results_path: Path | None) -> tuple[dict[str, str], tuple[str, ...], tuple[str, ...]]:
    if run_results_path is None or not run_results_path.is_file():
        return {}, (), ()
    payload = json.loads(run_results_path.read_text(encoding="utf-8"))
    statuses: dict[str, str] = {}
    skipped: list[str] = []
    failed: list[str] = []
    for entry in payload.get("results", []):
        uid = str(entry.get("unique_id", ""))
        status = str(entry.get("status", ""))
        statuses[uid] = status
        if status == "skipped":
            skipped.append(uid)
        elif status in {"fail", "error"}:
            failed.append(uid)
    return statuses, tuple(sorted(skipped)), tuple(sorted(failed))


def invoke_dbt(
    *,
    subcommand: Sequence[str],
    invocation_name: str,
    run_dir: Path,
    profiles_dir: Path,
    settings: RuntimeSettings,
    dbt_vars: Mapping[str, Any] | None = None,
    select: str | None = None,
    full_refresh: bool = False,
) -> DbtInvocationResult:
    """Invoke bundled dbt via an explicit subprocess argument list and archive artifacts per invocation."""
    dbt_exe = resolve_dbt_executable()
    project_dir = (settings.repo_root / "warehouse").resolve()
    target_dir = (run_dir / "target" / invocation_name).resolve()
    log_dir = (run_dir / "logs" / invocation_name).resolve()
    evidence_dir = (run_dir / "evidence" / "dbt" / invocation_name).resolve()

    target_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)
    evidence_dir.mkdir(parents=True, exist_ok=True)

    cmd: list[str] = [
        str(dbt_exe),
        *subcommand,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir.resolve()),
        "--target-path",
        str(target_dir),
        "--log-path",
        str(log_dir),
        "--no-use-colors",
    ]
    if select:
        cmd.extend(["--select", select])
        if subcommand and subcommand[0] in {"build", "test"}:
            cmd.extend(["--indirect-selection", "cautious"])
    if full_refresh:
        cmd.append("--full-refresh")
    if dbt_vars is not None:
        cmd.extend(["--vars", json.dumps(dict(dbt_vars), sort_keys=True)])

    env = os.environ.copy()
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    env["DBT_VERSION_CHECK"] = "false"
    env["PYTHONUTF8"] = "1"

    proc = subprocess.run(
        cmd,
        cwd=str(settings.repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    # Preserve stdout/stderr and dbt artifacts into evidence_dir before any later invocation.
    (evidence_dir / "stdout.log").write_text(proc.stdout, encoding="utf-8")
    (evidence_dir / "stderr.log").write_text(proc.stderr, encoding="utf-8")

    archived_manifest: Path | None = None
    archived_results: Path | None = None
    archived_catalog: Path | None = None

    for fname in ("manifest.json", "run_results.json", "catalog.json"):
        src = target_dir / fname
        if src.is_file():
            dst = evidence_dir / fname
            shutil.copyfile(src, dst)
            if fname == "manifest.json":
                archived_manifest = dst
            elif fname == "run_results.json":
                archived_results = dst
            elif fname == "catalog.json":
                archived_catalog = dst

    statuses, skipped, failed = _parse_run_results(archived_results)

    return DbtInvocationResult(
        name=invocation_name,
        command=tuple(cmd),
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
        evidence_dir=evidence_dir,
        manifest_path=archived_manifest,
        run_results_path=archived_results,
        catalog_path=archived_catalog,
        node_statuses=statuses,
        skipped_nodes=skipped,
        failed_nodes=failed,
    )
