"""BTS Reporting Carrier flight parser, flight-only preflight (T01/T04/T14/T25), and BTS-linked runner."""

from __future__ import annotations

import calendar
import csv
import datetime as dt
import hashlib
import io
import json
import re
import zipfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from travel_dwh.batch.retry import execute_sealed_batch
from travel_dwh.batch.runner import SYNTHETIC_CUTOFF_MAP, MultiStepRunResult, _summarize_step
from travel_dwh.config import (
    EXIT_CONTRACT_OR_BUSINESS,
    EXIT_EXECUTION_OR_INTEGRITY,
    EXIT_OK,
    EXIT_USAGE_OR_CONFIG,
    ConfigError,
    RuntimeSettings,
    load_yaml_strict,
    resolve_repo_root,
    validate_dataset_id,
)
from travel_dwh.contracts import validate_control_record
from travel_dwh.identity import (
    bts_flight_id,
    sha256_canonical,
    sha256_file,
)
from travel_dwh.ingest.landing import seal_batch_delivery
from travel_dwh.ingest.manifest import build_identity_document, read_dataset_identity
from travel_dwh.publish.pointer import resolve_active_release
from travel_dwh.report.export import rebuild_dataset_report
from travel_dwh.report.render import render_candidate_dashboard
from travel_dwh.sources.synthetic import (
    GENERATOR_VERSION,
    FlightSpec,
    bts_route_base_fare,
    generate_commercial_deliveries,
    load_staged_delivery_bundle,
    resolve_sim_parameters,
)

ZIP_MAGIC = b"PK\x03\x04"
AIRPORT_RE = re.compile(r"^[A-Z]{3}$")
AIRLINE_RE = re.compile(r"^[A-Z0-9][A-Z0-9_-]{0,15}$")
DIGITS_RE = re.compile(r"^\d+$")
HHMM_INPUT_RE = re.compile(r"^\d{1,4}$")


class BtsPreflightError(ValueError):
    """Raised when a BTS archive or CSV fails provenance, schema, conflict, flag, or calendar validation."""

    def __init__(
        self,
        check_id: str,
        reason_code: str,
        message: str,
        *,
        locator: str | None = None,
    ) -> None:
        self.check_id = check_id
        self.reason_code = reason_code
        self.locator = locator
        super().__init__(f"[{check_id}/{reason_code}] {message}")


@dataclass(frozen=True)
class ZipMemberInspection:
    """Verified metadata for one member inside a BTS ZIP archive."""

    name: str
    compressed_bytes: int
    expanded_bytes: int
    crc32: str
    sha256: str
    kind: str  # DATA_CSV | README


@dataclass
class BtsPreflightResult:
    """Complete flight-only preflight audit over a BTS ZIP or standalone CSV."""

    input_path: Path
    variant: str  # PREZIP | SELECTOR | FIXTURE
    period: str
    file_sha256: str
    file_bytes: int
    members: list[ZipMemberInspection]
    original_headers: list[str]
    normalized_map: dict[str, int]
    header_hash: str
    has_trailing_empty_header: bool
    input_rows: int
    unique_flights: int
    replay_rows: int
    cancelled_count: int
    diverted_count: int
    eligible_count: int
    delayed_count: int
    unknown_delay_count: int
    observed_days: tuple[str, ...]
    flights: list[FlightSpec] = field(default_factory=list)


def load_bts_headers_config(repo_root: Path | None = None) -> dict[str, Any]:
    """Load and validate config/bts_headers.yml."""
    root = repo_root if repo_root is not None else resolve_repo_root()
    cfg_path = root / "config" / "bts_headers.yml"
    raw = load_yaml_strict(cfg_path)
    if raw.get("schema_version") != 1:
        raise ConfigError(f"Unsupported bts_headers.yml schema_version in '{cfg_path}'.")
    return raw


def normalize_bts_header_name(cell: str) -> str:
    """Normalize header case, surrounding whitespace, and underscores for alias matching per docs/sources.md."""
    cleaned = cell.lstrip("\ufeff").strip().lower()
    return cleaned.replace("_", "").replace(" ", "")


def parse_bts_header_row(
    raw_headers: Sequence[str],
    *,
    headers_cfg: Mapping[str, Any],
) -> tuple[list[str], dict[str, int], str, bool]:
    """Validate BTS CSV header row, detect alias collisions and unexpected empty headers."""
    if not raw_headers:
        raise BtsPreflightError("T01.bts_provenance", "SCHEMA_INVALID", "BTS CSV header row is empty.")

    cleaned_headers = [
        (h[1:] if i == 0 and h.startswith("\ufeff") else h) for i, h in enumerate(raw_headers)
    ]

    # Map every normalized alias to its canonical required source field name.
    alias_to_canonical: dict[str, str] = {}
    required_canonicals: list[str] = []
    for entry in headers_cfg["required_fields"]:
        canonical = str(entry["canonical_source"])
        required_canonicals.append(canonical)
        for alias in entry["normalized_aliases"]:
            alias_to_canonical[str(alias)] = canonical

    has_trailing_empty = False
    normalized_map: dict[str, int] = {}
    seen_header_norm: dict[str, int] = {}

    for idx, cell in enumerate(cleaned_headers):
        stripped = cell.strip()
        if stripped == "":
            if idx == len(cleaned_headers) - 1:
                has_trailing_empty = True
                continue
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                f"Unexpected non-trailing empty header column at index {idx}.",
            )
        norm = normalize_bts_header_name(cell)
        if norm in alias_to_canonical:
            canon = alias_to_canonical[norm]
            if canon in normalized_map:
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Alias collision for required BTS header '{canon}' at columns "
                    f"{normalized_map[canon]} and {idx} ({cell!r}).",
                )
            normalized_map[canon] = idx
        elif norm in seen_header_norm:
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                f"Duplicate normalized column header '{cell}' at columns {seen_header_norm[norm]} and {idx}.",
            )
        seen_header_norm[norm] = idx

    missing = [c for c in required_canonicals if c not in normalized_map]
    if missing:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Missing required BTS header column(s): {', '.join(missing)}.",
        )

    header_hash = sha256_canonical(cleaned_headers, allow_float=False)
    return cleaned_headers, normalized_map, header_hash, has_trailing_empty


def _parse_bts_date(raw: str, expected_year: int, expected_month: int, row_num: int) -> dt.date:
    text = raw.strip()
    try:
        if len(text) == 8 and DIGITS_RE.match(text):
            parsed = dt.date(int(text[0:4]), int(text[4:6]), int(text[6:8]))
        else:
            parsed = dt.date.fromisoformat(text)
    except ValueError as exc:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Malformed BTS FlightDate {raw!r} at row {row_num}.",
            locator=f"row:{row_num}",
        ) from exc

    if parsed.year != expected_year or parsed.month != expected_month:
        raise BtsPreflightError(
            "T25.period",
            "SCHEMA_INVALID",
            f"Out-of-month FlightDate {parsed.isoformat()} (expected {expected_year:04d}-{expected_month:02d}) at row {row_num}.",
            locator=f"row:{row_num}",
        )
    return parsed


def _parse_bts_hhmm(raw: str, row_num: int) -> str:
    text = raw.strip()
    if not HHMM_INPUT_RE.match(text):
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Malformed BTS CRSDepTime {raw!r} at row {row_num}.",
            locator=f"row:{row_num}",
        )
    padded = text.zfill(4)
    if padded == "2400":
        return "2400"
    hh = int(padded[0:2])
    mm = int(padded[2:4])
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Out-of-range BTS CRSDepTime {raw!r} -> {padded!r} at row {row_num}.",
            locator=f"row:{row_num}",
        )
    return padded


def _parse_exact_decimal_int(raw: str, field_name: str, row_num: int) -> int:
    text = raw.strip()
    if not text:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Missing required numeric field {field_name} at row {row_num}.",
            locator=f"row:{row_num}",
        )
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Non-numeric BTS value {raw!r} for {field_name} at row {row_num}.",
            locator=f"row:{row_num}",
        ) from exc
    if not dec.is_finite() or dec != dec.to_integral_value():
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Fractional or non-finite BTS value {raw!r} for {field_name} at row {row_num}.",
            locator=f"row:{row_num}",
        )
    return int(dec)


def _parse_bts_binary_flag(raw: str, field_name: str, row_num: int, *, nullable: bool = False) -> bool | None:
    text = raw.strip()
    if text == "":
        if nullable:
            return None
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Missing required indicator {field_name} at row {row_num}.",
            locator=f"row:{row_num}",
        )
    val = _parse_exact_decimal_int(text, field_name, row_num)
    if val not in (0, 1):
        raise BtsPreflightError(
            "T14.flight_population",
            "FLIGHT_INVALID",
            f"Invalid binary indicator {raw!r} for {field_name} at row {row_num} (expected 0 or 1).",
            locator=f"row:{row_num}",
        )
    return val == 1


def _parse_bts_signed_delay(raw: str, row_num: int) -> int | None:
    text = raw.strip()
    if text == "":
        return None
    return _parse_exact_decimal_int(text, "ArrDelay", row_num)


def _validate_zip_member_name(name: str) -> None:
    if not name or name.startswith("/") or name.startswith("\\") or ".." in Path(name).parts:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Unsafe ZIP member path rejected: {name!r}.",
        )
    if ":" in name or "\\" in name:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Unsafe ZIP member name with drive or backslash rejected: {name!r}.",
        )


def _iter_csv_rows_from_stream(
    raw_stream: io.BufferedIOBase,
    *,
    max_expanded_bytes: int,
) -> tuple[str, int, Iterable[list[str]]]:
    """Read raw bytes incrementally via wrapper to enforce expanded byte cap & compute SHA-256."""
    # We expose a streaming byte-counting wrapper around raw_stream so csv.reader never loads full file in RAM.
    hasher = hashlib.sha256()
    state = {"bytes_read": 0}

    class _MeteredStream(io.RawIOBase):
        def readable(self) -> bool:
            return True

        def readinto(self, b: bytearray) -> int:
            chunk = raw_stream.read(len(b))
            if not chunk:
                return 0
            n = len(chunk)
            state["bytes_read"] += n
            if state["bytes_read"] > max_expanded_bytes:
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Expanded CSV member exceeds safety limit ({max_expanded_bytes} bytes).",
                )
            hasher.update(chunk)
            b[:n] = chunk
            return n

    text_wrapper = io.TextIOWrapper(_MeteredStream(), encoding="utf-8", errors="strict", newline="")

    def _gen() -> Iterable[list[str]]:
        try:
            reader = csv.reader(text_wrapper)
            yield from reader
        except UnicodeDecodeError as exc:
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                f"BTS CSV stream is not valid UTF-8: {exc}",
            ) from exc
        except zipfile.BadZipFile as exc:
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                f"Corrupt ZIP CRC or stream failure: {exc}",
            ) from exc
        finally:
            text_wrapper.detach()

    return hasher, state, _gen()  # type: ignore[return-value]


def preflight_bts_file(
    *,
    input_path: Path,
    period: str = "2025-01",
    variant: str = "PREZIP",
    seed: int = 42,
    repo_root: Path | None = None,
    expected_days_override: Sequence[str] | None = None,
) -> BtsPreflightResult:
    """Execute strict flight-only preflight over a BTS ZIP archive or standalone CSV.

    Validates archive caps, safe members, CRC32 to EOF, header normalization & alias collisions,
    trailing empty column cleanliness, exact decimal flags/delays, full-tuple + full-payload T04
    leg identity, and calendar coverage (all 31 days in production; override allowed in tests only).
    """
    cfg = load_bts_headers_config(repo_root)
    if period not in cfg["supported_periods"]:
        raise BtsPreflightError(
            "T25.period",
            "SCHEMA_INVALID",
            f"Unsupported BTS period {period!r}; supported: {cfg['supported_periods']}.",
        )
    year_int, month_int = (int(p) for p in period.split("-", 1))
    _, days_in_month = calendar.monthrange(year_int, month_int)
    expected_days = (
        {str(d) for d in expected_days_override}
        if expected_days_override is not None
        else {f"{year_int:04d}-{month_int:02d}-{d:02d}" for d in range(1, days_in_month + 1)}
    )

    resolved = input_path.resolve()
    if not resolved.is_file():
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"BTS input file not found: '{input_path}'.",
        )

    limits = cfg["archive_limits"]
    max_comp = int(limits["max_compressed_bytes"])
    max_exp = int(limits["max_expanded_bytes"])
    max_ratio = int(limits["max_expansion_ratio"])

    file_bytes = resolved.stat().st_size
    if file_bytes == 0:
        raise BtsPreflightError("T01.bts_provenance", "SCHEMA_INVALID", "BTS input file is empty.")

    # Detect HTML error pages masquerading as ZIP or CSV!
    with resolved.open("rb") as probe_h:
        head = probe_h.read(512)
    head_lower = head.lstrip().lower()
    if head_lower.startswith(b"<!doctype html") or head_lower.startswith(b"<html"):
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            "BTS input begins with HTML markup instead of a ZIP archive or CSV data.",
        )

    is_zip = resolved.suffix.lower() == ".zip" or head.startswith(ZIP_MAGIC)
    if is_zip and not head.startswith(ZIP_MAGIC):
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            "File with .zip extension does not begin with ZIP magic bytes.",
        )
    if is_zip and file_bytes > max_comp:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Compressed ZIP size ({file_bytes} bytes) exceeds 100 MiB cap ({max_comp} bytes).",
        )
    if not is_zip and file_bytes > max_exp:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Standalone CSV size ({file_bytes} bytes) exceeds 512 MiB cap ({max_exp} bytes).",
        )

    file_sha = sha256_file(resolved)
    members_meta: list[ZipMemberInspection] = []

    def _consume_csv_rows(
        row_iter: Iterable[list[str]],
    ) -> tuple[
        list[str],
        dict[str, int],
        str,
        bool,
        int,
        int,
        int,
        int,
        int,
        int,
        int,
        set[str],
        list[FlightSpec],
    ]:
        iterator = iter(row_iter)
        try:
            raw_hdr = next(iterator)
        except StopIteration as exc:
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                "BTS CSV has no header row.",
            ) from exc

        cleaned_headers, norm_map, hdr_hash, has_trailing_empty = parse_bts_header_row(
            raw_hdr, headers_cfg=cfg
        )
        expected_col_count = len(cleaned_headers)
        trailing_idx = expected_col_count - 1 if has_trailing_empty else -1

        idx_date = norm_map["FlightDate"]
        idx_airline = norm_map["Reporting_Airline"]
        idx_fno = norm_map["Flight_Number_Reporting_Airline"]
        idx_orig = norm_map["Origin"]
        idx_dest = norm_map["Dest"]
        idx_dep = norm_map["CRSDepTime"]
        idx_can = norm_map["Cancelled"]
        idx_div = norm_map["Diverted"]
        idx_delay = norm_map["ArrDelay"]
        idx_del15 = norm_map["ArrDel15"]

        # T04.leg_identity tracking: flight_id -> (leg_tuple, raw_row_hash, row_num)
        seen_legs: dict[str, tuple[tuple[str, ...], str, int]] = {}
        flights_by_id: dict[str, FlightSpec] = {}
        observed_days_set: set[str] = set()
        input_rows = 0
        replay_rows = 0
        cancelled_cnt = 0
        diverted_cnt = 0
        eligible_cnt = 0
        delayed_cnt = 0
        unknown_cnt = 0
        fare_cache: dict[tuple[str, str], tuple[int, int]] = {}

        for row_num, raw_row in enumerate(iterator, start=1):
            if not raw_row:
                continue
            input_rows += 1
            if len(raw_row) != expected_col_count:
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Row {row_num} has {len(raw_row)} columns; expected {expected_col_count}.",
                    locator=f"row:{row_num}",
                )
            if has_trailing_empty and raw_row[trailing_idx].strip() != "":
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Trailing unnamed column is non-empty ({raw_row[trailing_idx]!r}) at row {row_num}.",
                    locator=f"row:{row_num}",
                )

            f_date = _parse_bts_date(raw_row[idx_date], year_int, month_int, row_num)
            airline = raw_row[idx_airline].strip().upper()
            if not AIRLINE_RE.match(airline):
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Invalid Reporting_Airline {raw_row[idx_airline]!r} at row {row_num}.",
                    locator=f"row:{row_num}",
                )
            flight_no = raw_row[idx_fno].strip()
            if not DIGITS_RE.match(flight_no):
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Non-digit Flight_Number_Reporting_Airline {raw_row[idx_fno]!r} at row {row_num}.",
                    locator=f"row:{row_num}",
                )
            origin = raw_row[idx_orig].strip().upper()
            destination = raw_row[idx_dest].strip().upper()
            if not AIRPORT_RE.match(origin) or not AIRPORT_RE.match(destination):
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Invalid airport code(s) origin={origin!r} dest={destination!r} at row {row_num}.",
                    locator=f"row:{row_num}",
                )
            dep_hhmm = _parse_bts_hhmm(raw_row[idx_dep], row_num)
            cancelled = bool(_parse_bts_binary_flag(raw_row[idx_can], "Cancelled", row_num, nullable=False))
            diverted = bool(_parse_bts_binary_flag(raw_row[idx_div], "Diverted", row_num, nullable=False))
            arr_delay = _parse_bts_signed_delay(raw_row[idx_delay], row_num)
            arr_del15 = _parse_bts_binary_flag(raw_row[idx_del15], "ArrDel15", row_num, nullable=True)

            # T14 flight flag consistency checks
            if cancelled and diverted:
                raise BtsPreflightError(
                    "T14.flight_population",
                    "FLIGHT_INVALID",
                    f"Flight row {row_num} cannot be both cancelled and diverted.",
                    locator=f"row:{row_num}",
                )
            if arr_delay is None and arr_del15 is not None:
                raise BtsPreflightError(
                    "T14.flight_population",
                    "FLIGHT_INVALID",
                    f"Flight row {row_num} has ArrDel15={arr_del15} with missing ArrDelay.",
                    locator=f"row:{row_num}",
                )
            if arr_delay is not None and arr_del15 is not None:
                expected_del15 = arr_delay >= 15
                if arr_del15 != expected_del15:
                    raise BtsPreflightError(
                        "T14.flight_population",
                        "FLIGHT_INVALID",
                        f"Flight row {row_num} inconsistent ArrDel15={arr_del15} for ArrDelay={arr_delay}.",
                        locator=f"row:{row_num}",
                    )
            if not cancelled and not diverted and arr_delay is not None and arr_del15 is None:
                raise BtsPreflightError(
                    "T14.flight_population",
                    "FLIGHT_INVALID",
                    f"Eligible flight row {row_num} with ArrDelay={arr_delay} missing ArrDel15.",
                    locator=f"row:{row_num}",
                )

            leg_tuple = (
                f_date.isoformat(),
                airline,
                flight_no,
                origin,
                destination,
                dep_hhmm,
            )
            fid = bts_flight_id(f_date, airline, flight_no, origin, destination, dep_hhmm)
            # Hash the FULL raw row (including extra unused columns!) so omitted-field conflicts fail T04!
            full_raw_hash = hashlib.sha256("\x1f".join(raw_row).encode("utf-8")).hexdigest()

            if fid in seen_legs:
                prev_tuple, prev_raw_hash, prev_row_num = seen_legs[fid]
                if prev_tuple != leg_tuple:
                    raise BtsPreflightError(
                        "T04.leg_identity",
                        "KEY_CONFLICT",
                        f"Digest collision between distinct leg tuples {prev_tuple} (row {prev_row_num}) and {leg_tuple} (row {row_num}).",
                        locator=f"row:{row_num}",
                    )
                if prev_raw_hash == full_raw_hash:
                    replay_rows += 1
                    continue
                raise BtsPreflightError(
                    "T04.leg_identity",
                    "KEY_CONFLICT",
                    f"Conflicting duplicate BTS leg {leg_tuple} at row {row_num} vs row {prev_row_num} (business or extra fields differ).",
                    locator=f"row:{row_num}",
                )

            seen_legs[fid] = (leg_tuple, full_raw_hash, row_num)
            observed_days_set.add(f_date.isoformat())

            route_key = (origin, destination)
            if route_key not in fare_cache:
                fare_cache[route_key] = bts_route_base_fare(seed, origin, destination)
            base_cents, demand_weight = fare_cache[route_key]

            spec = FlightSpec(
                flight_id=fid,
                flight_date_local=f_date,
                airline_code=airline,
                flight_no=flight_no,
                origin=origin,
                destination=destination,
                scheduled_dep_hhmm=dep_hhmm,
                cancelled=cancelled,
                diverted=diverted,
                arr_delay_min=arr_delay,
                arr_del15=arr_del15,
                base_cents=base_cents,
                route_demand_weight=demand_weight,
            )
            flights_by_id[fid] = spec
            if cancelled:
                cancelled_cnt += 1
            elif diverted:
                diverted_cnt += 1
            elif arr_delay is None:
                unknown_cnt += 1
            else:
                eligible_cnt += 1
                if arr_delay >= 15:
                    delayed_cnt += 1

        if input_rows == 0:
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                "BTS CSV contains zero data rows.",
            )

        missing_days = sorted(expected_days - observed_days_set)
        if missing_days:
            raise BtsPreflightError(
                "T25.period",
                "FEED_MISSING",
                f"BTS period {period} is missing {len(missing_days)} calendar day(s): {missing_days[:5]}.",
            )

        sorted_flights = [flights_by_id[k] for k in sorted(flights_by_id.keys())]
        return (
            cleaned_headers,
            norm_map,
            hdr_hash,
            has_trailing_empty,
            input_rows,
            replay_rows,
            cancelled_cnt,
            diverted_cnt,
            eligible_cnt,
            delayed_cnt,
            unknown_cnt,
            observed_days_set,
            sorted_flights,
        )

    if is_zip:
        try:
            zf = zipfile.ZipFile(resolved, mode="r")
        except zipfile.BadZipFile as exc:
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                f"Invalid or truncated ZIP archive: {exc}",
            ) from exc

        with zf:
            infos = zf.infolist()
            if not infos:
                raise BtsPreflightError("T01.bts_provenance", "SCHEMA_INVALID", "BTS ZIP archive contains no members.")

            seen_names: set[str] = set()
            csv_infos: list[zipfile.ZipInfo] = []
            readme_infos: list[zipfile.ZipInfo] = []
            total_declared_expanded = 0

            for info in infos:
                _validate_zip_member_name(info.filename)
                if info.is_dir():
                    raise BtsPreflightError(
                        "T01.bts_provenance",
                        "SCHEMA_INVALID",
                        f"Unexpected directory entry in BTS ZIP: {info.filename!r}.",
                    )
                if info.filename in seen_names:
                    raise BtsPreflightError(
                        "T01.bts_provenance",
                        "SCHEMA_INVALID",
                        f"Duplicate ZIP member name: {info.filename!r}.",
                    )
                seen_names.add(info.filename)
                if info.flag_bits & 0x1:
                    raise BtsPreflightError(
                        "T01.bts_provenance",
                        "SCHEMA_INVALID",
                        f"Encrypted ZIP member rejected: {info.filename!r}.",
                    )
                total_declared_expanded += info.file_size
                if total_declared_expanded > max_exp:
                    raise BtsPreflightError(
                        "T01.bts_provenance",
                        "SCHEMA_INVALID",
                        f"Declared expanded ZIP size ({total_declared_expanded} bytes) exceeds 512 MiB cap.",
                    )
                if info.compress_size > 0 and (info.file_size / info.compress_size) > max_ratio:
                    raise BtsPreflightError(
                        "T01.bts_provenance",
                        "SCHEMA_INVALID",
                        f"ZIP expansion ratio exceeds {max_ratio}x limit on member {info.filename!r}.",
                    )
                lower = info.filename.lower()
                if lower.endswith(".csv"):
                    csv_infos.append(info)
                elif lower in {"readme.html", "readme.txt", "readme.md"}:
                    readme_infos.append(info)
                else:
                    raise BtsPreflightError(
                        "T01.bts_provenance",
                        "SCHEMA_INVALID",
                        f"Unexpected non-CSV / non-README data member in BTS ZIP: {info.filename!r}.",
                    )

            if len(csv_infos) != 1:
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Expected exactly 1 CSV member in BTS ZIP, found {len(csv_infos)}.",
                )

            # Inspect inert README members to EOF to verify CRC & size cap!
            total_actual_expanded = 0
            for rinfo in readme_infos:
                r_hasher = hashlib.sha256()
                r_bytes = 0
                try:
                    with zf.open(rinfo, "r") as rhandle:
                        while True:
                            chunk = rhandle.read(65536)
                            if not chunk:
                                break
                            r_bytes += len(chunk)
                            total_actual_expanded += len(chunk)
                            if total_actual_expanded > max_exp:
                                raise BtsPreflightError(
                                    "T01.bts_provenance",
                                    "SCHEMA_INVALID",
                                    "Actual expanded ZIP size exceeded 512 MiB cap.",
                                )
                            r_hasher.update(chunk)
                except zipfile.BadZipFile as exc:
                    raise BtsPreflightError(
                        "T01.bts_provenance",
                        "SCHEMA_INVALID",
                        f"Corrupt ZIP CRC on README member {rinfo.filename!r}: {exc}",
                    ) from exc
                members_meta.append(
                    ZipMemberInspection(
                        name=rinfo.filename,
                        compressed_bytes=int(rinfo.compress_size),
                        expanded_bytes=r_bytes,
                        crc32=f"{rinfo.CRC & 0xFFFFFFFF:08x}",
                        sha256=r_hasher.hexdigest(),
                        kind="README",
                    )
                )

            cinfo = csv_infos[0]
            remaining_cap = max_exp - total_actual_expanded
            with zf.open(cinfo, "r") as chandle:
                c_hasher, c_state, row_gen = _iter_csv_rows_from_stream(
                    chandle,  # type: ignore[arg-type]
                    max_expanded_bytes=remaining_cap,
                )
                (
                    cleaned_headers,
                    norm_map,
                    hdr_hash,
                    has_trailing_empty,
                    input_rows,
                    replay_rows,
                    cancelled_cnt,
                    diverted_cnt,
                    eligible_cnt,
                    delayed_cnt,
                    unknown_cnt,
                    observed_days_set,
                    sorted_flights,
                ) = _consume_csv_rows(row_gen)

            actual_csv_bytes = int(c_state["bytes_read"])
            if file_bytes > 0 and ((total_actual_expanded + actual_csv_bytes) / file_bytes) > max_ratio:
                raise BtsPreflightError(
                    "T01.bts_provenance",
                    "SCHEMA_INVALID",
                    f"Actual ZIP expansion ratio exceeds {max_ratio}x cap.",
                )
            members_meta.insert(
                0,
                ZipMemberInspection(
                    name=cinfo.filename,
                    compressed_bytes=int(cinfo.compress_size),
                    expanded_bytes=actual_csv_bytes,
                    crc32=f"{cinfo.CRC & 0xFFFFFFFF:08x}",
                    sha256=c_hasher.hexdigest(),
                    kind="DATA_CSV",
                ),
            )
    else:
        with resolved.open("rb") as chandle:
            _, _, row_gen = _iter_csv_rows_from_stream(chandle, max_expanded_bytes=max_exp)
            (
                cleaned_headers,
                norm_map,
                hdr_hash,
                has_trailing_empty,
                input_rows,
                replay_rows,
                cancelled_cnt,
                diverted_cnt,
                eligible_cnt,
                delayed_cnt,
                unknown_cnt,
                observed_days_set,
                sorted_flights,
            ) = _consume_csv_rows(row_gen)

    return BtsPreflightResult(
        input_path=resolved,
        variant=variant,
        period=period,
        file_sha256=file_sha,
        file_bytes=file_bytes,
        members=members_meta,
        original_headers=cleaned_headers,
        normalized_map=norm_map,
        header_hash=hdr_hash,
        has_trailing_empty_header=has_trailing_empty,
        input_rows=input_rows,
        unique_flights=len(sorted_flights),
        replay_rows=replay_rows,
        cancelled_count=cancelled_cnt,
        diverted_count=diverted_cnt,
        eligible_count=eligible_cnt,
        delayed_count=delayed_cnt,
        unknown_delay_count=unknown_cnt,
        observed_days=tuple(sorted(observed_days_set)),
        flights=sorted_flights,
    )


def companion_path_for(archive_path: Path) -> Path:
    """Return canonical adjacent sidecar companion path `<file>.metadata.json`."""
    return Path(f"{archive_path}.metadata.json")


def verify_bts_companion(
    *,
    input_path: Path,
    repo_root: Path | None = None,
) -> tuple[dict[str, Any], str]:
    """Load and validate an existing BTS companion receipt against the file on disk."""
    resolved = input_path.resolve()
    if not resolved.is_file():
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"BTS archive not found at '{input_path}'. Run 'travel-dwh acquire-bts' first.",
        )
    comp_path = companion_path_for(resolved)
    if not comp_path.is_file():
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Missing sealed BTS acquisition companion '{comp_path.name}'. "
            "Real BTS mode requires verified provenance via 'travel-dwh acquire-bts'.",
        )
    try:
        doc = json.loads(comp_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"Unreadable BTS companion '{comp_path.name}': {exc}",
        ) from exc

    errors = validate_control_record("public_acquisition_companion", doc)
    if errors:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"BTS companion fails contract validation: {'; '.join(errors)}",
        )
    actual_sha = sha256_file(resolved)
    if doc["file_sha256"] != actual_sha:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"BTS file SHA-256 mismatch: companion expects {doc['file_sha256'][:12]}..., disk has {actual_sha[:12]}....",
        )
    if int(doc["bytes"]) != resolved.stat().st_size:
        raise BtsPreflightError(
            "T01.bts_provenance",
            "SCHEMA_INVALID",
            f"BTS file byte length mismatch: companion expects {doc['bytes']}, disk has {resolved.stat().st_size}.",
        )
    return doc, sha256_file(comp_path)


def run_bts_sequence(
    *,
    dataset_id: str,
    input_path: Path,
    preset: str = "small",
    seed: int = 42,
    settings: RuntimeSettings,
    as_of: str | None = None,
    output_path: Path | None = None,
    mart_strategy: str = "p0_full",
    flight_source_system: str = "BTS",
    expected_days_override: Sequence[str] | None = None,
    booking_target_override: int | None = None,
    customer_pool_override: int | None = None,
    promo_pool_override: int | None = None,
) -> MultiStepRunResult:
    """Run flight-only BTS preflight, generate linked sim-v2 commercial feeds, and publish A -> B."""
    valid_ds = validate_dataset_id(dataset_id)
    if valid_ds == "golden":
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="bts",
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            message="Dataset ID 'golden' is reserved for golden mode. Choose a distinct dataset ID (e.g. bts202501).",
        )

    target_as_of = as_of if as_of is not None else "2025-02-03"
    if target_as_of not in SYNTHETIC_CUTOFF_MAP:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="bts",
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            message=f"Unsupported --as-of '{target_as_of}'. Declared UTC cutoffs: {sorted(SYNTHETIC_CUTOFF_MAP.keys())}.",
        )
    target_batches = SYNTHETIC_CUTOFF_MAP[target_as_of]
    target_cutoff_iso = f"{target_as_of}T00:00:00.000000Z"

    # 1) Verify sealed companion provenance + run full flight-only preflight BEFORE touching simulator!
    try:
        companion_doc, companion_hash = verify_bts_companion(
            input_path=input_path,
            repo_root=settings.repo_root,
        )
        preflight = preflight_bts_file(
            input_path=input_path,
            period=str(companion_doc["period"]),
            variant=str(companion_doc["variant"]),
            seed=seed,
            repo_root=settings.repo_root,
            expected_days_override=expected_days_override,
        )
        if preflight.header_hash != companion_doc["header_hash"]:
            raise BtsPreflightError(
                "T01.bts_provenance",
                "SCHEMA_INVALID",
                "Decoded BTS header hash does not match sealed acquisition companion.",
            )
    except BtsPreflightError as exc:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="bts",
            ok=False,
            exit_code=EXIT_CONTRACT_OR_BUSINESS,
            message=str(exc),
        )

    try:
        params = resolve_sim_parameters(
            preset=preset,
            seed=seed,
            repo_root=settings.repo_root,
            booking_target=booking_target_override,
            customer_pool=customer_pool_override,
            promo_pool=promo_pool_override,
            external_flights_mode=True,
        )
    except ConfigError as exc:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="bts",
            ok=False,
            exit_code=EXIT_USAGE_OR_CONFIG,
            message=str(exc),
        )

    base_digest = sha256_canonical(
        [
            "bts_base_v1",
            companion_doc["variant"],
            companion_doc["period"],
            companion_doc["file_sha256"],
            flight_source_system,
            list(expected_days_override) if expected_days_override is not None else "full_month",
        ],
        allow_float=False,
    )
    biz_params = params.business_parameters_dict()
    biz_params["bts_variant"] = str(companion_doc["variant"])
    biz_params["bts_period"] = str(companion_doc["period"])
    biz_params["flight_source_system"] = flight_source_system
    if expected_days_override is not None:
        biz_params["fixture_expected_days"] = sorted(str(d) for d in expected_days_override)

    identity = build_identity_document(
        dataset_id=valid_ds,
        mode="bts",
        base_digest=base_digest,
        generator_version=GENERATOR_VERSION,
        seed=seed,
        preset=preset,
        business_parameters=biz_params,
    )

    dataset_dir = settings.dataset_dir(valid_ds)
    if (dataset_dir / "identity.json").is_file():
        existing_id = read_dataset_identity(dataset_dir)
        if existing_id["identity_hash"] != identity["identity_hash"]:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="bts",
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                message=(
                    f"Dataset '{valid_ds}' already belongs to identity {existing_id['identity_hash'][:12]}...; "
                    "cannot overwrite with a different BTS revision, variant, or seed."
                ),
            )

    active_before = resolve_active_release(dataset_dir)
    if active_before is not None:
        cur_cutoff = str(active_before[1].release_manifest["cutoff_utc"])
        if cur_cutoff > target_cutoff_iso:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="bts",
                ok=False,
                exit_code=EXIT_USAGE_OR_CONFIG,
                message=(
                    f"Dataset '{valid_ds}' is already at cutoff {cur_cutoff}, later than requested --as-of "
                    f"{target_as_of}. No silent rollback."
                ),
            )

    accessed_date = dt.date.fromisoformat(str(companion_doc["accessed_at_utc"])[:10])
    source_url = str(companion_doc["source_url"])
    p_start = dt.date.fromisoformat(preflight.observed_days[0])
    p_end = dt.date.fromisoformat(preflight.observed_days[-1])

    staged_dir = dataset_dir / "staged_deliveries"
    if (staged_dir / "generation_summary.json").is_file():
        bundle = load_staged_delivery_bundle(
            bundle_dir=staged_dir,
            flight_source_url=source_url,
            flight_accessed_on=accessed_date,
            flight_acquisition_hash=companion_hash,
        )
        if bundle.base_digest != base_digest or bundle.seed != seed or bundle.preset_name != preset:
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="bts",
                ok=False,
                exit_code=EXIT_CONTRACT_OR_BUSINESS,
                message=f"Existing staged BTS delivery bundle under '{valid_ds}' does not match requested identity.",
            )
    else:
        bundle = generate_commercial_deliveries(
            params=params,
            output_dir=staged_dir,
            settings=settings,
            mode="bts",
            external_flights=preflight.flights,
            flight_source_system=flight_source_system,
            external_base_digest=base_digest,
            flight_source_url=source_url,
            flight_accessed_on=accessed_date,
            flight_acquisition_hash=companion_hash,
            period_start_override=p_start,
            period_end_override=p_end,
        )

    delivery_by_id = {"A": bundle.batch_a_delivery, "B": bundle.batch_b_delivery}
    steps: list[dict[str, Any]] = []
    for bid in target_batches:
        sealed = seal_batch_delivery(
            dataset_dir=dataset_dir,
            identity_doc=identity,
            delivery=delivery_by_id[bid],
            settings=settings,
        )
        res = execute_sealed_batch(
            dataset_id=valid_ds,
            sealed_batch=sealed,
            settings=settings,
            renderer=render_candidate_dashboard,
            operation="run",
            mart_strategy=mart_strategy,
        )
        steps.append(_summarize_step(res))
        if res.exit_code != EXIT_OK:
            active_now = resolve_active_release(dataset_dir)
            return MultiStepRunResult(
                operation="run",
                dataset_id=valid_ds,
                mode="bts",
                ok=False,
                exit_code=res.exit_code,
                message=res.message,
                active_release_id=active_now[0].release_id if active_now else None,
                active_generation=active_now[0].generation if active_now else None,
                business_digest=str(active_now[1].release_manifest["business_digest"]) if active_now else None,
                step_results=steps,
            )

    active_after = resolve_active_release(dataset_dir)
    assert active_after is not None
    rep = rebuild_dataset_report(
        dataset_id=valid_ds,
        settings=settings,
        output_path=output_path,
        allow_public_golden_export=False,
    )
    if not rep.ok:
        return MultiStepRunResult(
            operation="run",
            dataset_id=valid_ds,
            mode="bts",
            ok=False,
            exit_code=EXIT_EXECUTION_OR_INTEGRITY,
            message=rep.message,
            active_release_id=active_after[0].release_id,
            active_generation=active_after[0].generation,
            business_digest=str(active_after[1].release_manifest["business_digest"]),
            step_results=steps,
            report=rep,
        )

    return MultiStepRunResult(
        operation="run",
        dataset_id=valid_ds,
        mode="bts",
        ok=True,
        exit_code=EXIT_OK,
        message=(
            f"Completed BTS ({flight_source_system}) run preset={preset} seed={seed} "
            f"with {preflight.unique_flights} admitted legs ({preflight.replay_rows} replays) "
            f"through {target_batches[-1]} (active release '{active_after[0].release_id}', "
            f"generation {active_after[0].generation})."
        ),
        active_release_id=active_after[0].release_id,
        active_generation=active_after[0].generation,
        business_digest=str(active_after[1].release_manifest["business_digest"]),
        step_results=steps,
        report=rep,
    )
