"""Version 1 data contract loader and strict wire-format parser.

Implements docs/model.md wire types, header checks, control record
validation, and lossless T01 parse-error reporting with physical locators.
"""

from __future__ import annotations

import csv
import datetime as dt
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from travel_dwh.config import ConfigError, load_yaml_strict, resolve_repo_root
from travel_dwh.identity import (
    UTC,
    business_payload_hash,
    canonical_key_json,
    format_utc_wire_timestamp,
)

FEED_NAMES: tuple[str, ...] = (
    "flights",
    "customer_versions",
    "promotions",
    "bookings",
    "payments",
    "refunds",
    "booking_events",
)

INT32_MIN = -(2**31)
INT32_MAX = 2**31 - 1
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1

_INT_PATTERN = re.compile(r"^-?(?:0|[1-9][0-9]*)$")
_DATE_PATTERN = re.compile(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})$")
_UTC_TS_PATTERN = re.compile(
    r"^([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]{1,6}))?Z$"
)
_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_AIRPORT_PATTERN = re.compile(r"^[A-Z]{3}$")
_MARKET_PATTERN = re.compile(r"^[A-Z]{2}$")
_DIGITS_TEXT_PATTERN = re.compile(r"^[0-9]+$")
_HHMM_PATTERN = re.compile(r"^(?:(?:[01][0-9]|2[0-3])[0-5][0-9]|2400)$")
_PROMO_CODE_PATTERN = re.compile(r"^[A-Z0-9_-]{1,64}$")
_AIRLINE_CODE_PATTERN = re.compile(r"^[A-Z0-9][A-Z0-9 ()_-]{0,15}$")


@dataclass(frozen=True)
class ColumnContract:
    """Single column specification loaded from a v1 contract YAML."""

    name: str
    type_code: str  # s, i, l, b, d, t
    nullable: bool
    rule: str | None = None
    enum: tuple[str, ...] | None = None
    disallowed_values: tuple[str, ...] = ()
    whole_seconds_only: bool = False
    min_value: int | None = None
    description: str = ""


@dataclass(frozen=True)
class FeedContract:
    """Ordered schema and key specification for one of the seven feeds."""

    schema_version: int
    feed: str
    grain: str
    primary_key: tuple[str, ...]
    columns: tuple[ColumnContract, ...]

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(col.name for col in self.columns)

    def column_by_name(self, name: str) -> ColumnContract:
        for col in self.columns:
            if col.name == name:
                return col
        raise KeyError(f"Unknown column '{name}' in feed '{self.feed}'")


@dataclass(frozen=True)
class ControlRecordContract:
    """Schema declaration for a control document in control_records.yml."""

    name: str
    key: tuple[str, ...]
    required_fields: tuple[str, ...]
    nullable_fields: tuple[str, ...]

    @property
    def all_fields(self) -> frozenset[str]:
        return frozenset(self.required_fields) | frozenset(self.nullable_fields)


@dataclass(frozen=True)
class ContractViolation:
    """Structured T01 schema or parse violation with physical locator."""

    check_id: str
    reason_code: str
    feed: str
    source_file: str
    source_row_number: int
    field: str | None
    message: str
    observed: Any = None
    expected: Any = None


@dataclass(frozen=True)
class ParsedRow:
    """Result of parsing one physical CSV record against a FeedContract."""

    feed: str
    source_file: str
    source_row_number: int
    raw_text: dict[str, str | None]
    values: dict[str, Any] | None
    business_key: tuple[Any, ...] | None
    business_key_json: str | None
    payload_hash: str | None
    parse_error: str | None
    violations: tuple[ContractViolation, ...]

    @property
    def ok(self) -> bool:
        return self.parse_error is None


def contracts_v1_dir(repo_root: Path | None = None) -> Path:
    """Return the path to config/contracts/v1."""
    return resolve_repo_root(repo_root) / "config" / "contracts" / "v1"


def load_feed_contract(feed: str, *, contracts_dir: Path | None = None) -> FeedContract:
    """Load and validate a single v1 feed contract YAML."""
    if feed not in FEED_NAMES:
        raise ConfigError(
            f"Unknown feed '{feed}'.",
            remedy=f"Use one of the seven v1 feeds: {', '.join(FEED_NAMES)}.",
        )
    base_dir = contracts_dir if contracts_dir is not None else contracts_v1_dir()
    data = load_yaml_strict(base_dir / f"{feed}.yml")

    schema_version = data.get("schema_version")
    if schema_version != 1 or isinstance(schema_version, bool):
        raise ConfigError(f"Unsupported schema_version {schema_version!r} in {feed}.yml")
    if data.get("feed") != feed:
        raise ConfigError(f"Feed name mismatch in {feed}.yml: got {data.get('feed')!r}")

    pk_raw = data.get("primary_key")
    if not isinstance(pk_raw, list) or not pk_raw:
        raise ConfigError(f"primary_key must be a non-empty list in {feed}.yml")
    primary_key = tuple(str(k) for k in pk_raw)

    cols_raw = data.get("columns")
    if not isinstance(cols_raw, list) or not cols_raw:
        raise ConfigError(f"columns must be a non-empty list in {feed}.yml")

    columns: list[ColumnContract] = []
    seen_names: set[str] = set()
    for entry in cols_raw:
        if not isinstance(entry, dict):
            raise ConfigError(f"Invalid column definition in {feed}.yml")
        name = str(entry["name"])
        if name in seen_names:
            raise ConfigError(f"Duplicate column '{name}' in {feed}.yml")
        seen_names.add(name)
        type_code = str(entry["type"])
        if type_code not in {"s", "i", "l", "b", "d", "t"}:
            raise ConfigError(f"Unsupported type '{type_code}' for {feed}.{name}")
        nullable = bool(entry["nullable"])
        enum_raw = entry.get("enum")
        enum = tuple(str(v) for v in enum_raw) if enum_raw is not None else None
        disallowed_raw = entry.get("disallowed_values") or []
        disallowed = tuple(str(v) for v in disallowed_raw)
        columns.append(
            ColumnContract(
                name=name,
                type_code=type_code,
                nullable=nullable,
                rule=str(entry["rule"]) if entry.get("rule") is not None else None,
                enum=enum,
                disallowed_values=disallowed,
                whole_seconds_only=bool(entry.get("whole_seconds_only", False)),
                min_value=int(entry["min_value"]) if entry.get("min_value") is not None else None,
                description=str(entry.get("description", "")),
            )
        )

    for key_col in primary_key:
        if key_col not in seen_names:
            raise ConfigError(f"Primary key column '{key_col}' missing from {feed}.yml columns")

    return FeedContract(
        schema_version=1,
        feed=feed,
        grain=str(data.get("grain", "")),
        primary_key=primary_key,
        columns=tuple(columns),
    )


def load_all_feed_contracts(*, contracts_dir: Path | None = None) -> dict[str, FeedContract]:
    """Load all seven v1 feed contracts."""
    return {feed: load_feed_contract(feed, contracts_dir=contracts_dir) for feed in FEED_NAMES}


@lru_cache(maxsize=8)
def _load_control_contracts_cached(resolved_dir: Path) -> dict[str, ControlRecordContract]:
    data = load_yaml_strict(resolved_dir / "control_records.yml")
    if data.get("schema_version") != 1:
        raise ConfigError(f"Unsupported control_records schema_version: {data.get('schema_version')!r}")
    records_raw = data.get("records")
    if not isinstance(records_raw, dict):
        raise ConfigError("control_records.yml must define a 'records' mapping")

    result: dict[str, ControlRecordContract] = {}
    for rec_name, spec in records_raw.items():
        result[str(rec_name)] = ControlRecordContract(
            name=str(rec_name),
            key=tuple(str(k) for k in spec["key"]),
            required_fields=tuple(str(f) for f in spec["required_fields"]),
            nullable_fields=tuple(str(f) for f in spec["nullable_fields"]),
        )
    return result


def load_control_contracts(*, contracts_dir: Path | None = None) -> dict[str, ControlRecordContract]:
    """Load control record contracts from config/contracts/v1/control_records.yml (cached per directory)."""
    base_dir = (contracts_dir if contracts_dir is not None else contracts_v1_dir()).resolve()
    return dict(_load_control_contracts_cached(base_dir))


def validate_control_record(
    record_name: str,
    record: Mapping[str, Any],
    *,
    contracts: Mapping[str, ControlRecordContract] | None = None,
) -> list[str]:
    """Return a list of schema error messages for a control record (empty if valid)."""
    loaded = contracts if contracts is not None else _load_control_contracts_cached(contracts_v1_dir().resolve())
    if record_name not in loaded:
        return [f"Unknown control record type '{record_name}'"]
    spec = loaded[record_name]
    errors: list[str] = []
    keys = set(record.keys())
    unknown = sorted(keys - spec.all_fields)
    if unknown:
        errors.append(f"Unexpected field(s) in {record_name}: {', '.join(unknown)}")
    for field in spec.required_fields:
        if field not in record:
            errors.append(f"Missing required field '{field}' in {record_name}")
        elif record[field] is None:
            errors.append(f"Required field '{field}' cannot be null in {record_name}")
    for field in spec.nullable_fields:
        if field not in record:
            errors.append(f"Missing nullable field '{field}' in {record_name}")
    return errors


def validate_csv_header(
    contract: FeedContract,
    header_cells: Sequence[str],
    *,
    source_file: str = "",
) -> ContractViolation | None:
    """Validate exact ordered local CSV header, rejecting duplicates, missing, or extra columns."""
    seen: set[str] = set()
    duplicates: list[str] = []
    for cell in header_cells:
        if cell in seen and cell not in duplicates:
            duplicates.append(cell)
        seen.add(cell)
    if duplicates:
        return ContractViolation(
            check_id="T01",
            reason_code="SCHEMA_INVALID",
            feed=contract.feed,
            source_file=source_file,
            source_row_number=0,
            field=None,
            message=f"Duplicate header column(s) in '{source_file}': {', '.join(duplicates)}",
            observed=list(header_cells),
            expected=list(contract.column_names),
        )

    expected = list(contract.column_names)
    observed = list(header_cells)
    if observed != expected:
        missing = [c for c in expected if c not in seen]
        extra = [c for c in observed if c not in set(expected)]
        detail_parts: list[str] = []
        if missing:
            detail_parts.append(f"missing={missing}")
        if extra:
            detail_parts.append(f"unexpected={extra}")
        if not detail_parts:
            detail_parts.append("column order mismatch")
        return ContractViolation(
            check_id="T01",
            reason_code="SCHEMA_INVALID",
            feed=contract.feed,
            source_file=source_file,
            source_row_number=0,
            field=None,
            message=f"Header contract mismatch in '{source_file}': {'; '.join(detail_parts)}",
            observed=observed,
            expected=expected,
        )
    return None


def _parse_int(raw: str, col: ColumnContract, *, min_bound: int, max_bound: int) -> int:
    if not _INT_PATTERN.match(raw):
        raise ValueError(
            f"column '{col.name}' expects plain base-10 integer string (no floats/spaces), got {raw!r}"
        )
    val = int(raw)
    if val < min_bound or val > max_bound:
        raise ValueError(
            f"column '{col.name}' integer {val} out of range [{min_bound}, {max_bound}]"
        )
    if col.min_value is not None and val < col.min_value:
        raise ValueError(f"column '{col.name}' value {val} < minimum {col.min_value}")
    return val


def _parse_bool(raw: str, col: ColumnContract) -> bool:
    if raw == "true":
        return True
    if raw == "false":
        return False
    raise ValueError(f"column '{col.name}' expects lowercase 'true' or 'false', got {raw!r}")


def _parse_date(raw: str, col: ColumnContract) -> dt.date:
    match = _DATE_PATTERN.match(raw)
    if not match:
        raise ValueError(f"column '{col.name}' expects ISO YYYY-MM-DD date, got {raw!r}")
    year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    try:
        return dt.date(year, month, day)
    except ValueError as exc:
        raise ValueError(f"column '{col.name}' has invalid calendar date {raw!r}: {exc}") from exc


def _parse_utc_timestamp(raw: str, col: ColumnContract) -> dt.datetime:
    match = _UTC_TS_PATTERN.match(raw)
    if not match:
        raise ValueError(
            f"column '{col.name}' expects RFC 3339 UTC timestamp ending with 'Z', got {raw!r}"
        )
    year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    hour, minute, second = int(match.group(4)), int(match.group(5)), int(match.group(6))
    frac = match.group(7)
    microsecond = int(frac.ljust(6, "0")) if frac is not None else 0
    if col.whole_seconds_only and microsecond != 0:
        raise ValueError(
            f"column '{col.name}' requires whole-second UTC precision in v1, got {raw!r}"
        )
    try:
        return dt.datetime(year, month, day, hour, minute, second, microsecond, tzinfo=UTC)
    except ValueError as exc:
        raise ValueError(f"column '{col.name}' has invalid UTC timestamp {raw!r}: {exc}") from exc


def _parse_string(raw: str, col: ColumnContract) -> str:
    if col.enum is not None:
        normalized = raw.strip().upper()
        if normalized not in col.enum:
            raise ValueError(
                f"column '{col.name}' must be one of {list(col.enum)}, got {raw!r}"
            )
        return normalized

    rule = col.rule
    if rule == "id":
        # Preserve exact case and leading zeros; reject surrounding whitespace or illegal characters.
        if not _ID_PATTERN.match(raw):
            raise ValueError(
                f"column '{col.name}' must be printable ASCII [A-Za-z0-9_-] (1-128 chars), got {raw!r}"
            )
        value = raw
    elif rule == "airport_code":
        value = raw.strip().upper()
        if not _AIRPORT_PATTERN.match(value):
            raise ValueError(
                f"column '{col.name}' must be a 3-letter uppercase airport code, got {raw!r}"
            )
    elif rule == "market_code":
        value = raw.strip().upper()
        if not _MARKET_PATTERN.match(value):
            raise ValueError(
                f"column '{col.name}' must be a 2-letter uppercase market code, got {raw!r}"
            )
    elif rule == "digits_text":
        value = raw.strip()
        if not _DIGITS_TEXT_PATTERN.match(value):
            raise ValueError(
                f"column '{col.name}' must contain text digits preserving leading zeros, got {raw!r}"
            )
    elif rule == "hhmm_local":
        value = raw.strip()
        if not _HHMM_PATTERN.match(value):
            raise ValueError(
                f"column '{col.name}' must be HHMM (0000-2359) or literal '2400', got {raw!r}"
            )
    elif rule == "promo_code":
        value = raw.strip().upper()
        if not _PROMO_CODE_PATTERN.match(value):
            raise ValueError(f"column '{col.name}' has invalid promo_code {raw!r}")
    elif rule == "airline_code":
        value = raw.strip().upper()
        if not _AIRLINE_CODE_PATTERN.match(value):
            raise ValueError(f"column '{col.name}' has invalid airline_code {raw!r}")
    else:
        value = raw

    if value in col.disallowed_values:
        raise ValueError(f"column '{col.name}' uses reserved disallowed value {value!r}")
    return value


def parse_cell(raw_cell: str, col: ColumnContract) -> Any:
    """Strictly parse a single wire-format string cell against a ColumnContract."""
    if raw_cell == "":
        if col.nullable:
            return None
        raise ValueError(f"required column '{col.name}' cannot be empty")

    if col.type_code == "s":
        return _parse_string(raw_cell, col)
    if col.type_code == "i":
        return _parse_int(raw_cell, col, min_bound=INT32_MIN, max_bound=INT32_MAX)
    if col.type_code == "l":
        return _parse_int(raw_cell, col, min_bound=INT64_MIN, max_bound=INT64_MAX)
    if col.type_code == "b":
        return _parse_bool(raw_cell, col)
    if col.type_code == "d":
        return _parse_date(raw_cell, col)
    if col.type_code == "t":
        return _parse_utc_timestamp(raw_cell, col)
    raise ValueError(f"Unsupported column type {col.type_code!r}")


def parse_row(
    contract: FeedContract,
    raw_cells: Sequence[str],
    *,
    source_file: str = "",
    source_row_number: int = 1,
) -> ParsedRow:
    """Parse one physical CSV record into typed values, canonical key, and payload digest."""
    col_names = contract.column_names
    if len(raw_cells) != len(col_names):
        raw_map: dict[str, str | None] = {
            name: (raw_cells[idx] if idx < len(raw_cells) else None)
            for idx, name in enumerate(col_names)
        }
        msg = (
            f"Row width mismatch at {source_file}:{source_row_number}: "
            f"observed {len(raw_cells)} cells, expected {len(col_names)}"
        )
        violation = ContractViolation(
            check_id="T01",
            reason_code="SCHEMA_INVALID",
            feed=contract.feed,
            source_file=source_file,
            source_row_number=source_row_number,
            field=None,
            message=msg,
            observed=len(raw_cells),
            expected=len(col_names),
        )
        return ParsedRow(
            feed=contract.feed,
            source_file=source_file,
            source_row_number=source_row_number,
            raw_text=raw_map,
            values=None,
            business_key=None,
            business_key_json=None,
            payload_hash=None,
            parse_error=msg,
            violations=(violation,),
        )

    raw_text: dict[str, str | None] = {}
    parsed_values: dict[str, Any] = {}
    violations: list[ContractViolation] = []

    for col, cell in zip(contract.columns, raw_cells, strict=True):
        raw_text[col.name] = None if cell == "" else cell
        try:
            parsed_values[col.name] = parse_cell(cell, col)
        except ValueError as exc:
            violations.append(
                ContractViolation(
                    check_id="T01",
                    reason_code="SCHEMA_INVALID",
                    feed=contract.feed,
                    source_file=source_file,
                    source_row_number=source_row_number,
                    field=col.name,
                    message=f"{source_file}:{source_row_number} {exc}",
                    observed=cell,
                    expected=col.type_code,
                )
            )

    if violations:
        summary = "; ".join(v.message for v in violations)
        return ParsedRow(
            feed=contract.feed,
            source_file=source_file,
            source_row_number=source_row_number,
            raw_text=raw_text,
            values=None,
            business_key=None,
            business_key_json=None,
            payload_hash=None,
            parse_error=summary,
            violations=tuple(violations),
        )

    ordered_vals = [parsed_values[col.name] for col in contract.columns]
    key_tuple = tuple(parsed_values[k] for k in contract.primary_key)
    key_json = canonical_key_json(key_tuple)
    digest = business_payload_hash(contract.schema_version, contract.feed, ordered_vals)

    return ParsedRow(
        feed=contract.feed,
        source_file=source_file,
        source_row_number=source_row_number,
        raw_text=raw_text,
        values=parsed_values,
        business_key=key_tuple,
        business_key_json=key_json,
        payload_hash=digest,
        parse_error=None,
        violations=(),
    )


def format_wire_value(value: Any, col: ColumnContract) -> str:
    """Serialize a typed Python value back into canonical local CSV wire text."""
    if value is None:
        if not col.nullable:
            raise ValueError(f"Non-nullable column '{col.name}' cannot format None")
        return ""
    if col.type_code == "s":
        return str(value)
    if col.type_code in {"i", "l"}:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"Integer column '{col.name}' cannot format {value!r}")
        return str(value)
    if col.type_code == "b":
        if not isinstance(value, bool):
            raise ValueError(f"Boolean column '{col.name}' cannot format {value!r}")
        return "true" if value else "false"
    if col.type_code == "d":
        if not isinstance(value, dt.date) or isinstance(value, dt.datetime):
            raise ValueError(f"Date column '{col.name}' cannot format {value!r}")
        return value.isoformat()
    if col.type_code == "t":
        if not isinstance(value, dt.datetime):
            raise ValueError(f"Timestamp column '{col.name}' cannot format {value!r}")
        return format_utc_wire_timestamp(value)
    raise ValueError(f"Unsupported type_code {col.type_code!r}")


def format_wire_row(contract: FeedContract, values: Mapping[str, Any]) -> list[str]:
    """Serialize a mapping of typed values into ordered wire CSV cells."""
    return [format_wire_value(values[col.name], col) for col in contract.columns]


def iter_parsed_csv(
    contract: FeedContract,
    csv_path: Path,
    *,
    relative_path: str | None = None,
) -> tuple[list[str], ContractViolation | None, Iterator[ParsedRow]]:
    """Open and validate a local UTF-8 CSV header, returning a streaming iterator of ParsedRow."""
    rel = relative_path if relative_path is not None else csv_path.name
    try:
        raw_bytes = csv_path.read_bytes()
    except OSError as exc:
        violation = ContractViolation(
            check_id="T01",
            reason_code="SCHEMA_INVALID",
            feed=contract.feed,
            source_file=rel,
            source_row_number=0,
            field=None,
            message=f"Unable to read source CSV '{rel}': {exc}",
        )
        return [], violation, iter(())

    if raw_bytes.startswith(b"\xef\xbb\xbf"):
        violation = ContractViolation(
            check_id="T01",
            reason_code="SCHEMA_INVALID",
            feed=contract.feed,
            source_file=rel,
            source_row_number=0,
            field=None,
            message=f"Unexpected UTF-8 BOM in local CSV '{rel}' (BOM is only permitted on BTS adapter inputs)",
        )
        return [], violation, iter(())

    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        violation = ContractViolation(
            check_id="T01",
            reason_code="SCHEMA_INVALID",
            feed=contract.feed,
            source_file=rel,
            source_row_number=0,
            field=None,
            message=f"Invalid UTF-8 encoding in '{rel}': {exc}",
        )
        return [], violation, iter(())

    rows = list(csv.reader(text.splitlines(), strict=True))
    if not rows:
        violation = ContractViolation(
            check_id="T01",
            reason_code="SCHEMA_INVALID",
            feed=contract.feed,
            source_file=rel,
            source_row_number=0,
            field=None,
            message=f"CSV file '{rel}' is completely empty (header row required)",
        )
        return [], violation, iter(())

    header = rows[0]
    header_err = validate_csv_header(contract, header, source_file=rel)
    if header_err is not None:
        return header, header_err, iter(())

    def _row_iter() -> Iterator[ParsedRow]:
        for idx, data_cells in enumerate(rows[1:], start=1):
            yield parse_row(contract, data_cells, source_file=rel, source_row_number=idx)

    return header, None, _row_iter()
