"""Canonical JSON serialization, deterministic SHA-256 digests, and entity keys.

This module has no dependency on pipeline runtime state and implements the
version 1 canonicalization contract in docs/model.md.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

SCHEMA_VERSION_V1 = 1
UTC = dt.UTC


class CanonicalizationError(TypeError):
    """Raised when a value cannot be canonically serialized (e.g., float or naive datetime)."""


def format_utc_timestamp(value: dt.datetime) -> str:
    """Format an aware datetime as canonical UTC with six fractional digits and Z."""
    if not isinstance(value, dt.datetime):
        raise CanonicalizationError(f"Expected datetime, got {type(value).__name__}")
    if value.tzinfo is None or value.utcoffset() is None:
        raise CanonicalizationError(
            f"Naive datetime {value!r} is forbidden; explicit UTC timezone is required."
        )
    utc_dt = value.astimezone(UTC)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def format_utc_wire_timestamp(value: dt.datetime) -> str:
    """Format an aware UTC datetime for CSV wire output (whole seconds if .000000)."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise CanonicalizationError(f"Naive datetime {value!r} is forbidden.")
    utc_dt = value.astimezone(UTC)
    if utc_dt.microsecond == 0:
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _normalize_value(value: Any, *, allow_float: bool = False) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not allow_float:
            raise CanonicalizationError(
                f"Floating-point value {value!r} is forbidden in canonical business serialization."
            )
        if not math.isfinite(value):
            raise CanonicalizationError(f"Non-finite float {value!r} cannot be serialized.")
        return value
    if isinstance(value, str):
        return unicodedata.normalize("NFC", value)
    if isinstance(value, dt.datetime):
        return format_utc_timestamp(value)
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_normalize_value(item, allow_float=allow_float) for item in value]
    if isinstance(value, Mapping):
        normalized_dict: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise CanonicalizationError(
                    f"Canonical JSON object keys must be strings, got {type(k).__name__}."
                )
            norm_k = unicodedata.normalize("NFC", k)
            if norm_k in normalized_dict:
                raise CanonicalizationError(
                    f"Duplicate object key after Unicode NFC normalization: {norm_k!r}"
                )
            normalized_dict[norm_k] = _normalize_value(v, allow_float=allow_float)
        return normalized_dict
    raise CanonicalizationError(
        f"Unsupported type for canonical serialization: {type(value).__name__}"
    )


def canonical_json_str(value: Any, *, allow_float: bool = False) -> str:
    """Serialize value to compact UTF-8 canonical JSON (NFC strings, literal non-ASCII, sorted keys)."""
    normalized = _normalize_value(value, allow_float=allow_float)
    return json.dumps(
        normalized,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        allow_nan=False,
    )


def canonical_json_bytes(value: Any, *, allow_float: bool = False) -> bytes:
    """Serialize value to canonical UTF-8 JSON bytes."""
    return canonical_json_str(value, allow_float=allow_float).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    """Return lowercase SHA-256 hex digest of raw bytes."""
    return hashlib.sha256(data).hexdigest()


def sha256_canonical(value: Any, *, allow_float: bool = False) -> str:
    """Return lowercase SHA-256 hex digest of canonical JSON bytes."""
    return sha256_bytes(canonical_json_bytes(value, allow_float=allow_float))


def sha256_file(path: Path, *, chunk_bytes: int = 1024 * 1024) -> str:
    """Stream a file from disk and return its exact lowercase SHA-256 hex digest."""
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_bytes)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def business_payload_canonical_bytes(
    schema_version: int,
    feed: str,
    ordered_business_values: Sequence[Any],
) -> bytes:
    """Build canonical UTF-8 bytes for a business row prefixed with schema version and feed."""
    if isinstance(schema_version, bool) or not isinstance(schema_version, int) or schema_version < 1:
        raise CanonicalizationError(f"Invalid schema_version: {schema_version!r}")
    payload_array = [schema_version, feed, *ordered_business_values]
    return canonical_json_bytes(payload_array, allow_float=False)


def business_payload_hash(
    schema_version: int,
    feed: str,
    ordered_business_values: Sequence[Any],
) -> str:
    """Return lowercase SHA-256 digest of a business row excluding technical metadata."""
    return sha256_bytes(
        business_payload_canonical_bytes(schema_version, feed, ordered_business_values)
    )


def canonical_key_json(key_values: Sequence[Any]) -> str:
    """Serialize declared primary key parts as a canonical JSON array string."""
    return canonical_json_str(list(key_values), allow_float=False)


def dimension_sk(dimension_name: str, *natural_key_parts: Any) -> str:
    """Derive a stable surrogate key hash from dimension namespace and natural key parts."""
    if not dimension_name or not natural_key_parts:
        raise CanonicalizationError("dimension_sk requires a dimension name and at least one key part.")
    return sha256_canonical([dimension_name, *natural_key_parts], allow_float=False)


def bts_flight_id(
    flight_date_local: dt.date,
    airline_code: str,
    flight_no: str,
    origin: str,
    destination: str,
    scheduled_dep_hhmm: str,
) -> str:
    """Derive deterministic BTS flight_id from the canonical six-field leg tuple."""
    return sha256_canonical(
        [
            flight_date_local,
            airline_code,
            flight_no,
            origin,
            destination,
            scheduled_dep_hhmm,
        ],
        allow_float=False,
    )


def digest_canonical_stream(canonical_lines: Iterable[bytes]) -> str:
    """Hash a sequence of canonical row byte strings separated by LF delimiters, preserving multiplicity."""
    hasher = hashlib.sha256()
    for line in canonical_lines:
        hasher.update(line)
        hasher.update(b"\n")
    return hasher.hexdigest()


def compute_dataset_identity_hash(
    *,
    mode: str,
    schema_version: int,
    base_digest: str,
    generator_version: str | None,
    seed: int | None,
    preset: str | None,
    business_parameters: Mapping[str, Any],
) -> str:
    """Compute canonical dataset identity_hash independent of paths, dataset name, chunk size, and clocks."""
    doc = {
        "schema_version": schema_version,
        "mode": mode,
        "base_digest": base_digest,
        "generator_version": generator_version,
        "seed": seed,
        "preset": preset,
        "business_parameters": dict(business_parameters),
    }
    return sha256_canonical(doc, allow_float=False)
