"""Typed configuration, safe YAML loading, and path/identifier validation.

This module has no dependency on pipeline runtime state.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

EXIT_OK = 0
EXIT_USAGE_OR_CONFIG = 2
EXIT_CONTRACT_OR_BUSINESS = 3
EXIT_TRANSIENT_OR_LOCK = 4
EXIT_EXECUTION_OR_INTEGRITY = 5

DATASET_ID_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,39}$")
SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")
MEMORY_LIMIT_PATTERN = re.compile(r"^[1-9][0-9]{0,5}(MB|GB|MiB|GiB)$")

WINDOWS_RESERVED_NAMES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)

ALLOWED_CONFIG_KEYS = frozenset(
    {
        "schema_version",
        "data_root",
        "memory_limit",
        "duckdb_threads",
        "dbt_threads",
        "spill_dir",
        "disk_floor_gib",
        "disk_reserve_gib",
        "chunk_size",
        "low_memory_warn_mib",
        "dbt_send_anonymous_usage_stats",
        "dbt_version_check",
    }
)

ENV_VAR_TO_KEY: dict[str, str] = {
    "TRAVEL_DWH_DATA_ROOT": "data_root",
    "TRAVEL_DWH_MEMORY_LIMIT": "memory_limit",
    "TRAVEL_DWH_DUCKDB_THREADS": "duckdb_threads",
    "TRAVEL_DWH_DBT_THREADS": "dbt_threads",
    "TRAVEL_DWH_SPILL_DIR": "spill_dir",
    "TRAVEL_DWH_DISK_FLOOR_GIB": "disk_floor_gib",
    "TRAVEL_DWH_DISK_RESERVE_GIB": "disk_reserve_gib",
    "TRAVEL_DWH_CHUNK_SIZE": "chunk_size",
    "TRAVEL_DWH_LOW_MEMORY_WARN_MIB": "low_memory_warn_mib",
}


class ConfigError(ValueError):
    """Raised when configuration, path safety, or identifier validation fails."""

    def __init__(self, message: str, remedy: str | None = None) -> None:
        self.remedy = remedy
        full = f"{message} Remedy: {remedy}" if remedy else message
        super().__init__(full)


class _UniqueKeySafeLoader(yaml.SafeLoader):
    """YAML SafeLoader that rejects duplicate mapping keys."""


def _construct_mapping_unique(
    loader: _UniqueKeySafeLoader,
    node: yaml.nodes.MappingNode,
    deep: bool = False,
) -> dict[Any, Any]:
    mapping: dict[Any, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ConfigError(
                f"Duplicate YAML key '{key}' detected at line {key_node.start_mark.line + 1}.",
                remedy="Remove duplicate keys in the YAML file so every setting is unambiguous.",
            )
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeySafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_mapping_unique,
)


def load_yaml_strict(path: Path) -> dict[str, Any]:
    """Load a YAML mapping safely while rejecting duplicate keys."""
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(
            f"Unable to read YAML file '{path}': {exc}.",
            remedy="Check file existence and permissions.",
        ) from exc

    try:
        loaded = yaml.load(raw_text, Loader=_UniqueKeySafeLoader)
    except ConfigError:
        raise
    except yaml.YAMLError as exc:
        raise ConfigError(
            f"Invalid YAML syntax in '{path}': {exc}.",
            remedy="Fix YAML formatting and retry.",
        ) from exc

    if not isinstance(loaded, dict):
        raise ConfigError(
            f"Expected a top-level YAML mapping in '{path}'.",
            remedy="Provide key/value pairs at the document root.",
        )
    return loaded


def resolve_repo_root(explicit_root: Path | None = None) -> Path:
    """Resolve and validate the project repository root."""
    if explicit_root is not None:
        candidate = explicit_root.expanduser().resolve()
        if not candidate.is_dir():
            raise ConfigError(
                f"Repository root '{candidate}' is not a directory.",
                remedy="Pass a valid directory path for the project root.",
            )
        return candidate

    # Walk upward from package source first, then current working directory.
    search_starts = [Path(__file__).resolve().parent, Path.cwd().resolve()]
    for start in search_starts:
        for parent in (start, *start.parents):
            if (parent / "pyproject.toml").is_file() and (parent / "config").is_dir():
                return parent

    raise ConfigError(
        "Unable to locate the travel-dwh repository root (pyproject.toml).",
        remedy="Run commands from inside the travel-dwh project directory.",
    )


def validate_dataset_id(dataset_id: str) -> str:
    """Validate dataset_id according to repository boundary rules."""
    if not isinstance(dataset_id, str) or not dataset_id:
        raise ConfigError(
            "Dataset identifier must be a non-empty string.",
            remedy="Use 1-40 lowercase ASCII letters, digits, underscores, or hyphens starting with a letter.",
        )
    if not DATASET_ID_PATTERN.match(dataset_id):
        raise ConfigError(
            f"Invalid dataset_id '{dataset_id}'.",
            remedy="Use lowercase ASCII letters/digits/underscore/hyphen starting with a letter (max 40 chars).",
        )
    if dataset_id.upper() in WINDOWS_RESERVED_NAMES:
        raise ConfigError(
            f"Dataset identifier '{dataset_id}' is a reserved Windows device name.",
            remedy="Choose a non-reserved dataset identifier such as 'golden' or 'syn42'.",
        )
    return dataset_id


def validate_safe_id(value: str, label: str = "identifier") -> str:
    """Validate internal identifiers so they are safe portable filenames."""
    if not isinstance(value, str) or not value:
        raise ConfigError(
            f"{label} must be a non-empty string.",
            remedy="Provide printable ASCII letters, digits, underscores, or hyphens (1-128 chars).",
        )
    if not SAFE_ID_PATTERN.match(value):
        raise ConfigError(
            f"Invalid {label} '{value}'.",
            remedy="Use only printable ASCII letters, digits, underscores, or hyphens (1-128 chars).",
        )
    if value.upper() in WINDOWS_RESERVED_NAMES:
        raise ConfigError(
            f"{label} '{value}' uses a reserved Windows device name.",
            remedy="Use a different identifier.",
        )
    return value


def validate_path_component_safety(raw_path: str | Path, label: str = "path") -> Path:
    """Reject NUL bytes, parent traversal segments, and reserved Windows device names."""
    raw_str = str(raw_path)
    if "\x00" in raw_str or not raw_str.strip():
        raise ConfigError(
            f"Invalid {label}: empty or contains NUL byte.",
            remedy="Supply a valid local filesystem path.",
        )
    path_obj = Path(raw_str)
    for part in path_obj.parts:
        if part == "..":
            raise ConfigError(
                f"Path traversal ('..') is forbidden in {label}: '{raw_str}'.",
                remedy="Pass a direct path without '..' parent traversal components.",
            )
        stem = part.split(".", 1)[0].upper()
        if stem in WINDOWS_RESERVED_NAMES:
            raise ConfigError(
                f"Reserved Windows device name '{part}' in {label}: '{raw_str}'.",
                remedy="Choose a portable path without reserved device names.",
            )
    return path_obj


def resolve_safe_path(
    raw_path: str | Path,
    *,
    base_dir: Path,
    must_stay_within_base: bool = False,
    label: str = "path",
) -> Path:
    """Resolve a path relative to base_dir and reject symlink escapes when required."""
    candidate = validate_path_component_safety(raw_path, label=label)
    expanded = candidate.expanduser()
    joined = expanded if expanded.is_absolute() else (base_dir / expanded)
    resolved_base = base_dir.resolve()

    # Check symlink components along existing prefixes when confinement is required.
    resolved = joined.resolve()
    if must_stay_within_base:
        try:
            resolved.relative_to(resolved_base)
        except ValueError as exc:
            raise ConfigError(
                f"Resolved {label} '{resolved}' escapes allowed root '{resolved_base}'.",
                remedy="Keep paths inside the project or explicitly configured data root without symlink escapes.",
            ) from exc
    return resolved


def parse_memory_limit_bytes(limit: str) -> int:
    """Validate and convert DuckDB memory_limit string to integer bytes."""
    if not isinstance(limit, str) or not MEMORY_LIMIT_PATTERN.match(limit):
        raise ConfigError(
            f"Invalid memory_limit '{limit}'.",
            remedy="Use a positive integer with unit MB, GB, MiB, or GiB (e.g., '2GB' or '1024MB').",
        )
    match = re.match(r"^([1-9][0-9]*)(MB|GB|MiB|GiB)$", limit)
    assert match is not None
    qty = int(match.group(1))
    unit = match.group(2)
    multipliers = {
        "MB": 1000**2,
        "GB": 1000**3,
        "MiB": 1024**2,
        "GiB": 1024**3,
    }
    return qty * multipliers[unit]


def _coerce_bool(value: Any, key: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lower = value.strip().lower()
        if lower in {"true", "1", "yes"}:
            return True
        if lower in {"false", "0", "no"}:
            return False
    raise ConfigError(
        f"Setting '{key}' expects a boolean, got {value!r}.",
        remedy=f"Set '{key}' to true or false.",
    )


def _coerce_int(value: Any, key: str, *, min_value: int, max_value: int | None = None) -> int:
    if isinstance(value, bool):
        raise ConfigError(
            f"Setting '{key}' expects an integer, got boolean {value!r}.",
            remedy=f"Provide a plain integer for '{key}'.",
        )
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and re.fullmatch(r"-?[0-9]+", value.strip()):
        parsed = int(value.strip())
    else:
        raise ConfigError(
            f"Setting '{key}' expects an integer, got {value!r}.",
            remedy=f"Provide an integer between {min_value} and {max_value or 'infinity'}.",
        )
    if parsed < min_value or (max_value is not None and parsed > max_value):
        bound = f"{min_value}..{max_value}" if max_value is not None else f">= {min_value}"
        raise ConfigError(
            f"Setting '{key}' value {parsed} is out of allowed range ({bound}).",
            remedy=f"Adjust '{key}' to a value in {bound}.",
        )
    return parsed


def _coerce_float(value: Any, key: str, *, min_value: float) -> float:
    if isinstance(value, bool):
        raise ConfigError(
            f"Setting '{key}' expects a number, got boolean {value!r}.",
            remedy=f"Provide a numeric value >= {min_value} for '{key}'.",
        )
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(
            f"Setting '{key}' expects a number, got {value!r}.",
            remedy=f"Provide a numeric value >= {min_value} for '{key}'.",
        ) from exc
    if parsed != parsed or parsed in (float("inf"), float("-inf")) or parsed < min_value:
        raise ConfigError(
            f"Setting '{key}' must be a finite number >= {min_value}, got {value!r}.",
            remedy=f"Provide a finite number >= {min_value} for '{key}'.",
        )
    return parsed


@dataclass(frozen=True)
class RuntimeSettings:
    """Resolved, validated runtime settings for all CLI and library operations."""

    repo_root: Path
    schema_version: int
    data_root: Path
    memory_limit: str
    duckdb_threads: int
    dbt_threads: int
    spill_dir: Path | None
    disk_floor_gib: float
    disk_reserve_gib: float
    chunk_size: int
    low_memory_warn_mib: int
    dbt_send_anonymous_usage_stats: bool
    dbt_version_check: bool

    @property
    def datasets_root(self) -> Path:
        return self.data_root / "datasets"

    def dataset_dir(self, dataset_id: str) -> Path:
        valid_id = validate_dataset_id(dataset_id)
        return resolve_safe_path(
            valid_id,
            base_dir=self.datasets_root,
            must_stay_within_base=True,
            label="dataset directory",
        )

    def relative_display(self, path: Path) -> str:
        """Format a path relative to repo_root when inside it, avoiding host leakage."""
        resolved = path.resolve()
        try:
            return resolved.relative_to(self.repo_root.resolve()).as_posix()
        except ValueError:
            return path.name

    def to_sanitized_dict(self) -> dict[str, Any]:
        """Serialize non-secret resolved settings for run journals and diagnostics."""
        return {
            "schema_version": self.schema_version,
            "data_root": self.relative_display(self.data_root),
            "memory_limit": self.memory_limit,
            "duckdb_threads": self.duckdb_threads,
            "dbt_threads": self.dbt_threads,
            "spill_dir": self.relative_display(self.spill_dir) if self.spill_dir else None,
            "disk_floor_gib": self.disk_floor_gib,
            "disk_reserve_gib": self.disk_reserve_gib,
            "chunk_size": self.chunk_size,
            "low_memory_warn_mib": self.low_memory_warn_mib,
            "dbt_send_anonymous_usage_stats": self.dbt_send_anonymous_usage_stats,
            "dbt_version_check": self.dbt_version_check,
        }


def _reject_unknown_keys(mapping: Mapping[str, Any], source_label: str) -> None:
    unknown = sorted(set(mapping.keys()) - ALLOWED_CONFIG_KEYS)
    if unknown:
        raise ConfigError(
            f"Unknown configuration key(s) in {source_label}: {', '.join(unknown)}.",
            remedy=f"Use only supported keys: {', '.join(sorted(ALLOWED_CONFIG_KEYS))}.",
        )


def resolve_settings(
    *,
    repo_root: Path | None = None,
    defaults_path: Path | None = None,
    preset_overrides: Mapping[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
    cli_overrides: Mapping[str, Any] | None = None,
) -> RuntimeSettings:
    """Resolve configuration with precedence: CLI > allowlisted env > preset > defaults."""
    root = resolve_repo_root(repo_root)
    cfg_path = defaults_path if defaults_path is not None else (root / "config" / "defaults.yml")
    merged: dict[str, Any] = load_yaml_strict(cfg_path)
    _reject_unknown_keys(merged, str(cfg_path.name))

    if preset_overrides:
        _reject_unknown_keys(preset_overrides, "preset overrides")
        for key, value in preset_overrides.items():
            if value is not None:
                merged[key] = value

    env_map = os.environ if env is None else env
    unknown_env = sorted(
        k for k in env_map if k.startswith("TRAVEL_DWH_") and k not in ENV_VAR_TO_KEY
    )
    if unknown_env:
        raise ConfigError(
            f"Unknown TRAVEL_DWH_* environment variable(s): {', '.join(unknown_env)}.",
            remedy=f"Remove or rename them. Supported variables: {', '.join(sorted(ENV_VAR_TO_KEY))}.",
        )
    for env_name, key in ENV_VAR_TO_KEY.items():
        raw_val = env_map.get(env_name)
        if raw_val is not None and raw_val != "":
            merged[key] = raw_val

    if cli_overrides:
        _reject_unknown_keys(cli_overrides, "CLI overrides")
        for key, value in cli_overrides.items():
            if value is not None:
                merged[key] = value

    schema_version = _coerce_int(merged.get("schema_version", 1), "schema_version", min_value=1, max_value=1)
    raw_data_root = merged.get("data_root", "var")
    if not isinstance(raw_data_root, (str, Path)):
        raise ConfigError(
            f"Setting 'data_root' must be a path string, got {raw_data_root!r}.",
            remedy="Pass a valid filesystem path string for data_root.",
        )
    data_root = resolve_safe_path(
        raw_data_root,
        base_dir=root,
        must_stay_within_base=False,
        label="data_root",
    )

    memory_limit = str(merged.get("memory_limit", "2GB")).strip()
    parse_memory_limit_bytes(memory_limit)

    duckdb_threads = _coerce_int(merged.get("duckdb_threads", 2), "duckdb_threads", min_value=1, max_value=64)
    dbt_threads = _coerce_int(merged.get("dbt_threads", 1), "dbt_threads", min_value=1, max_value=16)

    raw_spill = merged.get("spill_dir")
    spill_dir: Path | None = None
    if raw_spill is not None and str(raw_spill).strip() != "":
        if not isinstance(raw_spill, (str, Path)):
            raise ConfigError(
                f"Setting 'spill_dir' must be a path string or null, got {raw_spill!r}.",
                remedy="Set spill_dir to a valid directory path or null.",
            )
        spill_dir = resolve_safe_path(
            raw_spill,
            base_dir=root,
            must_stay_within_base=False,
            label="spill_dir",
        )

    disk_floor_gib = _coerce_float(merged.get("disk_floor_gib", 3.0), "disk_floor_gib", min_value=0.0)
    reserve_explicit = (
        (cli_overrides is not None and cli_overrides.get("disk_reserve_gib") is not None)
        or (env_map.get("TRAVEL_DWH_DISK_RESERVE_GIB") not in (None, ""))
        or (preset_overrides is not None and preset_overrides.get("disk_reserve_gib") is not None)
    )
    disk_reserve_gib = _coerce_float(merged.get("disk_reserve_gib", 1.0), "disk_reserve_gib", min_value=0.0)
    if disk_floor_gib > 0 and disk_floor_gib < disk_reserve_gib:
        if reserve_explicit:
            raise ConfigError(
                f"disk_floor_gib ({disk_floor_gib}) cannot be smaller than disk_reserve_gib ({disk_reserve_gib}).",
                remedy="Ensure disk_floor_gib >= disk_reserve_gib.",
            )
        disk_reserve_gib = disk_floor_gib

    chunk_size = _coerce_int(merged.get("chunk_size", 10000), "chunk_size", min_value=1, max_value=50000)
    low_memory_warn_mib = _coerce_int(
        merged.get("low_memory_warn_mib", 1024),
        "low_memory_warn_mib",
        min_value=64,
        max_value=1048576,
    )
    dbt_usage = _coerce_bool(
        merged.get("dbt_send_anonymous_usage_stats", False),
        "dbt_send_anonymous_usage_stats",
    )
    dbt_version_check = _coerce_bool(
        merged.get("dbt_version_check", False),
        "dbt_version_check",
    )

    return RuntimeSettings(
        repo_root=root,
        schema_version=schema_version,
        data_root=data_root,
        memory_limit=memory_limit,
        duckdb_threads=duckdb_threads,
        dbt_threads=dbt_threads,
        spill_dir=spill_dir,
        disk_floor_gib=disk_floor_gib,
        disk_reserve_gib=disk_reserve_gib,
        chunk_size=chunk_size,
        low_memory_warn_mib=low_memory_warn_mib,
        dbt_send_anonymous_usage_stats=dbt_usage,
        dbt_version_check=dbt_version_check,
    )
