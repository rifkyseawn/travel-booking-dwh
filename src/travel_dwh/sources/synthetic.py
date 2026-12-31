"""Deterministic counter-based conditional simulator (sim-v2) for synthetic and BTS-linked commercial feeds."""

from __future__ import annotations

import array
import bisect
import csv
import datetime as dt
import hashlib
import json
import os
import shutil
import uuid
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from travel_dwh.config import ConfigError, RuntimeSettings, load_yaml_strict, resolve_repo_root
from travel_dwh.contracts import FEED_NAMES, load_all_feed_contracts
from travel_dwh.identity import (
    SCHEMA_VERSION_V1,
    UTC,
    canonical_json_bytes,
    format_utc_timestamp,
    sha256_canonical,
    sha256_file,
)
from travel_dwh.ingest.landing import BatchDeliveryInput, FeedDeliveryInput
from travel_dwh.ingest.manifest import atomic_write_json

GENERATOR_VERSION = "sim-v2"
UINT64_MAX = (1 << 64) - 1


@dataclass(frozen=True)
class FlightSpec:
    """Normalized flight leg used to seed commercial simulation (synthetic or BTS)."""

    flight_id: str
    flight_date_local: dt.date
    airline_code: str
    flight_no: str
    origin: str
    destination: str
    scheduled_dep_hhmm: str
    cancelled: bool
    diverted: bool
    arr_delay_min: int | None
    arr_del15: bool | None
    base_cents: int
    route_demand_weight: int

    @property
    def outcome(self) -> str:
        if self.cancelled:
            return "CANCELLED"
        if self.diverted:
            return "DIVERTED"
        if self.arr_delay_min is None:
            return "UNKNOWN"
        return "DELAYED" if self.arr_delay_min >= 15 else "ON_TIME"

    def to_csv_row(self) -> list[str]:
        return [
            self.flight_id,
            self.flight_date_local.isoformat(),
            self.airline_code,
            self.flight_no,
            self.origin,
            self.destination,
            self.scheduled_dep_hhmm,
            "true" if self.cancelled else "false",
            "true" if self.diverted else "false",
            "" if self.arr_delay_min is None else str(self.arr_delay_min),
            "" if self.arr_del15 is None else ("true" if self.arr_del15 else "false"),
        ]


@dataclass(frozen=True)
class SimParameters:
    """Validated frozen parameter set for one sim-v2 generation run."""

    preset_name: str
    seed: int
    booking_target: int
    customer_pool: int
    promo_pool: int
    synthetic_legs: int
    promotions_enabled: bool
    late_family_bp: int
    late_refund_bp: int
    raw_config: dict[str, Any]
    is_default_preset: bool = True

    def business_parameters_dict(self) -> dict[str, Any]:
        return {
            "generator_version": GENERATOR_VERSION,
            "preset": self.preset_name,
            "booking_target": self.booking_target,
            "customer_pool": self.customer_pool,
            "promo_pool": self.promo_pool,
            "synthetic_legs": self.synthetic_legs,
            "promotions_enabled": self.promotions_enabled,
            "late_family_bp": self.late_family_bp,
            "late_refund_bp": self.late_refund_bp,
            "calendar_period": self.raw_config["default_period"],
            "batch_a_cutoff_utc": self.raw_config["calendar"]["batch_a_cutoff_utc"],
            "batch_b_cutoff_utc": self.raw_config["calendar"]["batch_b_cutoff_utc"],
        }


@dataclass
class GeneratedDeliveryBundle:
    """Persisted staged A and pending B deliveries with logical hashes and realized distributions."""

    mode: str
    preset_name: str
    seed: int
    base_digest: str
    bundle_dir: Path
    batch_a_dir: Path
    batch_b_dir: Path
    batch_a_delivery: BatchDeliveryInput
    batch_b_delivery: BatchDeliveryInput
    summary: dict[str, Any] = field(default_factory=dict)


def load_presets_config(repo_root: Path | None = None) -> dict[str, Any]:
    """Load and strictly validate config/presets.yml."""
    root = repo_root if repo_root is not None else resolve_repo_root()
    path = root / "config" / "presets.yml"
    raw = load_yaml_strict(path)
    if raw.get("schema_version") != 1 or raw.get("generator_version") != GENERATOR_VERSION:
        raise ConfigError(f"Unsupported presets.yml version/generator in '{path}'.")

    # Validate basis-point bounds [0, 10000] and probability sums.
    fd = raw["flight_disruption_bp"]
    base_sum = (
        int(fd["cancelled_base"])
        + int(fd["diverted_base"])
        + int(fd["unknown_base"])
        + int(fd["delayed_base"])
    )
    high_sum = base_sum + int(fd["high_demand_cancelled_add"]) + int(fd["high_demand_delayed_add"])
    if base_sum > 10000 or high_sum > 10000:
        raise ConfigError("Flight disruption basis-point probabilities exceed 10000.")

    pr = raw["pricing"]
    max_redeem = (
        int(pr["redeem_base_bp"])
        + int(pr["redeem_campaign_add_bp"])
        + int(pr["redeem_gold_add_bp"])
    )
    if not (0 <= max_redeem <= 10000):
        raise ConfigError(f"Adjusted promo redeem probability {max_redeem} outside [0, 10000].")

    for seg_name, seg in raw["segments"].items():
        if int(seg["account_weight"]) <= 0:
            raise ConfigError(f"Segment '{seg_name}' account_weight must be positive.")
        if not (0 <= int(seg["card_share_bp"]) <= 10000):
            raise ConfigError(f"Segment '{seg_name}' card_share_bp out of [0, 10000].")
        if not (0 <= int(seg["upgrade_bp"]) <= 10000):
            raise ConfigError(f"Segment '{seg_name}' upgrade_bp out of [0, 10000].")
        if any(int(w) <= 0 for w in seg["lead_bucket_weights"]):
            raise ConfigError(f"Segment '{seg_name}' lead_bucket_weights must be positive.")

    return raw


def resolve_sim_parameters(
    *,
    preset: str = "small",
    seed: int = 42,
    repo_root: Path | None = None,
    booking_target: int | None = None,
    customer_pool: int | None = None,
    promo_pool: int | None = None,
    synthetic_legs: int | None = None,
    promotions_enabled: bool | None = None,
    late_family_bp: int | None = None,
    late_refund_bp: int | None = None,
    external_flights_mode: bool = False,
) -> SimParameters:
    """Resolve and strictly validate simulator parameters from presets.yml plus optional overrides."""
    if isinstance(seed, bool) or not isinstance(seed, int) or not (0 <= seed <= UINT64_MAX):
        raise ConfigError(f"seed must be an unsigned 64-bit integer [0, {UINT64_MAX}], got {seed!r}.")

    raw = load_presets_config(repo_root)
    presets = raw["presets"]
    if preset not in presets:
        raise ConfigError(f"Unknown preset '{preset}'. Allowed: {sorted(presets.keys())}.")
    p_cfg = presets[preset]
    bounds = raw["bounds"]

    eff_bookings = int(p_cfg["booking_target"] if booking_target is None else booking_target)
    eff_customers = int(p_cfg["customer_pool"] if customer_pool is None else customer_pool)
    eff_promos_enabled = bool(
        p_cfg["promotions_enabled"] if promotions_enabled is None else promotions_enabled
    )
    eff_promos = int(
        (0 if not eff_promos_enabled else p_cfg["promo_pool"])
        if promo_pool is None
        else promo_pool
    )
    eff_legs = int(p_cfg["synthetic_legs"] if synthetic_legs is None else synthetic_legs)
    eff_late_fam = int(
        raw["late_delivery"]["late_family_bp"] if late_family_bp is None else late_family_bp
    )
    eff_late_ref = int(
        raw["late_delivery"]["late_refund_bp"] if late_refund_bp is None else late_refund_bp
    )

    if not (bounds["booking_target_min"] <= eff_bookings <= bounds["booking_target_max"]):
        raise ConfigError(f"booking_target {eff_bookings} outside allowed bounds.")
    if not (bounds["customer_pool_min"] <= eff_customers <= bounds["customer_pool_max"]):
        raise ConfigError(f"customer_pool {eff_customers} outside allowed bounds.")
    if eff_promos_enabled:
        if not (bounds["promo_pool_enabled_min"] <= eff_promos <= bounds["promo_pool_max"]):
            raise ConfigError(
                f"promo_pool {eff_promos} must be in [{bounds['promo_pool_enabled_min']}, "
                f"{bounds['promo_pool_max']}] when promotions are enabled."
            )
    else:
        if eff_promos != 0:
            raise ConfigError("promo_pool must be 0 when promotions are disabled.")
    if not external_flights_mode:
        if not (bounds["synthetic_legs_min"] <= eff_legs <= bounds["synthetic_legs_max"]):
            raise ConfigError(f"synthetic_legs {eff_legs} outside allowed bounds.")
    if not (0 <= eff_late_fam <= 10000):
        raise ConfigError(f"late_family_bp {eff_late_fam} outside [0, 10000].")
    if not (0 <= eff_late_ref <= 10000):
        raise ConfigError(f"late_refund_bp {eff_late_ref} outside [0, 10000].")

    is_default = (
        booking_target is None
        and customer_pool is None
        and promo_pool is None
        and synthetic_legs is None
        and promotions_enabled is None
        and late_family_bp is None
        and late_refund_bp is None
    )
    return SimParameters(
        preset_name=preset,
        seed=seed,
        booking_target=eff_bookings,
        customer_pool=eff_customers,
        promo_pool=eff_promos,
        synthetic_legs=eff_legs,
        promotions_enabled=eff_promos_enabled,
        late_family_bp=eff_late_fam,
        late_refund_bp=eff_late_ref,
        raw_config=raw,
        is_default_preset=is_default,
    )


# ---------------------------------------------------------------------------
# Pure deterministic counter-based SHA-256 draw primitives (docs/sources.md)
# ---------------------------------------------------------------------------


def sim_draw_u64(
    seed: int,
    feed: str,
    ordinal: int | str,
    field_name: str,
    index: int = 0,
) -> int:
    """Return unsigned 64-bit integer from the first 8 big-endian bytes of SHA-256 over canonical JSON array."""
    payload = canonical_json_bytes(
        [GENERATOR_VERSION, seed, feed, ordinal, field_name, index],
        allow_float=False,
    )
    digest = hashlib.sha256(payload).digest()
    return int.from_bytes(digest[:8], "big", signed=False)


def sim_choice(
    seed: int,
    feed: str,
    ordinal: int | str,
    field_name: str,
    slots: int,
    index: int = 0,
) -> int:
    """Zero-based exact integer choice in [0, slots - 1]: floor(u * slots / 2^64)."""
    if slots <= 0:
        raise ValueError(f"slots must be positive, got {slots}")
    u = sim_draw_u64(seed, feed, ordinal, field_name, index)
    return (u * slots) >> 64


def sim_int_inclusive(
    seed: int,
    feed: str,
    ordinal: int | str,
    field_name: str,
    low: int,
    high: int,
    index: int = 0,
) -> int:
    """Uniform exact integer draw in inclusive interval [low, high]."""
    if high < low:
        raise ValueError(f"Invalid inclusive range [{low}, {high}]")
    span = high - low + 1
    return low + sim_choice(seed, feed, ordinal, field_name, span, index)


def sim_prob_bp(
    seed: int,
    feed: str,
    ordinal: int | str,
    field_name: str,
    bp: int,
    index: int = 0,
) -> bool:
    """Bernoulli trial with integer basis-point probability bp / 10000."""
    if bp <= 0:
        return False
    if bp >= 10000:
        return True
    return sim_choice(seed, feed, ordinal, field_name, 10000, index) < bp


def sim_weighted_choice(
    seed: int,
    feed: str,
    ordinal: int | str,
    field_name: str,
    weights: Sequence[int],
    index: int = 0,
) -> int:
    """Exact weighted choice picking the first index whose cumulative weight is strictly greater than slot."""
    total = sum(weights)
    if total <= 0:
        raise ValueError("Weighted choice requires positive total weight.")
    slot = sim_choice(seed, feed, ordinal, field_name, total, index)
    cum = 0
    for idx, w in enumerate(weights):
        cum += w
        if cum > slot:
            return idx
    return len(weights) - 1


def bts_route_base_fare(seed: int, origin: str, destination: str) -> tuple[int, int]:
    """Return (base_cents, demand_weight) for a directional route in BTS mode per docs/sources.md."""
    key = (origin.upper(), destination.upper())
    recognized: dict[tuple[str, str], tuple[int, int]] = {
        ("JFK", "ORD"): (21000, 140),
        ("ORD", "BOS"): (16000, 100),
        ("LAX", "SEA"): (18500, 130),
        ("SEA", "LAX"): (17500, 90),
    }
    if key in recognized:
        return recognized[key]
    route_ordinal = f"{key[0]}\u2192{key[1]}"
    u = sim_draw_u64(seed, "flights", route_ordinal, "route_fare", 0)
    base_cents = 12000 + ((u * 20001) >> 64)
    return base_cents, 100


def compute_synthetic_base_digest(params: SimParameters) -> str:
    """Compute immutable base digest over the sim-v2 schedule specification and preset bounds."""
    return sha256_canonical(
        [
            "synthetic_schedule_v2",
            params.raw_config["routes"],
            params.raw_config["departure_times_hhmm"],
            params.raw_config["flight_disruption_bp"],
            params.synthetic_legs,
            params.raw_config["default_period"],
        ]
    )


def _parse_iso_utc(text: str) -> dt.datetime:
    body = text[:-1] if text.endswith("Z") else text
    return dt.datetime.fromisoformat(body).replace(tzinfo=UTC)


def _format_ts_whole(ts: dt.datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_synthetic_flights(params: SimParameters) -> list[FlightSpec]:
    """Generate deterministic January 2025 synthetic scheduled legs per docs/sources.md."""
    raw = params.raw_config
    residue_map: dict[int, dict[str, Any]] = {}
    for entry in raw["routes"]:
        for r in entry["residues"]:
            residue_map[int(r)] = entry

    dep_times: list[str] = list(raw["departure_times_hhmm"])
    high_days: set[int] = {int(d) for d in raw["calendar"]["high_demand_days"]}
    fd = raw["flight_disruption_bp"]

    base_weights = [
        int(fd["cancelled_base"]),
        int(fd["diverted_base"]),
        int(fd["unknown_base"]),
        int(fd["delayed_base"]),
        10000
        - (
            int(fd["cancelled_base"])
            + int(fd["diverted_base"])
            + int(fd["unknown_base"])
            + int(fd["delayed_base"])
        ),
    ]
    high_weights = [
        int(fd["cancelled_base"]) + int(fd["high_demand_cancelled_add"]),
        int(fd["diverted_base"]),
        int(fd["unknown_base"]),
        int(fd["delayed_base"]) + int(fd["high_demand_delayed_add"]),
        10000
        - (
            int(fd["cancelled_base"])
            + int(fd["high_demand_cancelled_add"])
            + int(fd["diverted_base"])
            + int(fd["unknown_base"])
            + int(fd["delayed_base"])
            + int(fd["high_demand_delayed_add"])
        ),
    ]

    flights: list[FlightSpec] = []
    for ordinal in range(1, params.synthetic_legs + 1):
        day_num = ((ordinal - 1) % 31) + 1
        service_idx = (ordinal - 1) // 31
        route = residue_map[service_idx % 10]
        flight_id = f"F{ordinal:08d}"
        flight_date = dt.date(2025, 1, day_num)
        flight_no = f"{service_idx + 1:04d}"
        sched_hhmm = dep_times[service_idx % len(dep_times)]

        weights = high_weights if day_num in high_days else base_weights
        outcome_idx = sim_weighted_choice(params.seed, "flights", ordinal, "disruption", weights, 0)
        cancelled = outcome_idx == 0
        diverted = outcome_idx == 1
        arr_delay_min: int | None = None
        arr_del15: bool | None = None
        if outcome_idx == 3:
            arr_delay_min = sim_int_inclusive(
                params.seed,
                "flights",
                ordinal,
                "arr_delay_min",
                int(fd["delayed_min_minutes"]),
                int(fd["delayed_max_minutes"]),
                0,
            )
            arr_del15 = True
        elif outcome_idx == 4:
            arr_delay_min = sim_int_inclusive(
                params.seed,
                "flights",
                ordinal,
                "arr_delay_min",
                int(fd["on_time_min_minutes"]),
                int(fd["on_time_max_minutes"]),
                0,
            )
            arr_del15 = False

        flights.append(
            FlightSpec(
                flight_id=flight_id,
                flight_date_local=flight_date,
                airline_code=str(route["airline_code"]),
                flight_no=flight_no,
                origin=str(route["origin"]),
                destination=str(route["destination"]),
                scheduled_dep_hhmm=sched_hhmm,
                cancelled=cancelled,
                diverted=diverted,
                arr_delay_min=arr_delay_min,
                arr_del15=arr_del15,
                base_cents=int(route["base_cents"]),
                route_demand_weight=int(route["demand_weight"]),
            )
        )
    return flights


def _write_csv_header(path: Path, columns: Sequence[str]) -> tuple[Any, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("w", encoding="utf-8", newline="")
    writer = csv.writer(handle, lineterminator="\n")
    writer.writerow(columns)
    return handle, writer


def _insert_replay_payment_ordered(
    b_payments_path: Path,
    header: Sequence[str],
    replay_row: list[str],
) -> None:
    """Stream-merge a single replay payment row into B's payments.csv in binary payment_id order (O(1) memory)."""
    tmp_path = b_payments_path.parent / f".payments.tmp_{uuid.uuid4().hex}.csv"
    replay_id = replay_row[0]
    inserted = False
    with (
        b_payments_path.open("r", encoding="utf-8", newline="") as src,
        tmp_path.open("w", encoding="utf-8", newline="") as dst,
    ):
        reader = csv.reader(src)
        writer = csv.writer(dst, lineterminator="\n")
        src_header = next(reader, None)
        writer.writerow(src_header if src_header is not None else list(header))
        for row in reader:
            if not inserted and row[0] > replay_id:
                writer.writerow(replay_row)
                inserted = True
            writer.writerow(row)
        if not inserted:
            writer.writerow(replay_row)
    os.replace(tmp_path, b_payments_path)


def _move_forced_refund_a_to_b(
    a_refunds_path: Path,
    b_refunds_path: Path,
    header: Sequence[str],
    target_refund_id: str,
) -> bool:
    """Move exactly one refund row (lowest eligible refund_id) from A to B in O(1) memory."""
    tmp_a = a_refunds_path.parent / f".refunds_a.tmp_{uuid.uuid4().hex}.csv"
    moved_row: list[str] | None = None
    with (
        a_refunds_path.open("r", encoding="utf-8", newline="") as src,
        tmp_a.open("w", encoding="utf-8", newline="") as dst,
    ):
        reader = csv.reader(src)
        writer = csv.writer(dst, lineterminator="\n")
        src_header = next(reader, None)
        writer.writerow(src_header if src_header is not None else list(header))
        for row in reader:
            if moved_row is None and row[0] == target_refund_id:
                moved_row = row
                continue
            writer.writerow(row)
    os.replace(tmp_a, a_refunds_path)

    if moved_row is None:
        return False

    tmp_b = b_refunds_path.parent / f".refunds_b.tmp_{uuid.uuid4().hex}.csv"
    inserted = False
    with (
        b_refunds_path.open("r", encoding="utf-8", newline="") as src,
        tmp_b.open("w", encoding="utf-8", newline="") as dst,
    ):
        reader = csv.reader(src)
        writer = csv.writer(dst, lineterminator="\n")
        src_header = next(reader, None)
        writer.writerow(src_header if src_header is not None else list(header))
        for row in reader:
            if not inserted and row[0] > target_refund_id:
                writer.writerow(moved_row)
                inserted = True
            writer.writerow(row)
        if not inserted:
            writer.writerow(moved_row)
    os.replace(tmp_b, b_refunds_path)
    return True


def _build_delivery_input_from_staged_dir(
    *,
    batch_dir: Path,
    batch_id: str,
    cutoff_utc: dt.datetime,
    received_at_utc: dt.datetime,
    period_start: dt.date,
    period_end: dt.date,
    flight_source_system: str,
    commercial_source_system: str,
    flight_source_url: str | None = None,
    flight_accessed_on: dt.date | None = None,
    flight_acquisition_hash: str | None = None,
) -> BatchDeliveryInput:
    feeds: dict[str, FeedDeliveryInput] = {}
    for feed in FEED_NAMES:
        is_flights = feed == "flights"
        feeds[feed] = FeedDeliveryInput(
            feed=feed,
            source_system=flight_source_system if is_flights else commercial_source_system,
            source_files=(batch_dir / f"{feed}.csv",),
            scheduled_at_utc=cutoff_utc,
            delivered_at_utc=cutoff_utc,
            period_start=period_start,
            period_end=period_end,
            default_received_at_utc=received_at_utc,
            source_url=flight_source_url if is_flights else None,
            accessed_on=flight_accessed_on if is_flights else None,
            acquisition_hash=flight_acquisition_hash if is_flights else None,
        )
    return BatchDeliveryInput(
        batch_id=batch_id,
        cutoff_utc=cutoff_utc,
        feeds=feeds,
        replaces_batch_id=None,
    )


def generate_commercial_deliveries(
    *,
    params: SimParameters,
    output_dir: Path,
    settings: RuntimeSettings,
    mode: str = "synthetic",
    external_flights: Sequence[FlightSpec] | None = None,
    flight_source_system: str = "SIMULATOR",
    external_base_digest: str | None = None,
    flight_source_url: str | None = None,
    flight_accessed_on: dt.date | None = None,
    flight_acquisition_hash: str | None = None,
    period_start_override: dt.date | None = None,
    period_end_override: dt.date | None = None,
) -> GeneratedDeliveryBundle:
    """Generate immutable ordered A and pending B CSV deliveries strictly per sim-v2 policy.

    Streams bookings in bounded chunks of `settings.chunk_size` so output bytes are 100% invariant
    to chunk_size while memory stays bounded.
    """
    if mode not in {"synthetic", "bts"}:
        raise ConfigError(f"Unsupported simulator mode '{mode}'.")
    if mode == "bts" and (external_flights is None or len(external_flights) < 2):
        raise ConfigError("BTS mode requires at least 2 preflighted external flights.")

    contracts = load_all_feed_contracts()
    raw = params.raw_config
    cal = raw["calendar"]
    period_start = period_start_override or dt.date.fromisoformat(cal["period_start"])
    period_end = period_end_override or dt.date.fromisoformat(cal["period_end"])
    a_cutoff = _parse_iso_utc(cal["batch_a_cutoff_utc"])
    a_received = _parse_iso_utc(cal["batch_a_received_at_utc"])
    b_cutoff = _parse_iso_utc(cal["batch_b_cutoff_utc"])
    b_received = _parse_iso_utc(cal["batch_b_received_at_utc"])

    base_digest = (
        external_base_digest
        if external_base_digest is not None
        else compute_synthetic_base_digest(params)
    )

    # 1) Build or adopt scheduled legs and reserve highest binary flight_id as unbooked control!
    all_flights = (
        list(external_flights)
        if external_flights is not None
        else generate_synthetic_flights(params)
    )
    flights_sorted = sorted(all_flights, key=lambda f: f.flight_id)
    unbooked_control_flight = flights_sorted[-1]
    bookable_flights = flights_sorted[:-1]

    # Build O(N) compact 64-bit cumulative demand weight array for O(log N) binary-search selection.
    df = raw["demand_factors"]
    peak_1_5 = {int(d) for d in cal["peak_demand_days_jan1_5"]}
    peak_17_20 = {int(d) for d in cal["peak_demand_days_jan17_20"]}
    high_days = {int(d) for d in cal["high_demand_days"]}

    cum_weights = array.array("Q")
    running_weight = 0
    for f in bookable_flights:
        day = f.flight_date_local.day
        if day in peak_1_5:
            season_f = int(df["season_jan1_5"])
        elif day in peak_17_20:
            season_f = int(df["season_jan17_20"])
        else:
            season_f = int(df["season_default"])
        wd = f.flight_date_local.isoweekday()
        if wd in (5, 7):
            wd_f = int(df["weekday_fri_sun"])
        elif wd == 6:
            wd_f = int(df["weekday_sat"])
        else:
            wd_f = int(df["weekday_mon_thu"])
        running_weight += f.route_demand_weight * season_f * wd_f
        cum_weights.append(running_weight)
    total_flight_weight = running_weight

    # 2) Build customer pools by segment + upgrade bitset (compact memory even for 100k customers).
    seg_cfg = raw["segments"]
    seg_names = ("occasional", "regular", "frequent")
    seg_digit_to_idx: dict[int, int] = {}
    for s_idx, s_name in enumerate(seg_names):
        for digit in seg_cfg[s_name]["digits"]:
            seg_digit_to_idx[int(digit)] = s_idx

    seg_pools: list[list[int]] = [[], [], []]
    upgraded_customers: set[int] = set()

    # 3) Build promotion pools (odd = always-on, even = campaign).
    always_on_promos: list[str] = []
    campaign_promos: list[str] = []
    promo_rows: list[list[str]] = []
    for p_ord in range(1, params.promo_pool + 1):
        pid = f"PR{p_ord:08d}"
        if p_ord % 2 == 1:
            always_on_promos.append(pid)
            promo_rows.append([pid, pid, cal["always_on_promo_from_utc"], cal["always_on_promo_to_utc"]])
        else:
            campaign_promos.append(pid)
            promo_rows.append([pid, pid, cal["campaign_promo_from_utc"], cal["campaign_promo_to_utc"]])

    # Stage inside temporary sibling directory and promote atomically when finished.
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage_dir = output_dir.parent / f".sim_stage_{uuid.uuid4().hex[:8]}"
    a_dir = stage_dir / "A"
    b_dir = stage_dir / "B"
    a_dir.mkdir(parents=True, exist_ok=True)
    b_dir.mkdir(parents=True, exist_ok=True)

    handles: list[Any] = []
    try:
        a_writers: dict[str, Any] = {}
        b_writers: dict[str, Any] = {}
        for feed in FEED_NAMES:
            cols = contracts[feed].column_names
            ah, aw = _write_csv_header(a_dir / f"{feed}.csv", cols)
            bh, bw = _write_csv_header(b_dir / f"{feed}.csv", cols)
            handles.extend([ah, bh])
            a_writers[feed] = aw
            b_writers[feed] = bw

        # Write flights.csv (in deterministic ordinal / binary flight_id order to A; B stays header-only).
        for f in flights_sorted:
            a_writers["flights"].writerow(f.to_csv_row())

        # Write customer_versions.csv (to A; B stays header-only).
        cv_count = 0
        init_eff = cal["customer_initial_effective_utc"]
        upg_eff = cal["customer_upgrade_effective_utc"]
        for c_ord in range(1, params.customer_pool + 1):
            s_idx = seg_digit_to_idx[c_ord % 10]
            seg_pools[s_idx].append(c_ord)
            cid = f"C{c_ord:08d}"
            a_writers["customer_versions"].writerow([cid, init_eff, "BASIC", "US"])
            cv_count += 1
            upg_bp = int(seg_cfg[seg_names[s_idx]]["upgrade_bp"])
            if sim_prob_bp(params.seed, "customer_versions", c_ord, "upgrade", upg_bp, 0):
                upgraded_customers.add(c_ord)
                a_writers["customer_versions"].writerow([cid, upg_eff, "GOLD", "US"])
                cv_count += 1

        # Write promotions.csv (to A; B stays header-only).
        for prow in promo_rows:
            a_writers["promotions"].writerow(prow)

        # Precompute segment sampling weights and lookup parameters.
        seg_weights = [
            len(seg_pools[i]) * int(seg_cfg[seg_names[i]]["account_weight"]) for i in range(3)
        ]
        seg_lead_weights = [list(seg_cfg[s]["lead_bucket_weights"]) for s in seg_names]
        seg_card_bp = [int(seg_cfg[s]["card_share_bp"]) for s in seg_names]
        seg_wd_pref = [int(seg_cfg[s]["weekday_pref"]) for s in seg_names]
        seg_we_pref = [int(seg_cfg[s]["weekend_pref"]) for s in seg_names]

        lead_buckets = [
            (int(lb["min_days"]), int(lb["max_days"]), int(lb["fare_factor"]))
            for lb in raw["lead_buckets"]
        ]
        pr_cfg = raw["pricing"]
        pay_cfg = raw["payments_and_refunds"]
        claim_bp_map = {k: int(v) for k, v in pay_cfg["claim_bp"].items()}
        claim_res_map = {k: (int(v[0]), int(v[1])) for k, v in pay_cfg["claim_res_hours"].items()}

        camp_start_date = dt.date(2024, 12, 10)
        camp_end_date = dt.date(2024, 12, 24)
        upg_ts_utc = _parse_iso_utc(upg_eff)

        # Counters & tracking for summary and B replay / forced coverage.
        stats: Counter[str] = Counter()
        segment_counts: Counter[str] = Counter()
        outcome_booking_counts: Counter[str] = Counter()
        outcome_refund_counts: Counter[str] = Counter()
        first_succeeded_a_payment_row: list[str] | None = None
        first_eligible_a_refund_id: str | None = None
        deferred_refund_count = 0

        # Stream bookings in bounded chunks of settings.chunk_size!
        chunk_sz = max(1, int(settings.chunk_size))
        for chunk_start in range(1, params.booking_target + 1, chunk_sz):
            chunk_end = min(params.booking_target, chunk_start + chunk_sz - 1)
            for b_ord in range(chunk_start, chunk_end + 1):
                bid = f"B{b_ord:08d}"

                # Step 3a: Select segment and customer account.
                s_idx = sim_weighted_choice(params.seed, "bookings", b_ord, "segment", seg_weights, 0)
                segment_counts[seg_names[s_idx]] += 1
                pool = seg_pools[s_idx]
                c_ord = pool[sim_choice(params.seed, "bookings", b_ord, "customer_id", len(pool), 0)]
                cid = f"C{c_ord:08d}"

                # Step 3b: Select flight via binary search over cumulative demand weights (never reading outcomes!).
                f_slot = sim_choice(params.seed, "bookings", b_ord, "flight_id", total_flight_weight, 0)
                f_idx = bisect.bisect_right(cum_weights, f_slot)
                if f_idx >= len(bookable_flights):
                    f_idx = len(bookable_flights) - 1
                flight = bookable_flights[f_idx]

                # Step 3c: Lead bucket, weighted lead days, booked_at_utc.
                lb_idx = sim_weighted_choice(
                    params.seed, "bookings", b_ord, "lead_bucket", seg_lead_weights[s_idx], 0
                )
                min_d, max_d, lead_fare_factor = lead_buckets[lb_idx]
                day_options = list(range(min_d, max_d + 1))
                day_weights: list[int] = []
                for lead_l in day_options:
                    b_date = flight.flight_date_local - dt.timedelta(days=lead_l)
                    is_we = b_date.isoweekday() in (6, 7)
                    pref = seg_we_pref[s_idx] if is_we else seg_wd_pref[s_idx]
                    in_camp = params.promotions_enabled and (camp_start_date <= b_date < camp_end_date)
                    intensity = int(df["campaign_intensity"]) if in_camp else int(df["non_campaign_intensity"])
                    day_weights.append(pref * intensity)
                chosen_l_idx = sim_weighted_choice(
                    params.seed, "bookings", b_ord, "lead_days", day_weights, 0
                )
                lead_days = day_options[chosen_l_idx]
                book_date = flight.flight_date_local - dt.timedelta(days=lead_days)
                max_minute = 539 if lead_days == 1 else 1429
                book_min = sim_int_inclusive(
                    params.seed, "bookings", b_ord, "booked_at_utc", 0, max_minute, 0
                )
                booked_at = dt.datetime(
                    book_date.year, book_date.month, book_date.day, 0, 0, 0, tzinfo=UTC
                ) + dt.timedelta(minutes=book_min)

                # Step 3d: Pricing & promo redemption using effective tier AT booking!
                tier_at_booking = (
                    "GOLD" if (c_ord in upgraded_customers and booked_at >= upg_ts_utc) else "BASIC"
                )
                in_campaign = camp_start_date <= book_date < camp_end_date
                price_season_f = (
                    int(pr_cfg["season_high_factor"])
                    if flight.flight_date_local.day in high_days
                    else int(pr_cfg["season_base_factor"])
                )
                price_noise = sim_int_inclusive(
                    params.seed,
                    "bookings",
                    b_ord,
                    "price_noise",
                    int(pr_cfg["noise_min"]),
                    int(pr_cfg["noise_max"]),
                    0,
                )
                list_cents = (flight.base_cents * lead_fare_factor * price_season_f * price_noise) // 1_000_000

                promo_id_str = ""
                discount_cents = 0
                if params.promotions_enabled and params.promo_pool >= 2:
                    redeem_bp = (
                        int(pr_cfg["redeem_base_bp"])
                        + (int(pr_cfg["redeem_campaign_add_bp"]) if in_campaign else 0)
                        + (int(pr_cfg["redeem_gold_add_bp"]) if tier_at_booking == "GOLD" else 0)
                    )
                    if sim_prob_bp(params.seed, "bookings", b_ord, "redeem", redeem_bp, 0):
                        active_pool = campaign_promos if in_campaign else always_on_promos
                        p_idx = sim_choice(params.seed, "bookings", b_ord, "promo_id", len(active_pool), 0)
                        promo_id_str = active_pool[p_idx]
                        disc_pct = (
                            int(pr_cfg["campaign_discount_pct"])
                            if in_campaign
                            else int(pr_cfg["always_on_discount_pct"])
                        )
                        discount_cents = (list_cents * disc_pct) // 100
                        stats["promo_redeemed"] += 1
                payable_cents = list_cents - discount_cents

                # Step 4a: Payment attempts & booking lifecycle events.
                method_1 = (
                    "CARD"
                    if sim_prob_bp(params.seed, "bookings", b_ord, "method", seg_card_bp[s_idx], 0)
                    else "WALLET"
                )
                att_1_ts = booked_at + dt.timedelta(minutes=1)
                first_failed = sim_prob_bp(
                    params.seed, "bookings", b_ord, "first_failure", int(pay_cfg["first_failure_bp"]), 0
                )

                b_payments: list[list[str]] = []
                b_events: list[list[str]] = [[f"E{b_ord:08d}-1", bid, _format_ts_whole(booked_at), "CREATED", "1"]]
                succeeded_payment_id: str | None = None
                succeeded_payment_row: list[str] | None = None

                if not first_failed:
                    pid1 = f"P{b_ord:08d}-1"
                    prow1 = [
                        pid1,
                        bid,
                        method_1,
                        _format_ts_whole(att_1_ts),
                        "SUCCEEDED",
                        str(payable_cents),
                        str(payable_cents),
                    ]
                    b_payments.append(prow1)
                    b_events.append([f"E{b_ord:08d}-2", bid, _format_ts_whole(att_1_ts), "PAID", "2"])
                    succeeded_payment_id = pid1
                    succeeded_payment_row = prow1
                    stats["paid_first_try"] += 1
                else:
                    b_payments.append(
                        [
                            f"P{b_ord:08d}-1",
                            bid,
                            method_1,
                            _format_ts_whole(att_1_ts),
                            "FAILED",
                            str(payable_cents),
                            "0",
                        ]
                    )
                    stats["first_attempt_failed"] += 1
                    do_retry = sim_prob_bp(
                        params.seed, "bookings", b_ord, "retry", int(pay_cfg["retry_bp"]), 0
                    )
                    if do_retry:
                        stats["retried"] += 1
                        method_2 = "WALLET" if method_1 == "CARD" else "CARD"
                        att_2_ts = booked_at + dt.timedelta(minutes=2)
                        retry_ok = sim_prob_bp(
                            params.seed,
                            "bookings",
                            b_ord,
                            "retry_success",
                            int(pay_cfg["retry_success_bp"]),
                            0,
                        )
                        pid2 = f"P{b_ord:08d}-2"
                        if retry_ok:
                            prow2 = [
                                pid2,
                                bid,
                                method_2,
                                _format_ts_whole(att_2_ts),
                                "SUCCEEDED",
                                str(payable_cents),
                                str(payable_cents),
                            ]
                            b_payments.append(prow2)
                            b_events.append(
                                [f"E{b_ord:08d}-2", bid, _format_ts_whole(att_2_ts), "PAID", "2"]
                            )
                            succeeded_payment_id = pid2
                            succeeded_payment_row = prow2
                            stats["retry_succeeded"] += 1
                        else:
                            b_payments.append(
                                [
                                    pid2,
                                    bid,
                                    method_2,
                                    _format_ts_whole(att_2_ts),
                                    "FAILED",
                                    str(payable_cents),
                                    "0",
                                ]
                            )
                            exp_ts = booked_at + dt.timedelta(minutes=10)
                            b_events.append(
                                [f"E{b_ord:08d}-2", bid, _format_ts_whole(exp_ts), "EXPIRED", "2"]
                            )
                            stats["expired"] += 1
                    else:
                        exp_ts = booked_at + dt.timedelta(minutes=10)
                        b_events.append(
                            [f"E{b_ord:08d}-2", bid, _format_ts_whole(exp_ts), "EXPIRED", "2"]
                        )
                        stats["expired"] += 1

                # Step 4b: Consult realized flight outcome ONLY AFTER payment & initial events!
                b_refunds: list[tuple[int, list[str]]] = []  # (req_seq, csv_row)
                if succeeded_payment_id is not None:
                    stats["bookings_paid"] += 1
                    outcome = flight.outcome
                    outcome_booking_counts[outcome] += 1
                    cancel_ts = dt.datetime(
                        flight.flight_date_local.year,
                        flight.flight_date_local.month,
                        flight.flight_date_local.day,
                        9,
                        30,
                        0,
                        tzinfo=UTC,
                    ) - dt.timedelta(days=1)

                    if outcome == "CANCELLED":
                        b_events.append(
                            [f"E{b_ord:08d}-3", bid, _format_ts_whole(cancel_ts), "CANCELLED", "3"]
                        )
                        req_ts = cancel_ts + dt.timedelta(minutes=1)
                        res_h = sim_int_inclusive(
                            params.seed,
                            "refunds",
                            b_ord,
                            "resolution_hours",
                            int(pay_cfg["cancelled_leg_res_hours_min"]),
                            int(pay_cfg["cancelled_leg_res_hours_max"]),
                            1,
                        )
                        res_ts = req_ts + dt.timedelta(hours=res_h)
                        b_refunds.append(
                            (
                                1,
                                [
                                    f"R{b_ord:08d}-1",
                                    succeeded_payment_id,
                                    _format_ts_whole(req_ts),
                                    _format_ts_whole(res_ts),
                                    "SUCCEEDED",
                                    str(payable_cents),
                                ],
                            )
                        )
                        stats["cancelled_leg_refunds"] += 1
                        outcome_refund_counts[outcome] += 1
                    else:
                        vol_bp = (
                            int(pay_cfg["voluntary_cancel_long_bp"])
                            if lead_days >= 15
                            else int(pay_cfg["voluntary_cancel_short_bp"])
                        )
                        if sim_prob_bp(params.seed, "bookings", b_ord, "voluntary_cancel", vol_bp, 0):
                            b_events.append(
                                [f"E{b_ord:08d}-3", bid, _format_ts_whole(cancel_ts), "CANCELLED", "3"]
                            )
                            req_ts = cancel_ts + dt.timedelta(minutes=1)
                            res_h = sim_int_inclusive(
                                params.seed,
                                "refunds",
                                b_ord,
                                "resolution_hours",
                                int(pay_cfg["voluntary_cancel_res_hours_min"]),
                                int(pay_cfg["voluntary_cancel_res_hours_max"]),
                                1,
                            )
                            res_ts = req_ts + dt.timedelta(hours=res_h)
                            ref_amt = (payable_cents * int(pay_cfg["voluntary_cancel_refund_pct"])) // 100
                            b_refunds.append(
                                (
                                    1,
                                    [
                                        f"R{b_ord:08d}-1",
                                        succeeded_payment_id,
                                        _format_ts_whole(req_ts),
                                        _format_ts_whole(res_ts),
                                        "SUCCEEDED",
                                        str(ref_amt),
                                    ],
                                )
                            )
                            stats["voluntary_cancels"] += 1
                            outcome_refund_counts[outcome] += 1
                        else:
                            c_bp = claim_bp_map[outcome]
                            if sim_prob_bp(params.seed, "bookings", b_ord, "claim", c_bp, 0):
                                target_amt = (payable_cents * int(pay_cfg["claim_refund_pct"])) // 100
                                do_split = (
                                    target_amt >= 2
                                    and sim_prob_bp(
                                        params.seed, "bookings", b_ord, "split", int(pay_cfg["split_bp"]), 0
                                    )
                                )
                                if do_split:
                                    half = target_amt // 2
                                    amounts = [half, target_amt - half]
                                    stats["split_claims"] += 1
                                else:
                                    amounts = [target_amt]
                                d_plus_1 = flight.flight_date_local + dt.timedelta(days=1)
                                base_req = dt.datetime(
                                    d_plus_1.year, d_plus_1.month, d_plus_1.day, 0, 0, 0, tzinfo=UTC
                                )
                                r_lo, r_hi = claim_res_map[outcome]
                                any_succ = False
                                for seq_idx, amt in enumerate(amounts, start=1):
                                    req_ts = base_req + dt.timedelta(hours=seq_idx - 1)
                                    r_ok = sim_prob_bp(
                                        params.seed,
                                        "refunds",
                                        b_ord,
                                        "refund_success",
                                        int(pay_cfg["refund_success_bp"]),
                                        seq_idx,
                                    )
                                    res_h = sim_int_inclusive(
                                        params.seed,
                                        "refunds",
                                        b_ord,
                                        "resolution_hours",
                                        r_lo,
                                        r_hi,
                                        seq_idx,
                                    )
                                    res_ts = req_ts + dt.timedelta(hours=res_h)
                                    b_refunds.append(
                                        (
                                            seq_idx,
                                            [
                                                f"R{b_ord:08d}-{seq_idx}",
                                                succeeded_payment_id,
                                                _format_ts_whole(req_ts),
                                                _format_ts_whole(res_ts),
                                                "SUCCEEDED" if r_ok else "FAILED",
                                                str(amt),
                                            ],
                                        )
                                    )
                                    if r_ok:
                                        any_succ = True
                                    else:
                                        stats["refund_requests_failed"] += 1
                                stats["service_claims"] += 1
                                if any_succ:
                                    outcome_refund_counts[outcome] += 1

                # Step 5: Assign logical receipts (A vs B) — booking ordinal 1 always stays in A!
                is_late_family = (
                    b_ord >= 2
                    and sim_prob_bp(
                        params.seed, "bookings", b_ord, "late_family", params.late_family_bp, 0
                    )
                )
                booking_row = [
                    bid,
                    cid,
                    flight.flight_id,
                    promo_id_str,
                    _format_ts_whole(booked_at),
                    str(list_cents),
                    str(discount_cents),
                    str(payable_cents),
                    "USD",
                ]

                if is_late_family:
                    stats["late_families_b"] += 1
                    b_writers["bookings"].writerow(booking_row)
                    for prow in b_payments:
                        b_writers["payments"].writerow(prow)
                    for erow in b_events:
                        b_writers["booking_events"].writerow(erow)
                    for _, rrow in b_refunds:
                        b_writers["refunds"].writerow(rrow)
                else:
                    stats["bookings_a"] += 1
                    a_writers["bookings"].writerow(booking_row)
                    for prow in b_payments:
                        a_writers["payments"].writerow(prow)
                    for erow in b_events:
                        a_writers["booking_events"].writerow(erow)
                    if succeeded_payment_row is not None and first_succeeded_a_payment_row is None:
                        first_succeeded_a_payment_row = succeeded_payment_row
                    for seq_idx, rrow in b_refunds:
                        if first_eligible_a_refund_id is None:
                            first_eligible_a_refund_id = rrow[0]
                        defer_ref = sim_prob_bp(
                            params.seed, "refunds", b_ord, "late_refund", params.late_refund_bp, seq_idx
                        )
                        if defer_ref:
                            b_writers["refunds"].writerow(rrow)
                            deferred_refund_count += 1
                        else:
                            a_writers["refunds"].writerow(rrow)

                stats["bookings_total"] += 1
                stats["payments_total"] += len(b_payments)
                stats["events_total"] += len(b_events)
                stats["refunds_total"] += len(b_refunds)

    finally:
        for h in handles:
            h.close()

    # Post-stream B finalization:
    # 1) Seed 42 default forced late-refund coverage if 0 selected naturally.
    forced_late_refund = False
    if (
        params.seed == 42
        and params.is_default_preset
        and deferred_refund_count == 0
        and first_eligible_a_refund_id is not None
    ):
        forced_late_refund = _move_forced_refund_a_to_b(
            a_dir / "refunds.csv",
            b_dir / "refunds.csv",
            contracts["refunds"].column_names,
            first_eligible_a_refund_id,
        )
        if forced_late_refund:
            deferred_refund_count = 1

    # 2) Replay first successful A payment in binary ID order in B without altering business fields!
    replayed_payment_id: str | None = None
    if first_succeeded_a_payment_row is not None:
        _insert_replay_payment_ordered(
            b_dir / "payments.csv",
            contracts["payments"].column_names,
            first_succeeded_a_payment_row,
        )
        replayed_payment_id = first_succeeded_a_payment_row[0]

    # Write delivery.json descriptors and logical file digests for both A and B.
    file_digests: dict[str, dict[str, str]] = {"A": {}, "B": {}}
    for b_label, b_path, c_ts, r_ts in (
        ("A", a_dir, a_cutoff, a_received),
        ("B", b_dir, b_cutoff, b_received),
    ):
        for feed in FEED_NAMES:
            file_digests[b_label][feed] = sha256_file(b_path / f"{feed}.csv")
        atomic_write_json(
            b_path / "delivery.json",
            {
                "schema_version": SCHEMA_VERSION_V1,
                "batch_id": b_label,
                "mode": mode,
                "generator_version": GENERATOR_VERSION,
                "seed": params.seed,
                "preset": params.preset_name,
                "cutoff_utc": format_utc_timestamp(c_ts),
                "scheduled_at_utc": format_utc_timestamp(c_ts),
                "delivered_at_utc": format_utc_timestamp(c_ts),
                "received_at_utc": format_utc_timestamp(r_ts),
                "period_start": period_start.isoformat(),
                "period_end": period_end.isoformat(),
                "flight_source_system": flight_source_system,
                "commercial_source_system": "SIMULATOR",
            },
        )

    logical_bundle_digest = sha256_canonical(["sim_v2_bundle", file_digests])
    summary: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION_V1,
        "generator_version": GENERATOR_VERSION,
        "mode": mode,
        "preset": params.preset_name,
        "seed": params.seed,
        "base_digest": base_digest,
        "logical_bundle_digest": logical_bundle_digest,
        "unbooked_control_flight_id": unbooked_control_flight.flight_id,
        "flights_total": len(flights_sorted),
        "customer_pool": params.customer_pool,
        "customer_versions_total": cv_count,
        "upgraded_customers": len(upgraded_customers),
        "promo_pool": params.promo_pool,
        "counts": dict(stats),
        "segment_bookings": dict(segment_counts),
        "outcome_paid_bookings": dict(outcome_booking_counts),
        "outcome_refunded_bookings": dict(outcome_refund_counts),
        "deferred_late_refunds_b": deferred_refund_count,
        "forced_late_refund_coverage": forced_late_refund,
        "replayed_a_payment_id_in_b": replayed_payment_id,
        "missing_replay_coverage": replayed_payment_id is None,
        "file_sha256": file_digests,
    }
    atomic_write_json(stage_dir / "generation_summary.json", summary)

    # Atomically place completed bundle into output_dir (replace if regenerating disposable dir).
    if output_dir.exists():
        shutil.rmtree(output_dir)
    os.replace(stage_dir, output_dir)

    final_a_dir = output_dir / "A"
    final_b_dir = output_dir / "B"
    return GeneratedDeliveryBundle(
        mode=mode,
        preset_name=params.preset_name,
        seed=params.seed,
        base_digest=base_digest,
        bundle_dir=output_dir,
        batch_a_dir=final_a_dir,
        batch_b_dir=final_b_dir,
        batch_a_delivery=_build_delivery_input_from_staged_dir(
            batch_dir=final_a_dir,
            batch_id="A",
            cutoff_utc=a_cutoff,
            received_at_utc=a_received,
            period_start=period_start,
            period_end=period_end,
            flight_source_system=flight_source_system,
            commercial_source_system="SIMULATOR",
            flight_source_url=flight_source_url,
            flight_accessed_on=flight_accessed_on,
            flight_acquisition_hash=flight_acquisition_hash,
        ),
        batch_b_delivery=_build_delivery_input_from_staged_dir(
            batch_dir=final_b_dir,
            batch_id="B",
            cutoff_utc=b_cutoff,
            received_at_utc=b_received,
            period_start=period_start,
            period_end=period_end,
            flight_source_system=flight_source_system,
            commercial_source_system="SIMULATOR",
            flight_source_url=flight_source_url,
            flight_accessed_on=flight_accessed_on,
            flight_acquisition_hash=flight_acquisition_hash,
        ),
        summary=summary,
    )


def load_staged_delivery_bundle(
    *,
    bundle_dir: Path,
    flight_source_url: str | None = None,
    flight_accessed_on: dt.date | None = None,
    flight_acquisition_hash: str | None = None,
) -> GeneratedDeliveryBundle:
    """Reload a previously persisted A/B delivery bundle from disk without redrawing."""
    summary_path = bundle_dir / "generation_summary.json"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing persisted generation summary at '{summary_path}'.")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    a_dir = bundle_dir / "A"
    b_dir = bundle_dir / "B"
    a_meta = json.loads((a_dir / "delivery.json").read_text(encoding="utf-8"))
    b_meta = json.loads((b_dir / "delivery.json").read_text(encoding="utf-8"))
    return GeneratedDeliveryBundle(
        mode=str(summary["mode"]),
        preset_name=str(summary["preset"]),
        seed=int(summary["seed"]),
        base_digest=str(summary["base_digest"]),
        bundle_dir=bundle_dir,
        batch_a_dir=a_dir,
        batch_b_dir=b_dir,
        batch_a_delivery=_build_delivery_input_from_staged_dir(
            batch_dir=a_dir,
            batch_id="A",
            cutoff_utc=_parse_iso_utc(a_meta["cutoff_utc"]),
            received_at_utc=_parse_iso_utc(a_meta["received_at_utc"]),
            period_start=dt.date.fromisoformat(a_meta["period_start"]),
            period_end=dt.date.fromisoformat(a_meta["period_end"]),
            flight_source_system=str(a_meta["flight_source_system"]),
            commercial_source_system=str(a_meta["commercial_source_system"]),
            flight_source_url=flight_source_url,
            flight_accessed_on=flight_accessed_on,
            flight_acquisition_hash=flight_acquisition_hash,
        ),
        batch_b_delivery=_build_delivery_input_from_staged_dir(
            batch_dir=b_dir,
            batch_id="B",
            cutoff_utc=_parse_iso_utc(b_meta["cutoff_utc"]),
            received_at_utc=_parse_iso_utc(b_meta["received_at_utc"]),
            period_start=dt.date.fromisoformat(b_meta["period_start"]),
            period_end=dt.date.fromisoformat(b_meta["period_end"]),
            flight_source_system=str(b_meta["flight_source_system"]),
            commercial_source_system=str(b_meta["commercial_source_system"]),
            flight_source_url=flight_source_url,
            flight_accessed_on=flight_accessed_on,
            flight_acquisition_hash=flight_acquisition_hash,
        ),
        summary=summary,
    )
