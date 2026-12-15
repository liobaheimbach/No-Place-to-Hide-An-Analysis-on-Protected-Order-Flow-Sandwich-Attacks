"""Count two-token pools incident to each victim-pair token.

For a sandwich pool X over tokens A and B, this analysis computes at the end
of ``victim_block - 1``:

    min(number of two-token pools involving A,
        number of two-token pools involving B)

and the analogous minimum over pools whose historical state is active.

The raw created-pool counts for both sides are cheap.  Historical state on
both sides is not: WETH alone would cause billions of redundant state calls.
Instead, every pool on the raw-smaller-degree side is resolved and queried.
Verified, canonical pools observed in the direct and lower-side scans give a
lower bound on the larger side's created pools.  Active A-B pools give a lower
bound on its active pools.  A count is exact only when its lower bound equals
the corresponding upper bound; otherwise only the bounds are reported.

Scope and activity definitions:

* only ``pool_creation_two_token.parquet`` is included;
* creations must exist by ``victim_block - 1``;
* V2 is active when both reserves are positive;
* V3 is active when current in-range liquidity is positive;
* official V4 is active when StateView liquidity is positive;
* V1, V2, V3, V4, Balancer, Curve, DODO, Kyber, and Maverick use their
  reviewed family-specific historical state adapters;
* failed calls remain unknown, while verified creation-signature collisions
  are excluded as non-pools.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import polars as pl

from count_ab_pools import (
    canonical_pool_identity,
    format_pool_identity,
    unresolved_state,
)
from pool_states import (
    query_states,
    recover_pool_identifiers,
    state_adapter_for_row,
    state_key_for_row,
)


PIPELINE_DIR = Path(__file__).resolve().parents[1]
DEFAULT_VICTIMS = (
    Path(__file__).resolve().parent
    / "output"
    / "sandwich_victim_events.parquet"
)
DEFAULT_POOLS = (
    PIPELINE_DIR / "data" / "processed" / "pool_creation_two_token.parquet"
)
DEFAULT_RPC = "http://127.0.0.1:8545"
DEFAULT_EVENTS = Path("ab_pool_activity_by_event.parquet")
DEFAULT_EXISTING_ACTIVITY = Path(
    "ab_pool_activity_at_victim_previous_block.parquet"
)
DEFAULT_LONG_OUTPUT = Path(
    "token_incident_pool_activity_at_victim_previous_block.parquet"
)
DEFAULT_EVENT_OUTPUT = Path("token_incident_counts_by_event.parquet")
DEFAULT_VICTIM_OUTPUT = Path("victims_with_token_incident_counts.parquet")
DEFAULT_SUMMARY_OUTPUT = Path("token_incident_counts_summary.json")

ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--victims", type=Path, default=DEFAULT_VICTIMS)
    parser.add_argument("--events", type=Path, default=DEFAULT_EVENTS)
    parser.add_argument("--pools", type=Path, default=DEFAULT_POOLS)
    parser.add_argument(
        "--existing-activity", type=Path, default=DEFAULT_EXISTING_ACTIVITY
    )
    parser.add_argument("--long-output", type=Path, default=DEFAULT_LONG_OUTPUT)
    parser.add_argument("--event-output", type=Path, default=DEFAULT_EVENT_OUTPUT)
    parser.add_argument("--victim-output", type=Path, default=DEFAULT_VICTIM_OUTPUT)
    parser.add_argument("--summary-output", type=Path, default=DEFAULT_SUMMARY_OUTPUT)
    parser.add_argument(
        "--rpc-url", default=os.environ.get("RPC_URL", DEFAULT_RPC)
    )
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    if args.batch_size < 1 or args.workers < 1:
        parser.error("--batch-size and --workers must be positive")
    return args


def normalize_token(value: str | None) -> str | None:
    if value is None:
        return None
    token = value.strip().lower()
    return WETH if token == ZERO_ADDRESS else token


def load_victim_events(
    victims_path: Path, events_path: Path
) -> pl.DataFrame:
    victims = pl.read_parquet(victims_path)
    keys = ["front_tx", "victim_tx", "back_tx"]
    if victims.select(keys).unique().height != victims.height:
        raise ValueError("victim-event table contains duplicate events")
    events = pl.read_parquet(events_path)
    source = victims.join(
        events.select(keys), on=keys, how="semi"
    ).select(keys)
    events = events.join(source, on=keys, how="inner", validate="1:1")
    if events.height != source.height:
        raise ValueError(
            "event summary does not contain every sandwich victim"
        )
    if events.filter(~pl.col("pair_metadata_available")).height:
        raise ValueError("one or more sandwich victims lack token metadata")
    return events.sort("event_id")


def build_histories(
    creations: pl.DataFrame,
) -> tuple[
    dict[str, list[tuple[int, int, int]]],
    dict[int, dict[str, Any]],
]:
    histories: dict[str, list[tuple[int, int, int]]] = defaultdict(list)
    rows_by_id: dict[int, dict[str, Any]] = {}
    for row in creations.iter_rows(named=True):
        creation_id = int(row["creation_row_id"])
        token0 = normalize_token(row["token0"])
        token1 = normalize_token(row["token1"])
        if token0 is None or token1 is None:
            continue
        rows_by_id[creation_id] = row
        point = (int(row["block_number"]), int(row["tx_index"]), creation_id)
        histories[token0].append(point)
        if token1 != token0:
            histories[token1].append(point)
    for rows in histories.values():
        rows.sort()
    return histories, rows_by_id


def history_cutoff_count(
    rows: list[tuple[int, int, int]], snapshot_block: int
) -> int:
    return bisect_right(rows, (snapshot_block, 2**63 - 1, 2**63 - 1))


def build_verified_canonical_histories(
    *activity_frames: pl.DataFrame,
) -> dict[str, list[tuple[int, int, str]]]:
    """Build per-token histories from already verified pool identities.

    Repeated observations and repeated creation logs are collapsed by
    canonical physical-pool identity.  Null validity/identity, mismatched
    decoded tokens, and identities associated with conflicting token pairs
    never contribute to the lower bound.
    """

    observations: dict[str, list[tuple[tuple[str, str], tuple[int, int]]]] = (
        defaultdict(list)
    )
    for frame in activity_frames:
        for row in frame.iter_rows(named=True):
            if (
                row.get("pool_is_valid") is not True
                or row.get("pool_identity_resolved") is not True
                or not row.get("canonical_pool_key")
            ):
                continue
            event_token0 = normalize_token(row.get("event_token0"))
            event_token1 = normalize_token(row.get("event_token1"))
            catalog_token0 = normalize_token(row.get("token0"))
            catalog_token1 = normalize_token(row.get("token1"))
            if None in (
                event_token0,
                event_token1,
                catalog_token0,
                catalog_token1,
            ):
                continue
            event_pair = tuple(sorted((event_token0, event_token1)))
            catalog_pair = tuple(sorted((catalog_token0, catalog_token1)))
            if event_pair != catalog_pair:
                continue
            observations[str(row["canonical_pool_key"])].append(
                (
                    event_pair,
                    (int(row["block_number"]), int(row["tx_index"])),
                )
            )

    histories: dict[str, list[tuple[int, int, str]]] = defaultdict(list)
    for canonical_key, rows in observations.items():
        pairs = {pair for pair, _ in rows}
        if len(pairs) != 1:
            continue
        pair = next(iter(pairs))
        block_number, tx_index = min(point for _, point in rows)
        for token in set(pair):
            histories[token].append((block_number, tx_index, canonical_key))
    for rows in histories.values():
        rows.sort()
    return histories


def verified_history_cutoff_count(
    rows: list[tuple[int, int, str]], snapshot_block: int
) -> int:
    return bisect_right(
        rows, (snapshot_block, 2**63 - 1, chr(0x10FFFF))
    )


def build_event_links(
    events: pl.DataFrame,
    creations: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    histories, rows_by_id = build_histories(creations)
    event_rows: list[dict[str, Any]] = []
    links: list[dict[str, Any]] = []
    candidate_ids: set[int] = set()

    for event in events.iter_rows(named=True):
        token0 = normalize_token(event["token0_addr"])
        token1 = normalize_token(event["token1_addr"])
        if token0 is None or token1 is None:
            raise ValueError(f"event {event['event_id']} has invalid tokens")
        snapshot = int(event["victim_block"]) - 1
        history0 = histories.get(token0, [])
        history1 = histories.get(token1, [])
        count0 = history_cutoff_count(history0, snapshot)
        count1 = history_cutoff_count(history1, snapshot)
        # On a tie, scan token0; either choice gives a valid lower bound.
        if count0 <= count1:
            lower_side, lower_token, higher_token = "token0", token0, token1
            lower_rows, higher_raw = history0[:count0], count1
        else:
            lower_side, lower_token, higher_token = "token1", token1, token0
            lower_rows, higher_raw = history1[:count1], count0

        event_rows.append(
            {
                **event,
                "snapshot_block": snapshot,
                "normalized_token0": token0,
                "normalized_token1": token1,
                "token0_incident_creation_count_raw": count0,
                "token1_incident_creation_count_raw": count1,
                "min_incident_creation_count_raw": min(count0, count1),
                "lower_raw_degree_side": lower_side,
                "lower_raw_degree_token": lower_token,
                "higher_raw_degree_token": higher_token,
                "higher_incident_creation_count_raw": higher_raw,
            }
        )
        for slot, (_, _, creation_id) in enumerate(lower_rows):
            candidate_ids.add(creation_id)
            links.append(
                {
                    "event_id": int(event["event_id"]),
                    "lower_token_candidate_slot": slot,
                    "creation_row_id": creation_id,
                }
            )

    event_frame = pl.DataFrame(event_rows, infer_schema_length=None)
    link_frame = pl.DataFrame(
        links,
        schema={
            "event_id": pl.Int64,
            "lower_token_candidate_slot": pl.Int64,
            "creation_row_id": pl.Int64,
        },
    )
    candidate_frame = pl.DataFrame(
        [rows_by_id[creation_id] for creation_id in sorted(candidate_ids)],
        schema=creations.schema,
    )
    return event_frame, link_frame, candidate_frame


CATALOG_LINEAGE_COLUMNS = [
    "creation_row_id",
    "block_number",
    "tx_index",
    "pool_type",
    "token0",
    "token1",
]

IDENTITY_VALUE_COLUMNS = [
    "candidate_pool",
    "candidate_pool_id",
    "candidate_emitter",
    "candidate_fee",
    "creation_log_index",
    "creation_tx_hash",
    "creation_event_identifier",
    "event_token0",
    "event_token1",
    "candidate_identity_kind",
    "identifier_recovery_method",
    "identifier_error",
]

IDENTITY_COLUMNS = CATALOG_LINEAGE_COLUMNS + IDENTITY_VALUE_COLUMNS


def validate_existing_catalog_lineage(
    creations: pl.DataFrame,
    existing: pl.DataFrame,
) -> None:
    """Reject an activity cache that was built from a different catalog.

    ``creation_row_id`` is positional, so it is only meaningful together with
    the source creation fields.  A partial cache is fine; every row it does
    contain must identify the same source row in the catalog of this run.
    """

    missing = [
        column
        for column in CATALOG_LINEAGE_COLUMNS
        if column not in existing.columns
    ]
    if missing:
        raise ValueError(
            "existing activity cache lacks catalog-lineage columns: "
            + ", ".join(missing)
        )
    catalog = creations.select(CATALOG_LINEAGE_COLUMNS)
    if catalog["creation_row_id"].n_unique() != catalog.height:
        raise ValueError("pool catalog contains duplicate creation_row_id values")
    cached_lineage = existing.select(CATALOG_LINEAGE_COLUMNS).unique()
    mismatched = cached_lineage.join(
        catalog,
        on=CATALOG_LINEAGE_COLUMNS,
        how="anti",
    )
    if mismatched.height:
        sample = mismatched["creation_row_id"].head(5).to_list()
        raise ValueError(
            "existing activity cache does not match the current pool catalog "
            f"for {mismatched.height:,} source rows (sample row IDs: {sample})"
        )


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def recover_with_cache(
    rpc_url: str,
    candidates: pl.DataFrame,
    existing: pl.DataFrame,
    batch_size: int,
    workers: int,
) -> pl.DataFrame:
    missing_columns = [
        column for column in IDENTITY_COLUMNS if column not in existing.columns
    ]
    if missing_columns:
        raise ValueError(
            "existing identifier cache lacks required columns: "
            + ", ".join(missing_columns)
        )
    cache_rows = existing.select(IDENTITY_COLUMNS).unique()
    duplicate_check = cache_rows.group_by(CATALOG_LINEAGE_COLUMNS).len().filter(
        pl.col("len") > 1
    )
    if duplicate_check.height:
        raise ValueError("existing identifier cache contains conflicting values")
    cache = cache_rows.unique(CATALOG_LINEAGE_COLUMNS)

    # Reuse an identifier only for the same catalog row (all lineage fields
    # equal); recover the identifiers of the other candidate rows.
    cached = candidates.join(cache, on=CATALOG_LINEAGE_COLUMNS, how="inner")
    missing = candidates.join(
        cache.select(CATALOG_LINEAGE_COLUMNS),
        on=CATALOG_LINEAGE_COLUMNS,
        how="anti",
    )
    print(
        f"Identifier cache: {cached.height:,} hits; "
        f"recovering {missing.height:,} creation rows"
    )
    recovered = (
        recover_pool_identifiers(
            rpc_url, missing, batch_size, workers
        )
        if missing.height
        else pl.DataFrame(schema=cached.schema)
    )
    if not recovered.height:
        return cached.sort("creation_row_id")
    return pl.concat([cached, recovered], how="diagonal_relaxed").sort(
        "creation_row_id"
    )


def state_key(row: dict[str, Any]) -> tuple[Any, ...]:
    return state_key_for_row(row)


def build_state_cache(
    existing: pl.DataFrame,
) -> dict[tuple[Any, ...], dict[str, Any]]:
    states: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in existing.iter_rows(named=True):
        if row["candidate_pool"] is None:
            continue
        # Reuse a state only when it was produced by the adapter this row's
        # pool type maps to.
        if row.get("state_method") != state_adapter_for_row(row):
            continue
        key = state_key(row)
        state = {
            "reserve0_raw": row["reserve0_raw"],
            "reserve1_raw": row["reserve1_raw"],
            "active_liquidity_raw": row["active_liquidity_raw"],
            "is_active": row["state_is_active"],
            "pool_is_valid": row.get("pool_is_valid"),
            "state_method": row.get("state_method"),
            "liquidity_error": row["liquidity_error"],
        }
        previous = states.get(key)
        if previous is not None and previous != state:
            raise ValueError(f"conflicting cached state for {key}")
        states[key] = state
    return states


def query_with_cache(
    rpc_url: str,
    rows: list[dict[str, Any]],
    existing: pl.DataFrame,
    batch_size: int,
    workers: int,
) -> dict[tuple[Any, ...], dict[str, Any]]:
    states = build_state_cache(existing)
    missing_rows = [row for row in rows if state_key(row) not in states]
    print(
        f"State cache: {len(rows) - len(missing_rows):,} observation hits; "
        f"{len(missing_rows):,} observations need evaluation"
    )
    states.update(
        query_states(
            rpc_url, missing_rows, batch_size, workers
        )
    )
    return states


def attach_strict_states(
    long_frame: pl.DataFrame,
    states: dict[tuple[Any, ...], dict[str, Any]],
) -> pl.DataFrame:
    output: list[dict[str, Any]] = []
    for row in long_frame.iter_rows(named=True):
        state = dict(states.get(state_key(row), unresolved_state(row)))
        state.setdefault(
            "pool_is_valid",
            True if row["candidate_pool"] is not None else None,
        )
        state.setdefault("state_method", "unresolved")
        identity, identity_resolved = canonical_pool_identity(row)
        output.append(
            {
                **row,
                **state,
                "state_is_active": state["is_active"],
                "canonical_pool_key": format_pool_identity(identity),
                "pool_identity_resolved": identity_resolved,
            }
        )
    return pl.DataFrame(output, infer_schema_length=None)


def strict_same_pair_active_lower_bounds(
    existing: pl.DataFrame,
) -> dict[int, int]:
    by_event: dict[int, dict[str, list[bool | None]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for row in existing.iter_rows(named=True):
        if row.get("pool_is_valid") is False:
            continue
        by_event[int(row["event_id"])][row["canonical_pool_key"]].append(
            row["state_is_active"]
        )
    result: dict[int, int] = {}
    for event_id, identities in by_event.items():
        active = 0
        for values in identities.values():
            known = {value for value in values if value is not None}
            if len(known) == 1 and True in known:
                active += 1
        result[event_id] = active
    return result


def canonical_lower_side_summary(
    rows: list[dict[str, Any]],
) -> dict[str, int | bool | None]:
    canonical: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row.get("pool_is_valid") is False:
            continue
        identity, _ = canonical_pool_identity(row)
        canonical[identity].append(row)

    identified = 0
    unresolved = 0
    known_active = 0
    known_inactive = 0
    unknown_activity = 0
    conflicts = 0
    for identity_rows in canonical.values():
        _, resolved = canonical_pool_identity(identity_rows[0])
        if resolved:
            identified += 1
        else:
            unresolved += 1
        states = {
            row["state_is_active"]
            for row in identity_rows
            if row["state_is_active"] is not None
        }
        if len(states) > 1:
            conflicts += 1
            unknown_activity += 1
        elif states == {True}:
            known_active += 1
        elif states == {False}:
            known_inactive += 1
        else:
            unknown_activity += 1

    created_min = identified
    created_max = identified + unresolved
    created_exact = created_min if unresolved == 0 else None
    active_min = known_active
    active_max = known_active + unknown_activity
    active_exact = active_min if unknown_activity == 0 else None
    return {
        "lower_token_identified_pool_count": identified,
        "lower_token_unresolved_creation_count": unresolved,
        "lower_token_created_pool_count_min": created_min,
        "lower_token_created_pool_count_max": created_max,
        "lower_token_created_pool_count_exact": created_exact,
        "lower_token_known_active_pool_count": known_active,
        "lower_token_known_inactive_pool_count": known_inactive,
        "lower_token_unknown_activity_pool_count": unknown_activity,
        "lower_token_active_pool_count_min": active_min,
        "lower_token_active_pool_count_max": active_max,
        "lower_token_active_pool_count_exact": active_exact,
        "lower_token_canonical_state_conflict_count": conflicts,
        "lower_token_all_identities_resolved": unresolved == 0,
        "lower_token_all_activity_resolved": unknown_activity == 0,
    }


def summarize_events(
    events: pl.DataFrame,
    activity: pl.DataFrame,
    existing: pl.DataFrame,
) -> pl.DataFrame:
    activity_by_event: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in activity.iter_rows(named=True):
        activity_by_event[int(row["event_id"])].append(row)
    shared_active_lower = strict_same_pair_active_lower_bounds(existing)
    verified_histories = build_verified_canonical_histories(existing, activity)

    output: list[dict[str, Any]] = []
    for event in events.iter_rows(named=True):
        event_id = int(event["event_id"])
        lower = canonical_lower_side_summary(activity_by_event[event_id])
        higher_verified_lower = verified_history_cutoff_count(
            verified_histories.get(event["higher_raw_degree_token"], []),
            int(event["snapshot_block"]),
        )
        higher_total_lower = higher_verified_lower
        higher_total_upper = int(event["higher_incident_creation_count_raw"])
        if higher_total_lower > higher_total_upper:
            raise ValueError(
                f"event {event_id} has more verified canonical higher-side "
                "pools than raw creation rows"
            )

        min_created_lower = min(
            int(lower["lower_token_created_pool_count_min"]),
            higher_total_lower,
        )
        min_created_upper = min(
            int(lower["lower_token_created_pool_count_max"]),
            higher_total_upper,
        )
        min_created_exact = (
            min_created_lower
            if min_created_lower == min_created_upper
            else None
        )

        shared_lower = int(shared_active_lower.get(event_id, 0))
        min_active_lower = min(
            int(lower["lower_token_active_pool_count_min"]), shared_lower
        )
        min_active_upper = min(
            int(lower["lower_token_active_pool_count_max"]),
            higher_total_upper,
        )
        min_active_exact = (
            min_active_lower if min_active_lower == min_active_upper else None
        )
        if min_active_exact is not None:
            proof = "shared_pair_lower_bound_matches_lower_side_upper_bound"
        else:
            proof = "bounded_after_full_lower_side_scan"

        output.append(
            {
                **event,
                **lower,
                "higher_verified_canonical_pool_count_lower_bound": (
                    higher_verified_lower
                ),
                "higher_token_created_pool_count_lower_bound": higher_total_lower,
                "higher_token_created_pool_count_upper_bound": higher_total_upper,
                "min_created_pool_count_min": min_created_lower,
                "min_created_pool_count_max": min_created_upper,
                "min_created_pool_count_exact": min_created_exact,
                "higher_token_known_active_shared_pool_lower_bound": shared_lower,
                "min_active_pool_count_min": min_active_lower,
                "min_active_pool_count_max": min_active_upper,
                "min_active_pool_count_exact": min_active_exact,
                "min_active_count_proof_method": proof,
                "min_active_count_exact": min_active_exact is not None,
                "snapshot_activity_semantics": (
                    "strict_end_of_victim_block_minus_one"
                ),
                "pool_universe": "two_token_creation_table_only",
            }
        )
    return pl.DataFrame(output, infer_schema_length=None)


def distribution(values: list[int]) -> dict[str, int | float | None]:
    if not values:
        return {
            "count": 0,
            "min": None,
            "p25": None,
            "median": None,
            "p75": None,
            "p90": None,
            "p95": None,
            "p99": None,
            "max": None,
        }
    ordered = sorted(values)

    def quantile(probability: float) -> int:
        return ordered[round((len(ordered) - 1) * probability)]

    return {
        "count": len(ordered),
        "min": ordered[0],
        "p25": quantile(0.25),
        "median": quantile(0.50),
        "p75": quantile(0.75),
        "p90": quantile(0.90),
        "p95": quantile(0.95),
        "p99": quantile(0.99),
        "max": ordered[-1],
    }


def write_outputs(
    args: argparse.Namespace,
    activity: pl.DataFrame,
    summary: pl.DataFrame,
    pool_catalog_sha256: str,
) -> None:
    for path in (
        args.long_output,
        args.event_output,
        args.victim_output,
        args.summary_output,
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
    activity.write_parquet(args.long_output, compression="zstd")
    summary.write_parquet(args.event_output, compression="zstd")

    victim_columns = [
        "front_tx",
        "victim_tx",
        "back_tx",
        "victim_block",
        "snapshot_block",
        "normalized_token0",
        "normalized_token1",
        "token0_incident_creation_count_raw",
        "token1_incident_creation_count_raw",
        "min_incident_creation_count_raw",
        "lower_raw_degree_side",
        "lower_raw_degree_token",
        "higher_raw_degree_token",
        "min_created_pool_count_min",
        "min_created_pool_count_max",
        "min_created_pool_count_exact",
        "lower_token_known_active_pool_count",
        "lower_token_unknown_activity_pool_count",
        "min_active_pool_count_min",
        "min_active_pool_count_max",
        "min_active_pool_count_exact",
        "min_active_count_proof_method",
        "snapshot_activity_semantics",
        "pool_universe",
    ]
    event_keys = ["front_tx", "victim_tx", "back_tx"]
    victims = pl.read_parquet(args.victims).join(
        summary.select(event_keys), on=event_keys, how="semi"
    )
    victims.join(
        summary.select(victim_columns),
        on=event_keys,
        how="left",
        validate="1:1",
    ).write_parquet(args.victim_output, compression="zstd")

    exact_active = summary["min_active_pool_count_exact"].drop_nulls().to_list()
    report = {
        "inputs": {
            "victims": args.victims.name,
            "events": args.events.name,
            "pools": args.pools.name,
            "pools_sha256": pool_catalog_sha256,
            "existing_activity_cache": args.existing_activity.name,
        },
        "outputs": {
            "lower_side_activity": args.long_output.name,
            "event_summary": args.event_output.name,
            "victim_rows": args.victim_output.name,
        },
        "scope": {
            "events": summary.height,
            "pool_universe": "verified two-token creation-log venues",
            "snapshot": "victim_block - 1",
        },
        "counts": {
            "raw_lower_side_observations": activity.height,
            "canonical_min_created_exact_events": int(
                summary["min_created_pool_count_exact"].is_not_null().sum()
            ),
            "min_active_exact_events": len(exact_active),
            "min_active_bounded_events": summary.height - len(exact_active),
        },
        "raw_min_created_distribution": distribution(
            summary["min_incident_creation_count_raw"].to_list()
        ),
        "exact_min_created_distribution": distribution(
            summary["min_created_pool_count_exact"].drop_nulls().to_list()
        ),
        "exact_min_active_distribution": distribution(exact_active),
        "lower_side_pool_types": dict(
            Counter(str(value) for value in activity["pool_type"])
        ),
        "activity_definitions": {
            "v2": "both reserves > 0",
            "v3": "current in-range liquidity > 0",
            "official_v4": "StateView liquidity > 0",
            "other_reviewed_families": "both canonical reserves or balances > 0; Kyber Elastic uses base plus reinvest liquidity > 0; Bancor also requires tradingEnabled",
            "excluded": "verified non-pool creation-signature collision",
            "unknown": "identifier, RPC, or decoding failure",
        },
    }
    args.summary_output.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def main() -> None:
    args = parse_args()
    events = load_victim_events(args.victims, args.events)
    creations = pl.read_parquet(args.pools).with_row_index("creation_row_id")
    existing = pl.read_parquet(args.existing_activity)
    validate_existing_catalog_lineage(creations, existing)
    pool_catalog_sha256 = file_sha256(args.pools)
    events, links, candidates = build_event_links(events, creations)
    print(
        f"Built {links.height:,} lower-side pool observations for "
        f"{events.height:,} sandwich-victim events; "
        f"{candidates.height:,} unique creation rows"
    )

    candidates = recover_with_cache(
        args.rpc_url,
        candidates,
        existing,
        args.batch_size,
        args.workers,
    )
    long_frame = (
        links.join(
            events.select(
                "event_id",
                "front_tx",
                "victim_tx",
                "back_tx",
                "front_block",
                "victim_block",
                "victim_tx_index",
                "back_block",
                "pool",
                "snapshot_block",
                "lower_raw_degree_side",
                "lower_raw_degree_token",
                "higher_raw_degree_token",
            ),
            on="event_id",
            how="left",
        )
        .join(candidates, on="creation_row_id", how="left")
        .with_columns(
            (
                pl.col("candidate_pool").str.to_lowercase()
                == pl.col("pool").str.to_lowercase()
            ).alias("is_sandwiched_pool")
        )
        .sort(["event_id", "lower_token_candidate_slot"])
    )
    rows = long_frame.to_dicts()
    states = query_with_cache(
        args.rpc_url,
        rows,
        existing,
        args.batch_size,
        args.workers,
    )
    activity = attach_strict_states(long_frame, states)
    summary = summarize_events(events, activity, existing)
    write_outputs(args, activity, summary, pool_catalog_sha256)

    exact_created = summary["min_created_pool_count_exact"].is_not_null().sum()
    exact_active = summary["min_active_pool_count_exact"].is_not_null().sum()
    print(
        f"Exact canonical min-created counts: {exact_created:,}/{summary.height:,}; "
        f"exact strict min-active counts: {exact_active:,}/{summary.height:,}"
    )
    print(f"Wrote {args.long_output}")
    print(f"Wrote {args.event_output}")
    print(f"Wrote {args.victim_output}")
    print(f"Wrote {args.summary_output}")


if __name__ == "__main__":
    main()
