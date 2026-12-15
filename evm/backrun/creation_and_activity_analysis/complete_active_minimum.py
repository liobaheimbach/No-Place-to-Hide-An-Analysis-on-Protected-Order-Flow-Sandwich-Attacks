"""Prove additional minimum-active token degrees with larger-side witnesses.

The incident-pool count fully scans the token with fewer created pools.  Some
events remain bounded only because the token with more created pools has not
been shown to have at least that many active pools.  This script builds a
catalog of the pools observed active in the lower-side scan for each
larger-side token, queries a compact ranked set at each unresolved snapshot,
and upgrades the result only when enough distinct active witnesses are
actually observed.  If no catalog is available, the event remains bounded.
"""

from __future__ import annotations

import argparse
import json
import os
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import polars as pl

from count_token_incident_pools import (
    DEFAULT_EXISTING_ACTIVITY,
    DEFAULT_RPC,
    DEFAULT_VICTIMS,
    build_state_cache,
    normalize_token,
    state_key,
)
from pool_states import query_states
from pool_states import state_adapter_for_row


DEFAULT_PHASE1_EVENTS = Path("token_incident_counts_by_event.parquet")
DEFAULT_PHASE1_ACTIVITY = Path(
    "token_incident_pool_activity_at_victim_previous_block.parquet"
)
DEFAULT_WITNESS_OUTPUT = Path("higher_side_active_pool_witnesses.parquet")
DEFAULT_EVENT_OUTPUT = Path("completed_pool_counts_by_event.parquet")
DEFAULT_VICTIM_OUTPUT = Path("victims_with_completed_pool_counts.parquet")
DEFAULT_SUMMARY_OUTPUT = Path("completed_pool_counts_summary.json")
# Witnesses queried per event: max(MINIMUM_WITNESSES, TARGET_MULTIPLIER x the
# lower side's exact active count).
MINIMUM_WITNESSES = 32
TARGET_MULTIPLIER = 3

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--victims", type=Path, default=DEFAULT_VICTIMS)
    parser.add_argument("--events", type=Path, default=DEFAULT_PHASE1_EVENTS)
    parser.add_argument("--lower-activity", type=Path, default=DEFAULT_PHASE1_ACTIVITY)
    parser.add_argument(
        "--existing-activity", type=Path, default=DEFAULT_EXISTING_ACTIVITY
    )
    parser.add_argument("--witness-output", type=Path, default=DEFAULT_WITNESS_OUTPUT)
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


def merge_state_cache(
    existing: pl.DataFrame, lower_activity: pl.DataFrame
) -> dict[tuple[Any, ...], dict[str, Any]]:
    states = build_state_cache(existing)
    for row in lower_activity.iter_rows(named=True):
        if row["candidate_pool"] is None:
            continue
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


def build_catalogs(
    lower_activity: pl.DataFrame,
) -> dict[str, list[dict[str, Any]]]:
    observations: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in lower_activity.iter_rows(named=True):
        if row["state_is_active"] is not True or row["candidate_pool"] is None:
            continue
        token0 = normalize_token(row["token0"])
        token1 = normalize_token(row["token1"])
        if token0 is None or token1 is None:
            continue
        for token in {token0, token1}:
            observations[(token, row["canonical_pool_key"])].append(row)

    catalogs: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for (token, canonical_key), rows in observations.items():
        representative = min(
            rows,
            key=lambda row: (
                int(row["block_number"]),
                int(row["tx_index"]),
                int(row["creation_row_id"]),
            ),
        )
        active_observations = len(rows)
        catalogs[token].append(
            {
                "canonical_pool_key": canonical_key,
                "creation_row_id": int(representative["creation_row_id"]),
                "block_number": int(representative["block_number"]),
                "tx_index": int(representative["tx_index"]),
                "pool_type": representative["pool_type"],
                "token0": representative["token0"],
                "token1": representative["token1"],
                "candidate_pool": representative["candidate_pool"],
                "candidate_pool_id": representative["candidate_pool_id"],
                "candidate_emitter": representative["candidate_emitter"],
                "candidate_fee": representative["candidate_fee"],
                "creation_log_index": representative["creation_log_index"],
                "identifier_error": representative["identifier_error"],
                "catalog_active_observation_count": active_observations,
            }
        )
    for rows in catalogs.values():
        rows.sort(
            key=lambda row: (
                -int(row["catalog_active_observation_count"]),
                int(row["block_number"]),
                row["canonical_pool_key"],
            )
        )
    return catalogs


def build_witness_rows(
    events: pl.DataFrame,
    catalogs: dict[str, list[dict[str, Any]]],
    minimum_witnesses: int,
    target_multiplier: int,
) -> tuple[list[dict[str, Any]], int]:
    eligible = events.filter(
        pl.col("min_active_pool_count_exact").is_null()
        & pl.col("lower_token_active_pool_count_exact").is_not_null()
    )
    output: list[dict[str, Any]] = []
    missing_catalog_events = 0
    for event in eligible.iter_rows(named=True):
        token = event["higher_raw_degree_token"]
        target = int(event["lower_token_active_pool_count_exact"])
        snapshot = int(event["snapshot_block"])
        available = [
            row for row in catalogs.get(token, []) if row["block_number"] <= snapshot
        ]
        if not available:
            missing_catalog_events += 1
            continue
        limit = max(minimum_witnesses, target * target_multiplier)
        for rank, witness in enumerate(available[:limit], start=1):
            output.append(
                {
                    "event_id": int(event["event_id"]),
                    "front_tx": event["front_tx"],
                    "victim_tx": event["victim_tx"],
                    "back_tx": event["back_tx"],
                    "victim_block": int(event["victim_block"]),
                    "snapshot_block": snapshot,
                    "higher_raw_degree_token": token,
                    "lower_active_target": target,
                    "witness_rank": rank,
                    **witness,
                }
            )
    return output, missing_catalog_events


def evaluate_witnesses(
    rows: list[dict[str, Any]],
    rpc_url: str,
    existing: pl.DataFrame,
    lower_activity: pl.DataFrame,
    batch_size: int,
    workers: int,
) -> pl.DataFrame:
    states = merge_state_cache(existing, lower_activity)
    missing = [row for row in rows if state_key(row) not in states]
    print(
        f"Witness state cache: {len(rows) - len(missing):,} hits; "
        f"{len(missing):,} observations need evaluation"
    )
    states.update(query_states(rpc_url, missing, batch_size, workers))
    output: list[dict[str, Any]] = []
    for row in rows:
        state = states.get(
            state_key(row),
            {
                "reserve0_raw": None,
                "reserve1_raw": None,
                "active_liquidity_raw": None,
                "is_active": None,
                "pool_is_valid": None,
                "state_method": "unresolved_witness",
                "liquidity_error": "witness state not scheduled",
            },
        )
        output.append({**row, **state, "state_is_active": state["is_active"]})
    return pl.DataFrame(output, infer_schema_length=None)


def upgrade_events(events: pl.DataFrame, witnesses: pl.DataFrame) -> pl.DataFrame:
    stats: dict[int, dict[str, int]] = {}
    if witnesses.height:
        for event_id, group in witnesses.group_by("event_id"):
            active_keys = set(
                group.filter(pl.col("state_is_active") == True)[
                    "canonical_pool_key"
                ]
            )
            stats[int(event_id[0])] = {
                "higher_token_witness_pool_count_queried": group[
                    "canonical_pool_key"
                ].n_unique(),
                "higher_token_known_active_witness_count": len(active_keys),
                "higher_token_unknown_witness_count": int(
                    group["state_is_active"].is_null().sum()
                ),
            }

    output: list[dict[str, Any]] = []
    for event in events.iter_rows(named=True):
        event_id = int(event["event_id"])
        witness = stats.get(
            event_id,
            {
                "higher_token_witness_pool_count_queried": 0,
                "higher_token_known_active_witness_count": 0,
                "higher_token_unknown_witness_count": 0,
            },
        )
        high_lower = max(
            int(event["higher_token_known_active_shared_pool_lower_bound"]),
            witness["higher_token_known_active_witness_count"],
        )
        lower_min = int(event["lower_token_active_pool_count_min"])
        min_lower = min(lower_min, high_lower)
        min_upper = int(event["min_active_pool_count_max"])
        exact = event["min_active_pool_count_exact"]
        proof = event["min_active_count_proof_method"]
        if exact is None and min_lower == min_upper:
            exact = min_lower
            proof = "higher_token_active_witnesses_match_lower_side_upper_bound"
        output.append(
            {
                **event,
                **witness,
                "higher_token_known_active_pool_lower_bound": high_lower,
                "min_active_pool_count_min": min_lower,
                "min_active_pool_count_exact": exact,
                "min_active_count_exact": exact is not None,
                "min_active_count_proof_method": proof,
            }
        )
    return pl.DataFrame(output, infer_schema_length=None)


def distribution(values: list[int]) -> dict[str, int | None]:
    if not values:
        return {"count": 0, "min": None, "median": None, "p90": None, "p95": None, "p99": None, "max": None}
    values = sorted(values)
    pick = lambda p: values[round((len(values) - 1) * p)]
    return {
        "count": len(values),
        "min": values[0],
        "median": pick(0.5),
        "p90": pick(0.9),
        "p95": pick(0.95),
        "p99": pick(0.99),
        "max": values[-1],
    }


def write_outputs(
    args: argparse.Namespace,
    witnesses: pl.DataFrame,
    events: pl.DataFrame,
    missing_catalog_events: int,
) -> None:
    for path in (
        args.witness_output,
        args.event_output,
        args.victim_output,
        args.summary_output,
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
    witnesses.write_parquet(args.witness_output, compression="zstd")
    events.write_parquet(args.event_output, compression="zstd")

    added_columns = [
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
        "lower_token_created_pool_count_min",
        "lower_token_created_pool_count_max",
        "lower_token_created_pool_count_exact",
        "lower_token_known_active_pool_count",
        "lower_token_known_inactive_pool_count",
        "lower_token_unknown_activity_pool_count",
        "lower_token_active_pool_count_min",
        "lower_token_active_pool_count_max",
        "lower_token_active_pool_count_exact",
        "higher_token_witness_pool_count_queried",
        "higher_token_known_active_witness_count",
        "higher_token_unknown_witness_count",
        "higher_token_known_active_pool_lower_bound",
        "min_active_pool_count_min",
        "min_active_pool_count_max",
        "min_active_pool_count_exact",
        "min_active_count_exact",
        "min_active_count_proof_method",
        "snapshot_activity_semantics",
        "pool_universe",
    ]
    event_keys = ["front_tx", "victim_tx", "back_tx"]
    victims = pl.read_parquet(args.victims).join(
        events.select(event_keys), on=event_keys, how="semi"
    )
    victims.join(
        events.select(added_columns),
        on=event_keys,
        how="left",
        validate="1:1",
    ).write_parquet(args.victim_output, compression="zstd")

    exact = events["min_active_pool_count_exact"].drop_nulls().to_list()
    bounded = events.filter(pl.col("min_active_pool_count_exact").is_null())
    report = {
        "inputs": {
            "phase1_events": args.events.name,
            "lower_activity": args.lower_activity.name,
            "existing_activity": args.existing_activity.name,
        },
        "outputs": {
            "witness_activity": args.witness_output.name,
            "event_summary": args.event_output.name,
            "victim_rows": args.victim_output.name,
        },
        "counts": {
            "events": events.height,
            "canonical_min_created_exact_events": int(
                events["min_created_pool_count_exact"].is_not_null().sum()
            ),
            "witness_rows": witnesses.height,
            "witness_events": witnesses["event_id"].n_unique()
            if witnesses.height
            else 0,
            "missing_catalog_events": missing_catalog_events,
            "exact_min_active_events": len(exact),
            "bounded_min_active_events": bounded.height,
            "bounded_due_lower_side_unknown_events": bounded.filter(
                pl.col("lower_token_unknown_activity_pool_count") > 0
            ).height,
            "bounded_despite_exact_lower_side_events": bounded.filter(
                pl.col("lower_token_active_pool_count_exact").is_not_null()
            ).height,
        },
        "raw_min_created_distribution": distribution(
            events["min_incident_creation_count_raw"].to_list()
        ),
        "exact_canonical_min_created_distribution": distribution(
            events["min_created_pool_count_exact"].drop_nulls().to_list()
        ),
        "exact_min_active_distribution": distribution(exact),
        "proof_methods": dict(
            Counter(str(value) for value in events["min_active_count_proof_method"])
        ),
        "parameters": {
            "minimum_witnesses": MINIMUM_WITNESSES,
            "target_multiplier": TARGET_MULTIPLIER,
        },
    }
    args.summary_output.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def main() -> None:
    args = parse_args()
    events = pl.read_parquet(args.events)
    lower_activity = pl.read_parquet(args.lower_activity)
    existing = pl.read_parquet(args.existing_activity)
    catalogs = build_catalogs(lower_activity)
    print(
        "Witness catalogs: "
        + ", ".join(
            f"{token}={len(rows):,}" for token, rows in catalogs.items()
            if token in set(events["higher_raw_degree_token"])
        )
    )
    witness_rows, missing_catalog_events = build_witness_rows(
        events,
        catalogs,
        MINIMUM_WITNESSES,
        TARGET_MULTIPLIER,
    )
    print(
        f"Built {len(witness_rows):,} witness observations; "
        f"{missing_catalog_events:,} eligible events lack a catalog"
    )
    witnesses = evaluate_witnesses(
        witness_rows,
        args.rpc_url,
        existing,
        lower_activity,
        args.batch_size,
        args.workers,
    )
    upgraded = upgrade_events(events, witnesses)
    write_outputs(args, witnesses, upgraded, missing_catalog_events)
    exact = upgraded["min_active_pool_count_exact"].is_not_null().sum()
    print(f"Exact min-active counts after witnesses: {exact:,}/{upgraded.height:,}")
    print(f"Wrote {args.witness_output}")
    print(f"Wrote {args.event_output}")
    print(f"Wrote {args.victim_output}")
    print(f"Wrote {args.summary_output}")


if __name__ == "__main__":
    main()
