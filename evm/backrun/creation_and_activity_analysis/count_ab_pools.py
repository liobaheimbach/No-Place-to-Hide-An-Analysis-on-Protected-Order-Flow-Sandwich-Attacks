"""Count created and active A-B pools immediately before each victim block.

The cases are the victim-level rows expanded from the population's sandwich
rows.  The preceding pipeline step verifies front, victim,
and back transaction receipts and supplies the exact victim position.  Creation
rows are included exactly when ``creation_block < victim_block``.

Historical activity is measured at the end of ``victim_block - 1``:

* V2-style pools are active when both ``getReserves()`` values are positive.
* V3-style pools are active when current in-range ``liquidity()`` is positive.
* Official Uniswap V4 pools are active when StateView ``getLiquidity`` is
  positive.
* V1, Balancer, Curve, DODO, Kyber, and Maverick pools use the canonical
  historical reserve, balance, or liquidity getter for their family.

The long-form output retains every matching creation-log observation for
auditability.  ``PairCreated`` signature collisions that fail contract-level
pool validation are marked ``pool_is_valid=False`` and excluded from both
created- and active-pool counts.  RPC or decoding failures stay unknown and
do not count as inactive.
"""

from __future__ import annotations

import argparse
import os
from bisect import bisect_right
from collections import defaultdict
from pathlib import Path
from typing import Any

import polars as pl

from pool_states import (
    BALANCER_V2_TYPE,
    BANCOR_NETWORK,
    BANCOR_V3_TYPE,
    SUPPORTED_TYPES,
    V4_POOL_MANAGER,
    V4_TYPE,
    pair_key,
    query_states,
    recover_pool_identifiers,
    state_key_for_row,
    rpc_result,
)
from rpc import run_rpc_calls


PIPELINE_DIR = Path(__file__).resolve().parents[1]
DEFAULT_VICTIMS = (
    Path(__file__).resolve().parent
    / "output"
    / "sandwich_victim_events.parquet"
)
DEFAULT_POOLS = (
    PIPELINE_DIR / "data" / "processed" / "pool_creation_two_token.parquet"
)
DEFAULT_CREATION_LOGS = PIPELINE_DIR / "data" / "pool_creation_logs" / "parquet"
DEFAULT_RPC = "http://127.0.0.1:8545"
ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
SYMBOL_SELECTOR = "0x95d89b41"


DEFAULT_LONG_OUTPUT = Path("ab_pool_activity_at_victim_previous_block.parquet")
DEFAULT_EVENT_OUTPUT = Path("ab_pool_activity_by_event.parquet")
DEFAULT_VICTIM_OUTPUT = Path("victims_with_ab_pool_activity.parquet")
DEFAULT_COUNTS_CSV = Path("ab_pool_activity_counts.csv")
DEFAULT_DISTRIBUTION_CSV = Path(
    "pool_activity_created_vs_active_distribution.csv"
)

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--victims", type=Path, default=DEFAULT_VICTIMS)
    parser.add_argument("--pools", type=Path, default=DEFAULT_POOLS)
    parser.add_argument(
        "--creation-logs", type=Path, default=DEFAULT_CREATION_LOGS
    )
    parser.add_argument("--long-output", type=Path, default=DEFAULT_LONG_OUTPUT)
    parser.add_argument("--event-output", type=Path, default=DEFAULT_EVENT_OUTPUT)
    parser.add_argument("--victim-output", type=Path, default=DEFAULT_VICTIM_OUTPUT)
    parser.add_argument("--counts-csv", type=Path, default=DEFAULT_COUNTS_CSV)
    parser.add_argument(
        "--distribution-csv", type=Path, default=DEFAULT_DISTRIBUTION_CSV
    )
    parser.add_argument(
        "--rpc-url", default=os.environ.get("RPC_URL", DEFAULT_RPC)
    )
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")
    if args.workers < 1:
        parser.error("--workers must be positive")
    return args


def escape_control_characters(value: str | None) -> str | None:
    """Keep malformed on-chain symbols from turning a CSV into binary data."""

    if value is None:
        return None
    return "".join(
        f"\\x{ord(character):02x}"
        if ord(character) < 32 or ord(character) == 127
        else character
        for character in value
    )


def decode_erc20_symbol(value: Any) -> str | None:
    """Decode either ABI ``string`` or ``bytes32`` symbol output."""

    if not isinstance(value, str) or not value.startswith("0x"):
        return None
    try:
        raw = bytes.fromhex(value[2:])
    except ValueError:
        return None
    payload: bytes
    if len(raw) >= 64 and int.from_bytes(raw[:32], "big") == 32:
        length = int.from_bytes(raw[32:64], "big")
        if length > len(raw) - 64:
            return None
        payload = raw[64 : 64 + length]
    elif len(raw) >= 32:
        payload = raw[:32].rstrip(b"\x00")
    else:
        return None
    try:
        symbol = payload.decode("utf-8").strip()
    except UnicodeDecodeError:
        return None
    return symbol or None


def recover_missing_token_symbols(
    events: pl.DataFrame,
    rpc_url: str,
    batch_size: int,
    workers: int,
) -> pl.DataFrame:
    """Recover missing symbols at the same historical snapshot as counts."""

    targets: set[tuple[str, int]] = set()
    for event in events.iter_rows(named=True):
        snapshot = int(event["victim_block"]) - 1
        for side in ("token0", "token1"):
            if event.get(f"{side}_symbol") is not None:
                continue
            token = str(event[f"{side}_addr"]).lower()
            if token != ZERO_ADDRESS:
                targets.add((token, snapshot))
    calls = [
        {
            "key": ("symbol", token, block),
            "method": "eth_call",
            "params": [{"to": token, "data": SYMBOL_SELECTOR}, hex(block)],
        }
        for token, block in sorted(targets)
    ]
    responses = run_rpc_calls(
        rpc_url, calls, batch_size, workers, "Missing token symbols"
    ) if calls else {}

    output: list[dict[str, Any]] = []
    for event in events.iter_rows(named=True):
        snapshot = int(event["victim_block"]) - 1
        updates: dict[str, Any] = {}
        for side in ("token0", "token1"):
            existing = event.get(f"{side}_symbol")
            token = str(event[f"{side}_addr"]).lower()
            if existing is not None:
                updates[f"{side}_symbol_recovery_method"] = None
                updates[f"{side}_symbol_recovery_error"] = None
                continue
            if token == ZERO_ADDRESS:
                symbol, error, method = (
                    "WETH",
                    None,
                    "native_eth_normalized_to_weth",
                )
            else:
                value, rpc_error = rpc_result(responses[("symbol", token, snapshot)])
                symbol = decode_erc20_symbol(value) if rpc_error is None else None
                error = rpc_error if rpc_error is not None else (
                    None if symbol is not None else "symbol_decode_failed"
                )
                method = "erc20_symbol_at_victim_previous_block"
            updates[f"{side}_symbol"] = symbol
            updates[f"{side}_symbol_recovery_method"] = method
            updates[f"{side}_symbol_recovery_error"] = error
        output.append({**event, **updates})
    return pl.DataFrame(output, infer_schema_length=None)


def history_cutoff_count(
    rows: list[tuple[int, int, int]], snapshot_block: int
) -> int:
    """Count creations no later than the end-of-block snapshot."""
    return bisect_right(
        rows, (snapshot_block, 2**63 - 1, 2**63 - 1)
    )


def _valid_address(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    address = value.lower()
    return (
        len(address) == 42
        and address.startswith("0x")
        and all(character in "0123456789abcdef" for character in address[2:])
    )


def recover_missing_pair_metadata(
    events: pl.DataFrame,
    creation_logs_root: Path,
) -> pl.DataFrame:
    """Fill null V2/V3/V4 token addresses of the victim events from creation logs."""
    missing0 = pl.col("token0_addr").is_null()
    missing1 = pl.col("token1_addr").is_null()
    partial = events.filter(missing0 != missing1)
    if partial.height:
        raise ValueError(
            f"{partial.height:,} events have only one missing token address"
        )
    targets = events.filter(missing0 & missing1)
    specs = {
        "v2": {
            "directory": "v2_style_pair_created",
            "pool_column": "event__pair",
            "token0_column": "event__token0",
            "token1_column": "event__token1",
            "method": "decoded_v2_pair_created_log",
            "has_decode_error_column": False,
        },
        "v3": {
            "directory": "v3_style_pool_created",
            "pool_column": "event__pool",
            "token0_column": "event__token0",
            "token1_column": "event__token1",
            "method": "decoded_v3_pool_created_log",
            "has_decode_error_column": False,
        },
        "v4": {
            "directory": "uniswap_v4_initialize",
            "pool_column": "event__id",
            "token0_column": "event__currency0",
            "token1_column": "event__currency1",
            "method": "decoded_v4_initialize_log",
            "has_decode_error_column": True,
        },
    }
    unsupported = targets.filter(
        pl.col("swap_version").is_null()
        | ~pl.col("swap_version").is_in(list(specs))
    )
    if unsupported.height:
        versions = sorted(str(value) for value in unsupported["swap_version"].unique())
        raise ValueError(
            "missing pair metadata is recoverable only for V2/V3/V4; found "
            + ", ".join(versions)
        )

    recovered: dict[tuple[str, str], dict[str, Any]] = {}
    for version, spec in specs.items():
        version_targets = targets.filter(pl.col("swap_version") == version)
        if version_targets.is_empty():
            continue
        pool_ids = sorted(
            str(value).lower() for value in version_targets["pool"].unique()
        )
        directory = creation_logs_root / str(spec["directory"])
        files = sorted(directory.glob("*.parquet"))
        if not files:
            raise ValueError(f"decoded creation logs not found: {directory}")
        pool_column = str(spec["pool_column"])
        token0_column = str(spec["token0_column"])
        token1_column = str(spec["token1_column"])
        lazy_logs = pl.scan_parquet([str(path) for path in files])
        if spec["has_decode_error_column"]:
            decode_error = pl.col("event__decode_error")
        else:
            # Cryo's typed V2 and V3 decoders emit only successfully decoded
            # rows and therefore have no per-row decode-error column.
            decode_error = pl.lit(None, dtype=pl.String).alias(
                "event__decode_error"
            )
        logs = (
            lazy_logs
            .filter(pl.col(pool_column).str.to_lowercase().is_in(pool_ids))
            .select(
                "block_number",
                "transaction_hash",
                "log_index",
                "address",
                decode_error,
                pool_column,
                token0_column,
                token1_column,
            )
            .collect()
            .with_columns(
                pl.col(pool_column).str.to_lowercase().alias("_pool_key")
            )
        )
        for pool_id in pool_ids:
            matches = logs.filter(pl.col("_pool_key") == pool_id)
            if matches.height != 1:
                raise ValueError(
                    f"expected one decoded {version} creation log for "
                    f"{pool_id}, found {matches.height}"
                )
            match = matches.row(0, named=True)
            if match["event__decode_error"] is not None:
                raise ValueError(
                    f"decoded {version} creation log has an error for {pool_id}: "
                    f"{match['event__decode_error']}"
                )
            token0 = str(match[token0_column]).lower()
            token1 = str(match[token1_column]).lower()
            if not _valid_address(token0) or not _valid_address(token1):
                raise ValueError(
                    f"decoded {version} creation log has malformed tokens for {pool_id}"
                )
            recovered[(version, pool_id)] = {
                "token0_addr": token0,
                "token1_addr": token1,
                "pair_metadata_recovered": True,
                "pair_metadata_recovery_method": str(spec["method"]),
                "pair_metadata_creation_block": int(match["block_number"]),
                "pair_metadata_creation_tx": str(match["transaction_hash"]).lower(),
                "pair_metadata_creation_log_index": int(match["log_index"]),
                "pair_metadata_creation_emitter": str(match["address"]).lower(),
            }

    output: list[dict[str, Any]] = []
    for event in events.iter_rows(named=True):
        missing = event["token0_addr"] is None and event["token1_addr"] is None
        if missing:
            key = (str(event["swap_version"]), str(event["pool"]).lower())
            metadata = recovered[key]
            snapshot_block = int(event["victim_block"]) - 1
            if int(metadata["pair_metadata_creation_block"]) > snapshot_block:
                raise ValueError(
                    f"pair metadata creation for {key[1]} is after victim snapshot"
                )
            event.update(metadata)
        else:
            event.update(
                {
                    "pair_metadata_recovered": False,
                    "pair_metadata_recovery_method": None,
                    "pair_metadata_creation_block": None,
                    "pair_metadata_creation_tx": None,
                    "pair_metadata_creation_log_index": None,
                    "pair_metadata_creation_emitter": None,
                }
            )
        output.append(event)
    return pl.DataFrame(output, infer_schema_length=None)


def load_events_and_links(
    victims_path: Path,
    pools_path: Path,
    creation_logs_root: Path,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    victims = pl.read_parquet(victims_path)
    event_keys = ["front_tx", "victim_tx", "back_tx"]
    event_columns = [
        *event_keys,
        "front_block",
        "victim_block",
        "victim_tx_index",
        "victim_sender",
        "back_block",
        "pool",
        "swap_version",
        "token0_addr",
        "token1_addr",
        "token0_symbol",
        "token1_symbol",
        "front_token_in",
        "front_token_out",
        "total_victim_amount_in",
    ]
    missing = set(event_columns) - set(victims.columns)
    if missing:
        raise ValueError(
            "victim-event table is missing required columns: "
            f"{sorted(missing)}"
        )
    if sum(victims.select(event_columns).null_count().row(0)):
        nullable_pair_metadata = {
            "token0_addr",
            "token1_addr",
            "token0_symbol",
            "token1_symbol",
        }
        required_non_null = [
            column for column in event_columns if column not in nullable_pair_metadata
        ]
        if sum(victims.select(required_non_null).null_count().row(0)):
            raise ValueError("victim-event table contains null required values")
    if victims.select(event_keys).unique().height != victims.height:
        raise ValueError("victim-event table contains duplicate events")
    if victims.filter(
        (pl.col("front_block") > pl.col("victim_block"))
        | (pl.col("victim_block") > pl.col("back_block"))
    ).height:
        raise ValueError("victim receipt block lies outside the sandwich interval")

    events = (
        recover_missing_pair_metadata(victims, creation_logs_root)
        .sort(event_keys)
        .with_row_index("event_id")
    )

    creations = pl.read_parquet(pools_path).with_row_index("creation_row_id")
    history: dict[tuple[str, str], list[tuple[int, int, int]]] = defaultdict(list)
    creation_rows: dict[int, dict[str, Any]] = {}
    for row in creations.iter_rows(named=True):
        key = pair_key(row["token0"], row["token1"])
        if key is None:
            continue
        creation_id = int(row["creation_row_id"])
        creation_rows[creation_id] = row
        history[key].append(
            (int(row["block_number"]), int(row["tx_index"]), creation_id)
        )
    for rows in history.values():
        rows.sort()

    enriched_events: list[dict[str, Any]] = []
    links: list[dict[str, Any]] = []
    candidate_ids: set[int] = set()
    for event in events.iter_rows(named=True):
        key = pair_key(event["token0_addr"], event["token1_addr"])
        if key is None:
            enriched_events.append(
                {
                    **event,
                    "pair_metadata_available": False,
                    "created_pool_count_raw": None,
                    "created_pool_types": None,
                }
            )
            continue
        rows = history.get(key, [])
        snapshot_block = int(event["victim_block"]) - 1
        cutoff = history_cutoff_count(rows, snapshot_block)
        active_rows = rows[:cutoff]
        created_types = [
            creation_rows[creation_id]["pool_type"]
            for _, _, creation_id in active_rows
        ]
        enriched_events.append(
            {
                **event,
                "pair_metadata_available": True,
                "created_pool_count_raw": cutoff,
                "created_pool_types": created_types,
            }
        )
        for slot, (_, _, creation_id) in enumerate(active_rows):
            candidate_ids.add(creation_id)
            links.append(
                {
                    "event_id": int(event["event_id"]),
                    "candidate_slot": slot,
                    "creation_row_id": creation_id,
                }
            )

    event_frame = pl.DataFrame(enriched_events, infer_schema_length=None)
    link_frame = pl.DataFrame(
        links,
        schema={
            "event_id": pl.UInt32,
            "candidate_slot": pl.Int64,
            "creation_row_id": pl.UInt32,
        },
    )
    candidate_frame = pl.DataFrame(
        [creation_rows[creation_id] for creation_id in sorted(candidate_ids)],
        schema=creations.schema,
    )
    return event_frame, link_frame, candidate_frame


def unresolved_state(row: dict[str, Any]) -> dict[str, Any]:
    pool_type = row["pool_type"]
    pool = row["candidate_pool"]
    emitter = row["candidate_emitter"]
    if pool_type not in SUPPORTED_TYPES:
        error = "unsupported pool type"
    elif pool is None:
        error = row["identifier_error"] or "pool identifier unavailable"
    elif pool_type == V4_TYPE and emitter != V4_POOL_MANAGER:
        error = "unsupported V4 PoolManager"
    else:
        error = "state call not scheduled"
    return {
        "reserve0_raw": None,
        "reserve1_raw": None,
        "active_liquidity_raw": None,
        # A recognized creation event with a recovered identifier is a
        # pool when its historical state call fails.  A missing identifier is
        # unknown, while verified signature collisions override this to False
        # in query_states().
        "pool_is_valid": True if pool is not None else None,
        "is_active": None,
        "state_method": "unresolved",
        "liquidity_error": error,
    }


def canonical_pool_identity(row: dict[str, Any]) -> tuple[tuple[Any, ...], bool]:
    """Return a chain-scoped physical pool identity and whether it is known."""
    pool = row["candidate_pool"]
    if pool is None:
        return ("creation_row", int(row["creation_row_id"])), False
    if row["pool_type"] == BALANCER_V2_TYPE:
        pool_id = row.get("candidate_pool_id")
        emitter = row.get("candidate_emitter")
        if pool_id is None or emitter is None:
            return ("creation_row", int(row["creation_row_id"])), False
        return ("eip155:1:balancer_v2", emitter, pool_id), True
    if row["pool_type"] == BANCOR_V3_TYPE:
        # One Bancor V3 logical pool exists per base token.  The managing
        # PoolCollection can migrate, so the stable venue key is Network plus
        # base token rather than either collection address.
        return ("eip155:1:bancor_v3", BANCOR_NETWORK, pool), True
    if row["pool_type"] == V4_TYPE:
        return ("eip155:1:v4", row["candidate_emitter"], pool), True
    return ("eip155:1:address", pool), True


def format_pool_identity(identity: tuple[Any, ...]) -> str:
    return ":".join(str(value) for value in identity)


def attach_states(
    long_frame: pl.DataFrame,
    states: dict[tuple[Any, ...], dict[str, Any]],
) -> pl.DataFrame:
    output_rows = []
    for row in long_frame.iter_rows(named=True):
        key = state_key_for_row(row)
        state = dict(states.get(key, unresolved_state(row)))
        state.setdefault(
            "pool_is_valid",
            True if row["candidate_pool"] is not None else None,
        )
        # The sandwiched source pool is counted by construction. A V3 source
        # can report zero current-range liquidity at victim_block - 1 although
        # the front-run in the victim's own block swapped through it
        # successfully, so it reaches initialized liquidity. Count it as
        # active, and flag it so its baseline state is not modeled.
        inferred_from_observed_swap = (
            row.get("is_sandwiched_pool") is True
            and state.get("is_active") is False
            and state.get("state_method") == "v3_current_liquidity"
            and row.get("front_block") is not None
            and int(row["front_block"]) == int(row["victim_block"])
        )
        if inferred_from_observed_swap:
            state["is_active"] = True
        state_is_active = state["is_active"]
        state["state_is_active"] = state_is_active
        state["activity_inferred_from_observed_swap"] = (
            inferred_from_observed_swap
        )
        identity, identity_resolved = canonical_pool_identity(row)
        output_rows.append(
            {
                **row,
                **state,
                "canonical_pool_key": format_pool_identity(identity),
                "pool_identity_resolved": identity_resolved,
            }
        )
    return pl.DataFrame(output_rows, infer_schema_length=None)


def make_event_summary(
    events: pl.DataFrame,
    activity: pl.DataFrame,
) -> pl.DataFrame:
    activity_by_event: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in activity.iter_rows(named=True):
        activity_by_event[int(row["event_id"])].append(row)

    summary_rows = []
    for event in events.iter_rows(named=True):
        rows = activity_by_event.get(int(event["event_id"]), [])
        created_raw = event["created_pool_count_raw"]

        # Creation rows are not always unique pools.  Recover identifiers
        # first, discard creation-signature collisions that were verified not
        # to be AMM pools, then collapse repeated creation events onto the
        # canonical contract address (or PoolManager + poolId for V4).  Rows
        # whose identifier cannot be recovered remain distinct and unresolved.
        invalid_creation_rows = [
            row for row in rows if row.get("pool_is_valid") is False
        ]
        pool_rows = [
            row for row in rows if row.get("pool_is_valid") is not False
        ]
        canonical: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
        for row in pool_rows:
            identity, _ = canonical_pool_identity(row)
            canonical[identity].append(row)

        canonical_rows: list[dict[str, Any]] = []
        for identity, identity_rows in canonical.items():
            non_null_states = {
                row["is_active"]
                for row in identity_rows
                if row["is_active"] is not None
            }
            state_conflict = len(non_null_states) > 1
            if state_conflict or not non_null_states:
                is_active = None
            else:
                is_active = non_null_states.pop()
            _, identity_resolved = canonical_pool_identity(identity_rows[0])
            canonical_rows.append(
                {
                    "identity": format_pool_identity(identity),
                    "identity_resolved": identity_resolved,
                    "is_active": is_active,
                    "state_conflict": state_conflict,
                    "is_verified_source": (
                        identity_resolved
                        and any(
                            row.get("pool_is_valid") is True
                            and row["is_sandwiched_pool"] is True
                            for row in identity_rows
                        )
                    ),
                    "pool_types": sorted(
                        {row["pool_type"] for row in identity_rows}
                    ),
                    "unsupported": all(
                        row["pool_type"] not in SUPPORTED_TYPES
                        for row in identity_rows
                    ),
                    "identifier_error": all(
                        row["candidate_pool"] is None
                        and row["pool_type"] in SUPPORTED_TYPES
                        for row in identity_rows
                    ),
                    "state_error": any(
                        row["candidate_pool"] is not None
                        and row["pool_type"] in SUPPORTED_TYPES
                        and row["liquidity_error"] is not None
                        for row in identity_rows
                    ),
                }
            )

        created = None if created_raw is None else len(canonical_rows)
        identified = sum(row["identity_resolved"] for row in canonical_rows)
        unidentified = (
            None if created is None else int(created) - identified
        )
        identified_creation_rows = sum(
            row["candidate_pool"] is not None for row in pool_rows
        )
        duplicate_identified = identified_creation_rows - identified
        resolved = sum(row["is_active"] is not None for row in canonical_rows)
        active = sum(row["is_active"] is True for row in canonical_rows)
        inactive = sum(row["is_active"] is False for row in canonical_rows)
        unknown = None if created is None else int(created) - resolved
        source_rows = [
            row for row in canonical_rows if row["is_verified_source"]
        ]
        source_match_count = len(source_rows)
        exactly_one_source_match = source_match_count == 1
        source_active = (
            source_rows[0]["is_active"] if len(source_rows) == 1 else None
        )
        recovered_identifiers = [
            row["candidate_pool"]
            for row in pool_rows
            if row["candidate_pool"] is not None
        ]
        summary_rows.append(
            {
                **event,
                "created_pool_count": created,
                "canonical_identified_pool_count": (
                    identified if created is not None else None
                ),
                "unidentified_creation_count": unidentified,
                "duplicate_identified_creation_count": (
                    duplicate_identified if created is not None else None
                ),
                "invalid_pool_creation_row_count": len(invalid_creation_rows),
                "created_pool_count_min": (
                    identified if created is not None else None
                ),
                "created_pool_count_max": created,
                "created_pool_count_exact": (
                    created
                    if unidentified == 0 and exactly_one_source_match
                    else None
                ),
                "all_pool_identities_resolved": unidentified == 0,
                "verified_sandwiched_pool_match_count": source_match_count,
                "exactly_one_verified_sandwiched_pool_match": (
                    exactly_one_source_match
                ),
                "resolved_pool_count": resolved if created is not None else None,
                "known_active_pool_count": active if created is not None else None,
                "known_inactive_pool_count": inactive if created is not None else None,
                "unknown_activity_pool_count": unknown,
                "active_pool_count_min": active if created is not None else None,
                "active_pool_count_max": (
                    active + unknown if unknown is not None else None
                ),
                "active_pool_count_exact": (
                    active
                    if unknown == 0 and exactly_one_source_match
                    else None
                ),
                "all_pool_activity_resolved": (
                    unknown == 0 if unknown is not None else False
                ),
                "sandwiched_pool_active": source_active,
                "activity_count_semantics": (
                    "strict_end_of_victim_previous_block"
                ),
                "snapshot_block": (
                    int(event["victim_block"]) - 1
                    if event["victim_block"] is not None
                    else None
                ),
                "snapshot_semantics": "end_of_victim_block_minus_one",
                "active_pool_types": [
                    pool_type
                    for row in canonical_rows
                    if row["is_active"] is True
                    for pool_type in row["pool_types"]
                ],
                "inactive_pool_types": [
                    pool_type
                    for row in canonical_rows
                    if row["is_active"] is False
                    for pool_type in row["pool_types"]
                ],
                "unknown_activity_pool_types": [
                    pool_type
                    for row in canonical_rows
                    if row["is_active"] is None
                    for pool_type in row["pool_types"]
                ],
                "unsupported_pool_count": sum(
                    row["unsupported"] for row in canonical_rows
                ),
                "identifier_error_pool_count": sum(
                    row["identifier_error"] for row in canonical_rows
                ),
                "state_rpc_error_pool_count": sum(
                    row["state_error"] for row in canonical_rows
                ),
                "canonical_state_conflict_count": sum(
                    row["state_conflict"] for row in canonical_rows
                ),
                "recovered_pool_identifier_count": len(recovered_identifiers),
                "duplicate_recovered_identifier_count": duplicate_identified,
            }
        )
    return pl.DataFrame(summary_rows, infer_schema_length=None)


def print_summary(events: pl.DataFrame, activity: pl.DataFrame) -> None:
    print(
        events.select(
            pl.len().alias("round_trips"),
            pl.col("pair_metadata_available").sum().alias("pair_countable"),
            pl.col("created_pool_count_raw").sum().alias("raw_pool_observations"),
            pl.col("created_pool_count").sum().alias("canonical_pool_observations"),
            pl.col("all_pool_activity_resolved").sum().alias(
                "fully_resolved_round_trips"
            ),
            pl.col("known_active_pool_count").sum().alias("active_pool_observations"),
            pl.col("known_inactive_pool_count").sum().alias(
                "inactive_pool_observations"
            ),
            pl.col("unknown_activity_pool_count").sum().alias(
                "unknown_pool_observations"
            ),
            pl.col("invalid_pool_creation_row_count").sum().alias(
                "excluded_non_pool_log_observations"
            ),
        )
    )
    print(
        events.filter(pl.col("all_pool_activity_resolved")).group_by(
            ["created_pool_count", "active_pool_count_exact"]
        ).agg(
            pl.len().alias("victim_events"),
        ).sort(["created_pool_count", "active_pool_count_exact"])
    )
    print(
        activity.group_by("pool_type").agg(
            pl.len().alias("state_rows"),
            (pl.col("pool_is_valid") == False).sum().alias(  # noqa: E712
                "excluded_non_pool_rows"
            ),
            (
                (pl.col("pool_is_valid") != False)  # noqa: E712
                & pl.col("is_active").is_not_null()
            ).sum().alias("resolved_pool_states"),
            (
                (pl.col("pool_is_valid") != False)  # noqa: E712
                & (pl.col("is_active") == True)  # noqa: E712
            ).sum().alias("active"),
            (
                (pl.col("pool_is_valid") != False)  # noqa: E712
                & (pl.col("is_active") == False)  # noqa: E712
            ).sum().alias("inactive"),
        ).sort("state_rows", descending=True)
    )


def main() -> None:
    args = parse_args()
    events, links, candidates = load_events_and_links(
        args.victims,
        args.pools,
        args.creation_logs,
    )
    events = recover_missing_token_symbols(
        events, args.rpc_url, args.batch_size, args.workers
    )
    print(
        f"Loaded {events.height:,} sandwich-victim events, "
        f"{links.height:,} pool observations, and "
        f"{candidates.height:,} unique creation rows."
    )

    candidates = recover_pool_identifiers(
        args.rpc_url,
        candidates,
        args.batch_size,
        args.workers,
    )
    long_frame = (
        links.join(events, on="event_id", how="left")
        .join(candidates, on="creation_row_id", how="left")
        .with_columns((pl.col("victim_block") - 1).alias("snapshot_block"))
        .with_columns(
            (
                pl.col("candidate_pool").str.to_lowercase()
                == pl.col("pool").str.to_lowercase()
            ).alias("is_sandwiched_pool")
        )
        .sort("event_id", "candidate_slot")
    )
    states = query_states(
        args.rpc_url,
        long_frame.to_dicts(),
        args.batch_size,
        args.workers,
    )
    activity = attach_states(long_frame, states)
    event_summary = make_event_summary(events, activity)

    victim_summary_columns = [
        "front_tx",
        "victim_tx",
        "back_tx",
        "victim_block",
        "victim_tx_index",
        "pair_metadata_available",
        "pair_metadata_recovered",
        "pair_metadata_recovery_method",
        "pair_metadata_creation_block",
        "pair_metadata_creation_tx",
        "pair_metadata_creation_log_index",
        "pair_metadata_creation_emitter",
        "created_pool_count_raw",
        "created_pool_count",
        "canonical_identified_pool_count",
        "unidentified_creation_count",
        "duplicate_identified_creation_count",
        "invalid_pool_creation_row_count",
        "created_pool_count_min",
        "created_pool_count_max",
        "created_pool_count_exact",
        "all_pool_identities_resolved",
        "verified_sandwiched_pool_match_count",
        "exactly_one_verified_sandwiched_pool_match",
        "resolved_pool_count",
        "known_active_pool_count",
        "known_inactive_pool_count",
        "unknown_activity_pool_count",
        "active_pool_count_min",
        "active_pool_count_max",
        "active_pool_count_exact",
        "all_pool_activity_resolved",
        "sandwiched_pool_active",
        "activity_count_semantics",
        "snapshot_block",
        "snapshot_semantics",
        "created_pool_types",
        "active_pool_types",
        "inactive_pool_types",
        "unknown_activity_pool_types",
    ]
    event_keys = ["front_tx", "victim_tx", "back_tx"]
    victims = pl.read_parquet(args.victims).join(
        event_summary.select(event_keys),
        on=event_keys,
        how="semi",
    )
    victims_with_activity = victims.join(
        event_summary.select(victim_summary_columns),
        on=event_keys,
        how="left",
        validate="1:1",
    )

    counts_columns = [
        "event_id",
        "front_tx",
        "victim_tx",
        "back_tx",
        "front_block",
        "victim_block",
        "victim_tx_index",
        "back_block",
        "date",
        "pool",
        "swap_version",
        "token0_addr",
        "token1_addr",
        "token0_symbol",
        "token1_symbol",
        "pair_metadata_available",
        "pair_metadata_recovered",
        "pair_metadata_recovery_method",
        "pair_metadata_creation_block",
        "pair_metadata_creation_tx",
        "pair_metadata_creation_log_index",
        "pair_metadata_creation_emitter",
        "created_pool_count_raw",
        "created_pool_count",
        "canonical_identified_pool_count",
        "unidentified_creation_count",
        "duplicate_identified_creation_count",
        "invalid_pool_creation_row_count",
        "created_pool_count_min",
        "created_pool_count_max",
        "created_pool_count_exact",
        "all_pool_identities_resolved",
        "verified_sandwiched_pool_match_count",
        "exactly_one_verified_sandwiched_pool_match",
        "known_active_pool_count",
        "known_inactive_pool_count",
        "unknown_activity_pool_count",
        "active_pool_count_min",
        "active_pool_count_max",
        "active_pool_count_exact",
        "all_pool_activity_resolved",
        "sandwiched_pool_active",
        "activity_count_semantics",
        "snapshot_block",
        "snapshot_semantics",
        "unsupported_pool_count",
        "identifier_error_pool_count",
        "state_rpc_error_pool_count",
        "canonical_state_conflict_count",
    ]
    counts = event_summary.select(counts_columns).with_columns(
        pl.col("token0_symbol").map_elements(
            escape_control_characters, return_dtype=pl.String
        ),
        pl.col("token1_symbol").map_elements(
            escape_control_characters, return_dtype=pl.String
        ),
    )
    distribution = (
        event_summary.filter(pl.col("pair_metadata_available"))
        .group_by(
            [
                "created_pool_count",
                "created_pool_count_min",
                "created_pool_count_max",
                "all_pool_identities_resolved",
                "active_pool_count_exact",
                "active_pool_count_min",
                "active_pool_count_max",
                "all_pool_activity_resolved",
            ]
        )
        .agg(
            pl.len().alias("victim_events"),
        )
        .sort(
            [
                "created_pool_count",
                "all_pool_identities_resolved",
                "all_pool_activity_resolved",
                "active_pool_count_min",
                "active_pool_count_max",
            ],
            descending=[False, True, True, False, False],
        )
    )

    for output in (
        args.long_output,
        args.event_output,
        args.victim_output,
        args.counts_csv,
        args.distribution_csv,
    ):
        output.parent.mkdir(parents=True, exist_ok=True)
    activity.write_parquet(args.long_output)
    event_summary.write_parquet(args.event_output)
    victims_with_activity.write_parquet(args.victim_output)
    counts.write_csv(args.counts_csv)
    distribution.write_csv(args.distribution_csv)
    print(f"Wrote pool-level activity to {args.long_output}")
    print(f"Wrote event summary to {args.event_output}")
    print(f"Wrote enriched victim rows to {args.victim_output}")
    print(f"Wrote event-level scalar counts to {args.counts_csv}")
    print(f"Wrote created-vs-active distribution to {args.distribution_csv}")
    print_summary(event_summary, activity)


if __name__ == "__main__":
    main()
