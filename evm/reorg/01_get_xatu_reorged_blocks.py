"""Find noncanonical block identities from public Xatu data.

The script reads Xatu reorg events in a date window, walks old-head branches,
records incomplete ancestry, and removes any candidate that a canonical
execution/header comparison identifies as final canonical. The window defaults
to the study window and is set with --start-date, --end-date, --start-block and
--end-block.

The script writes its outputs and prints the counts and SHA-256 digests it
computed; the inventory digest is also written next to the inventory and
checked by stages 2 and 3.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import time
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path

import duckdb
import polars as pl

from pipeline_common import (
    HASH_RE,
    INVENTORY_COLUMNS,
    inventory_digest,
    validate_inventory,
    write_parquet_atomic,
    write_text_atomic,
)


# Study window defaults. Dates select the Xatu daily partitions, execution
# block numbers select the stale blocks kept in the inventory.
START_DATE = date(2023, 7, 1)
END_DATE = date(2026, 6, 30)
START_EXECUTION_BLOCK = 17_595_510
END_EXECUTION_BLOCK = 25_433_938
# Largest reorg depth accepted from an event. Other depths add no wanted slots.
MAX_REORG_DEPTH = 64
# Slots read before (event slot - depth) for the ancestry of a branch.
ANCESTOR_PADDING_SLOTS = 2
# Most parent-root steps walked from an old head before the walk stops.
MAX_PARENT_STEPS = 71

BASE_URL = "https://data.ethpandaops.io/xatu/mainnet/databases/default"
HERE = Path(__file__).resolve().parent
DATA = HERE / "data"
REORG_EVENTS = DATA / "xatu_reorg_events.parquet"
TARGET_ROOTS = DATA / "xatu_target_roots.parquet"
WANTED_SLOTS = DATA / "xatu_wanted_slots.parquet"
BLOCK_METADATA = DATA / "xatu_block_metadata.parquet"
CANONICAL_BLOCKS = DATA / "xatu_canonical_blocks.parquet"
OUTPUT = DATA / "reorged_blocks.parquet"
LINKS = DATA / "reorged_block_links.parquet"
CLUSTER_OUTCOMES = DATA / "reorg_cluster_outcomes.parquet"
EXCLUDED_FINAL_CANONICAL = DATA / "excluded_final_canonical_blocks.parquet"
XATU_WINDOW = DATA / "xatu_window.json"
INVENTORY_SHA256 = DATA / "reorged_blocks.sha256"
CANONICAL_RPC_CACHE = DATA / "canonical_execution_hashes.parquet"
CANONICAL_BEACON_CACHE = DATA / "canonical_beacon_roots.parquet"
CANONICAL_RPC_URL = "https://ethereum-rpc.publicnode.com"
CANONICAL_BEACON_URL = "https://ethereum-beacon-api.publicnode.com"
CANONICAL_RPC_TIMEOUT_SECONDS = 30
CANONICAL_RPC_DELAY_SECONDS = 0.1


def dates() -> list[date]:
    count = (END_DATE - START_DATE).days + 1
    return [START_DATE + timedelta(days=offset) for offset in range(count)]


def urls(table: str) -> list[str]:
    return [
        f"{BASE_URL}/{table}/{day.year}/{day.month}/{day.day}.parquet"
        for day in dates()
    ]


def sql_string(value: str | Path) -> str:
    return str(value).replace("'", "''")


def sql_list(values: list[str]) -> str:
    return "[" + ",".join(f"'{sql_string(value)}'" for value in values) + "]"


def copy_query(connection: duckdb.DuckDBPyConnection, query: str, output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_suffix(output.suffix + ".tmp")
    temporary.unlink(missing_ok=True)
    connection.execute(
        f"COPY ({query}) TO '{sql_string(temporary)}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    temporary.replace(output)


def fetch_reorg_events(connection: duckdb.DuckDBPyConnection) -> None:
    if REORG_EVENTS.exists():
        return
    print("1/3 reading Xatu reorg-event partitions")
    source = sql_list(urls("beacon_api_eth_v1_events_chain_reorg"))
    copy_query(
        connection,
        f"""
        SELECT
            CAST(slot AS UBIGINT) AS slot,
            CAST(depth AS BIGINT) AS depth,
            lower(CAST(old_head_block AS VARCHAR)) AS old_head_block,
            lower(CAST(new_head_block AS VARCHAR)) AS new_head_block
        FROM read_parquet({source}, union_by_name = true)
        """,
        REORG_EVENTS,
    )


def make_targets() -> pl.DataFrame:
    observations = pl.read_parquet(REORG_EVENTS).filter(
        pl.col("old_head_block").str.contains(HASH_RE.pattern)
        & pl.col("new_head_block").str.contains(HASH_RE.pattern)
    )
    # Depth values of 32768 or more are read as wrapped unsigned 16-bit
    # values, and 65536 - depth gives the depth.
    normalized_depth = (
        pl.when(pl.col("depth") >= 32768)
        .then(65536 - pl.col("depth"))
        .otherwise(pl.col("depth"))
    )
    clusters = (
        observations.with_columns(normalized_depth.alias("normalized_depth"))
        .with_columns(
            pl.when(pl.col("normalized_depth").is_between(1, MAX_REORG_DEPTH))
            .then(pl.col("normalized_depth"))
            .otherwise(None)
            .alias("valid_depth")
        )
        .group_by(["slot", "old_head_block", "new_head_block"])
        .agg(pl.col("valid_depth").max())
        .sort(["slot", "old_head_block", "new_head_block"])
        .with_row_index("reorg_cluster_id", offset=1)
    )

    roots = (
        pl.concat(
            [
                clusters.select(pl.col("old_head_block").alias("block_root")),
                clusters.select(pl.col("new_head_block").alias("block_root")),
            ]
        )
        .unique()
        .sort("block_root")
    )
    write_parquet_atomic(roots, TARGET_ROOTS)

    wanted: set[int] = set()
    for row in clusters.iter_rows(named=True):
        if row["valid_depth"] is None:
            continue
        depth = int(row["valid_depth"])
        first = max(0, int(row["slot"]) - depth - ANCESTOR_PADDING_SLOTS)
        wanted.update(range(first, int(row["slot"]) + 2))
    write_parquet_atomic(
        pl.DataFrame({"slot": sorted(wanted)}, schema={"slot": pl.UInt64}),
        WANTED_SLOTS,
    )
    return clusters


def fetch_block_metadata(connection: duckdb.DuckDBPyConnection) -> None:
    target_roots = sql_string(TARGET_ROOTS.resolve())
    wanted_slots = sql_string(WANTED_SLOTS.resolve())

    if not BLOCK_METADATA.exists():
        print("2/3 reading nearby Xatu beacon blocks")
        source = sql_list(urls("beacon_api_eth_v2_beacon_block"))
        copy_query(
            connection,
            f"""
            SELECT
                CAST(slot AS UBIGINT) AS slot,
                lower(CAST(block_root AS VARCHAR)) AS block_root,
                lower(CAST(parent_root AS VARCHAR)) AS beacon_parent_root,
                lower(CAST(execution_payload_block_hash AS VARCHAR))
                    AS execution_block_hash,
                CAST(execution_payload_block_number AS UBIGINT)
                    AS execution_block_number,
                lower(CAST(execution_payload_parent_hash AS VARCHAR))
                    AS execution_parent_hash,
                CAST(execution_payload_transactions_count AS UBIGINT)
                    AS transaction_count
            FROM read_parquet({source}, union_by_name = true) AS blocks
            WHERE CAST(slot AS UBIGINT) IN (
                    SELECT slot FROM read_parquet('{wanted_slots}')
                )
               OR lower(CAST(block_root AS VARCHAR)) IN (
                    SELECT block_root FROM read_parquet('{target_roots}')
                )
            """,
            BLOCK_METADATA,
        )

    if not CANONICAL_BLOCKS.exists():
        print("3/3 reading matching final-canonical beacon blocks")
        source = sql_list(urls("canonical_beacon_block"))
        copy_query(
            connection,
            f"""
            SELECT DISTINCT
                CAST(slot AS UBIGINT) AS slot,
                lower(CAST(block_root AS VARCHAR)) AS block_root,
                lower(CAST(execution_payload_block_hash AS VARCHAR))
                    AS execution_block_hash,
                CAST(execution_payload_block_number AS UBIGINT)
                    AS execution_block_number
            FROM read_parquet({source}, union_by_name = true)
            WHERE CAST(slot AS UBIGINT) IN (
                SELECT slot FROM read_parquet('{wanted_slots}')
            )
               OR lower(CAST(block_root AS VARCHAR)) IN (
                    SELECT block_root FROM read_parquet('{target_roots}')
                )
            """,
            CANONICAL_BLOCKS,
        )


def fetch_canonical_hash_from_rpc(number: int) -> tuple[str | None, str]:
    payload = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": number,
            "method": "eth_getBlockByNumber",
            "params": [hex(number), False],
        }
    ).encode()
    request = urllib.request.Request(
        CANONICAL_RPC_URL,
        data=payload,
        headers={
            "Content-Type": "application/json",
            "User-Agent": "academic-reorged-block-collector/1.0",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(
            request, timeout=CANONICAL_RPC_TIMEOUT_SECONDS
        ) as response:
            envelope = json.loads(response.read())
    except urllib.error.HTTPError as error:
        return None, f"HTTP {error.code}"
    except json.JSONDecodeError as error:
        return None, f"malformed JSON: {error}"
    except UnicodeError as error:
        return None, f"invalid response encoding: {error}"
    except (
        urllib.error.URLError,
        TimeoutError,
        OSError,
        http.client.HTTPException,
    ) as error:
        return None, f"{type(error).__name__}: {error}"

    result = envelope.get("result") if isinstance(envelope, dict) else None
    if not isinstance(result, dict):
        return None, f"RPC error: {envelope.get('error') if isinstance(envelope, dict) else envelope}"
    try:
        returned_number = int(str(result.get("number")), 16)
    except (TypeError, ValueError):
        return None, "invalid canonical block number"
    block_hash = str(result.get("hash", "")).lower()
    if returned_number != number or not HASH_RE.fullmatch(block_hash):
        return None, "canonical block identity mismatch"
    return block_hash, ""


def augment_canonical_hashes(numbers: set[int]) -> dict[int, str]:
    rows_by_number: dict[int, dict] = {}
    if CANONICAL_RPC_CACHE.exists():
        cached = pl.read_parquet(CANONICAL_RPC_CACHE)
        required = {"execution_block_number", "execution_block_hash", "status", "error"}
        if required.issubset(cached.columns):
            for row in cached.iter_rows(named=True):
                rows_by_number[int(row["execution_block_number"])] = row

    recovered: dict[int, str] = {}
    for number in sorted(numbers):
        prior = rows_by_number.get(number)
        if prior is not None:
            block_hash = str(prior.get("execution_block_hash") or "").lower()
            if prior.get("status") == "FETCHED" and HASH_RE.fullmatch(block_hash):
                recovered[number] = block_hash
                continue
        block_hash, error = fetch_canonical_hash_from_rpc(number)
        rows_by_number[number] = {
            "execution_block_number": number,
            "execution_block_hash": block_hash,
            "status": "FETCHED" if block_hash is not None else "UNAVAILABLE",
            "error": error,
        }
        if block_hash is not None:
            recovered[number] = block_hash
        time.sleep(CANONICAL_RPC_DELAY_SECONDS)

    cache = pl.DataFrame(
        [rows_by_number[number] for number in sorted(rows_by_number)],
        schema={
            "execution_block_number": pl.UInt64,
            "execution_block_hash": pl.String,
            "status": pl.String,
            "error": pl.String,
        },
    )
    write_parquet_atomic(cache, CANONICAL_RPC_CACHE)
    return recovered


def fetch_canonical_beacon_root(slot: int) -> tuple[str | None, str]:
    request = urllib.request.Request(
        f"{CANONICAL_BEACON_URL}/eth/v1/beacon/headers/{slot}",
        headers={"User-Agent": "academic-reorged-block-collector/1.0"},
    )
    try:
        with urllib.request.urlopen(
            request, timeout=CANONICAL_RPC_TIMEOUT_SECONDS
        ) as response:
            envelope = json.loads(response.read())
    except urllib.error.HTTPError as error:
        return None, f"HTTP {error.code}"
    except (json.JSONDecodeError, UnicodeError) as error:
        return None, f"malformed response: {error}"
    except (
        urllib.error.URLError,
        TimeoutError,
        OSError,
        http.client.HTTPException,
    ) as error:
        return None, f"{type(error).__name__}: {error}"

    data = envelope.get("data") if isinstance(envelope, dict) else None
    message = (
        data.get("header", {}).get("message", {}) if isinstance(data, dict) else {}
    )
    block_root = str(data.get("root", "")).lower() if isinstance(data, dict) else ""
    try:
        returned_slot = int(message.get("slot"))
    except (TypeError, ValueError):
        return None, "invalid canonical beacon slot"
    if (
        returned_slot != slot
        or data.get("canonical") is not True
        or not HASH_RE.fullmatch(block_root)
    ):
        return None, "canonical beacon identity mismatch"
    return block_root, ""


def augment_canonical_beacon_roots(slots: set[int]) -> dict[int, str]:
    rows_by_slot: dict[int, dict] = {}
    if CANONICAL_BEACON_CACHE.exists():
        cached = pl.read_parquet(CANONICAL_BEACON_CACHE)
        required = {"slot", "canonical_beacon_root", "status", "error"}
        if required.issubset(cached.columns):
            for row in cached.iter_rows(named=True):
                rows_by_slot[int(row["slot"])] = row

    recovered: dict[int, str] = {}
    for slot in sorted(slots):
        prior = rows_by_slot.get(slot)
        if prior is not None:
            block_root = str(prior.get("canonical_beacon_root") or "").lower()
            if prior.get("status") == "FETCHED" and HASH_RE.fullmatch(block_root):
                recovered[slot] = block_root
                continue
        block_root, error = fetch_canonical_beacon_root(slot)
        rows_by_slot[slot] = {
            "slot": slot,
            "canonical_beacon_root": block_root,
            "status": "FETCHED" if block_root is not None else "UNAVAILABLE",
            "error": error,
        }
        if block_root is not None:
            recovered[slot] = block_root
        time.sleep(CANONICAL_RPC_DELAY_SECONDS)

    cache = pl.DataFrame(
        [rows_by_slot[slot] for slot in sorted(rows_by_slot)],
        schema={
            "slot": pl.UInt64,
            "canonical_beacon_root": pl.String,
            "status": pl.String,
            "error": pl.String,
        },
    )
    write_parquet_atomic(cache, CANONICAL_BEACON_CACHE)
    return recovered


def one_value_per_root(blocks: pl.DataFrame, column: str) -> None:
    conflicts = (
        blocks.filter(pl.col(column).is_not_null())
        .group_by("block_root")
        .agg(pl.col(column).n_unique().alias("variants"))
        .filter(pl.col("variants") > 1)
    )
    if conflicts.height:
        raise ValueError(f"Xatu has conflicting {column} values for a block root")


def rows_digest(frame: pl.DataFrame, sort_by: str) -> str:
    digest = hashlib.sha256()
    for row in frame.sort(sort_by).iter_rows(named=True):
        digest.update(
            json.dumps(row, sort_keys=True, separators=(",", ":")).encode("utf-8")
        )
        digest.update(b"\n")
    return digest.hexdigest()


def reconstruct_links(
    clusters: pl.DataFrame,
    nodes: dict[str, dict],
    canonical: set[str],
) -> tuple[list[dict], list[dict]]:
    links: list[dict] = []
    outcomes: list[dict] = []
    for cluster in clusters.iter_rows(named=True):
        root = cluster["old_head_block"]
        visited: set[str] = set()
        branch_nodes: list[tuple[int, dict]] = []
        steps = 0
        common_ancestor_root: str | None = None
        branch_complete = False
        branch_status = "incomplete_unknown"

        while True:
            if root in canonical:
                common_ancestor_root = root
                branch_complete = True
                branch_status = (
                    "reconstructed_to_final_canonical"
                    if branch_nodes
                    else "old_head_final_canonical"
                )
                break
            if root in visited:
                branch_status = "cycle_detected"
                break
            if steps >= MAX_PARENT_STEPS:
                branch_status = "walk_limit_reached"
                break
            visited.add(root)
            node = nodes.get(root)
            if node is None:
                branch_status = (
                    "old_head_not_found" if not branch_nodes else "parent_metadata_not_retained"
                )
                break
            branch_nodes.append((steps, node))
            root = node["beacon_parent_root"]
            steps += 1
            if root is None:
                branch_status = "parent_root_missing"
                break

        outcomes.append(
            {
                "reorg_cluster_id": int(cluster["reorg_cluster_id"]),
                "reorg_slot": int(cluster["slot"]),
                "old_head_block": cluster["old_head_block"],
                "new_head_block": cluster["new_head_block"],
                "valid_depth": (
                    None
                    if cluster["valid_depth"] is None
                    else int(cluster["valid_depth"])
                ),
                "branch_status": branch_status,
                "walked_block_count": len(branch_nodes),
                "common_ancestor_root": common_ancestor_root,
                "branch_complete": branch_complete,
            }
        )

        for branch_distance, node in branch_nodes:
            links.append(
                {
                    "reorg_cluster_id": int(cluster["reorg_cluster_id"]),
                    "reorg_slot": int(cluster["slot"]),
                    "old_head_block": cluster["old_head_block"],
                    "new_head_block": cluster["new_head_block"],
                    "branch_distance": branch_distance,
                    "block_root": node["block_root"],
                    "branch_status": branch_status,
                    "common_ancestor_root": common_ancestor_root,
                    "branch_complete": branch_complete,
                }
            )
    if not links:
        raise ValueError("no noncanonical branch links were reconstructed")
    return links, outcomes


def build_inventory(
    clusters: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    blocks = pl.read_parquet(BLOCK_METADATA).filter(
        pl.col("block_root").str.contains(HASH_RE.pattern)
    )
    identity_columns = [
        "slot",
        "beacon_parent_root",
        "execution_block_hash",
        "execution_block_number",
        "execution_parent_hash",
    ]
    for column in identity_columns:
        one_value_per_root(blocks, column)

    # Xatu sometimes emits both a sparse zero and a later hydrated positive
    # transaction count for one root. Keep that case, but reject two different
    # positive counts rather than silently choosing one.
    one_value_per_root(
        blocks.filter(pl.col("transaction_count") > 0), "transaction_count"
    )
    nodes_frame = blocks.group_by("block_root").agg(
        *[pl.col(column).drop_nulls().first() for column in identity_columns],
        pl.col("transaction_count").max(),
    )
    nodes = {row["block_root"]: row for row in nodes_frame.iter_rows(named=True)}
    canonical = set(
        pl.read_parquet(CANONICAL_BLOCKS)
        .filter(pl.col("block_root").str.contains(HASH_RE.pattern))
        .get_column("block_root")
        .to_list()
    )

    links, outcomes = reconstruct_links(clusters, nodes, canonical)
    links_frame = pl.DataFrame(links).sort(["reorg_cluster_id", "branch_distance"])
    by_root: dict[str, list[dict]] = {}
    for link in links:
        by_root.setdefault(link["block_root"], []).append(link)

    canonical_frame = pl.read_parquet(CANONICAL_BLOCKS).filter(
        pl.col("execution_block_number").is_not_null()
        & pl.col("execution_block_hash").str.contains(HASH_RE.pattern)
    )
    canonical_conflicts = (
        canonical_frame.group_by("execution_block_number")
        .agg(pl.col("execution_block_hash").n_unique().alias("variants"))
        .filter(pl.col("variants") > 1)
    )
    if canonical_conflicts.height:
        raise ValueError("canonical Xatu data has conflicting execution hashes")
    canonical_by_number = {
        int(row["execution_block_number"]): row["execution_block_hash"]
        for row in canonical_frame.group_by("execution_block_number")
        .agg(pl.col("execution_block_hash").first())
        .iter_rows(named=True)
    }
    canonical_source_by_number = {
        number: "xatu_final_canonical" for number in canonical_by_number
    }

    selected_nodes = {
        block_root: nodes[block_root]
        for block_root in by_root
        if nodes[block_root]["execution_block_number"] is not None
        and START_EXECUTION_BLOCK
        <= int(nodes[block_root]["execution_block_number"])
        <= END_EXECUTION_BLOCK
    }
    missing_canonical_numbers = {
        int(node["execution_block_number"])
        for node in selected_nodes.values()
        if int(node["execution_block_number"]) not in canonical_by_number
    }
    if missing_canonical_numbers:
        print(
            "resolving "
            f"{len(missing_canonical_numbers):,} canonical execution heights by RPC"
        )
        rpc_hashes = augment_canonical_hashes(missing_canonical_numbers)
        canonical_by_number.update(rpc_hashes)
        canonical_source_by_number.update(
            {number: "publicnode_eth_getBlockByNumber" for number in rpc_hashes}
        )
    unresolved_numbers = missing_canonical_numbers - set(canonical_by_number)
    if unresolved_numbers:
        raise ValueError(
            "canonical execution comparison failed for "
            f"{len(unresolved_numbers):,} heights; rerun stage 1"
        )

    reuse_slots = {
        int(node["slot"])
        for node in selected_nodes.values()
        if canonical_by_number[int(node["execution_block_number"])]
        == node["execution_block_hash"]
    }
    canonical_beacon_by_slot: dict[int, str] = {}
    if reuse_slots:
        print(f"checking {len(reuse_slots):,} payload-reuse slots against Beacon API")
        canonical_beacon_by_slot = augment_canonical_beacon_roots(reuse_slots)
    unresolved_slots = reuse_slots - set(canonical_beacon_by_slot)
    if unresolved_slots:
        raise ValueError(
            "canonical beacon comparison failed for "
            f"{len(unresolved_slots):,} slots; rerun stage 1"
        )

    final_canonical_roots = {
        block_root
        for block_root, node in selected_nodes.items()
        if canonical_by_number[int(node["execution_block_number"])]
        == node["execution_block_hash"]
        and canonical_beacon_by_slot[int(node["slot"])] == block_root
    }
    excluded_rows = [
        {
            "block_root": block_root,
            "slot": int(selected_nodes[block_root]["slot"]),
            "execution_block_hash": selected_nodes[block_root]["execution_block_hash"],
            "execution_block_number": int(
                selected_nodes[block_root]["execution_block_number"]
            ),
            "canonical_beacon_root": block_root,
            "canonical_execution_block_hash": selected_nodes[block_root][
                "execution_block_hash"
            ],
            "exclusion_reason": "FINAL_CANONICAL_BEACON_ROOT",
        }
        for block_root in sorted(final_canonical_roots)
    ]

    # The Xatu canonical extract omitted these roots. Add the Beacon-API-confirmed
    # roots and rewalk so retained children receive the nearest correct ancestor.
    if final_canonical_roots:
        links, outcomes = reconstruct_links(
            clusters, nodes, canonical | final_canonical_roots
        )
        links_frame = pl.DataFrame(links).sort(
            ["reorg_cluster_id", "branch_distance"]
        )
        by_root = {}
        for link in links:
            by_root.setdefault(link["block_root"], []).append(link)
        selected_nodes = {
            block_root: nodes[block_root]
            for block_root in by_root
            if nodes[block_root]["execution_block_number"] is not None
            and START_EXECUTION_BLOCK
            <= int(nodes[block_root]["execution_block_number"])
            <= END_EXECUTION_BLOCK
        }

    rows: list[dict] = []
    for block_root, node in selected_nodes.items():
        root_links = by_root[block_root]
        number = int(node["execution_block_number"])
        canonical_hash = canonical_by_number.get(int(number))
        if canonical_hash == node["execution_block_hash"]:
            disposition = "CANONICAL_PAYLOAD_REUSE"
            canonical_beacon_root = canonical_beacon_by_slot[int(node["slot"])]
            if canonical_beacon_root == block_root:
                raise ValueError("final-canonical beacon root remained after rewalk")
            canonical_beacon_source = "publicnode_beacon_header_by_slot"
            beacon_disposition = "NONCANONICAL_BY_CANONICAL_HEADER_COMPARISON"
        else:
            disposition = "DISTINCT_STALE_EXECUTION_PAYLOAD"
            canonical_beacon_root = None
            canonical_beacon_source = None
            beacon_disposition = "NONCANONICAL_BY_DISTINCT_EXECUTION_PAYLOAD"
        common_ancestors = sorted(
            {
                link["common_ancestor_root"]
                for link in root_links
                if link["common_ancestor_root"] is not None
            }
        )
        rows.append(
            {
                **node,
                "branch_complete": bool(common_ancestors),
                "branch_statuses": json.dumps(
                    sorted({link["branch_status"] for link in root_links}),
                    separators=(",", ":"),
                ),
                "common_ancestor_roots": json.dumps(
                    common_ancestors, separators=(",", ":")
                ),
                "minimum_branch_distance": min(
                    int(link["branch_distance"]) for link in root_links
                ),
                "reorg_cluster_count": len(
                    {int(link["reorg_cluster_id"]) for link in root_links}
                ),
                "canonical_beacon_root": canonical_beacon_root,
                "canonical_beacon_source": canonical_beacon_source,
                "beacon_disposition": beacon_disposition,
                "canonical_execution_block_hash": canonical_hash,
                "canonical_execution_source": canonical_source_by_number.get(number),
                "payload_disposition": disposition,
            }
        )

    result = pl.DataFrame(rows).select(INVENTORY_COLUMNS).sort("block_root")
    validate_inventory(result)
    selected_roots = set(result.get_column("block_root").to_list())
    selected_links = links_frame.filter(pl.col("block_root").is_in(selected_roots))
    excluded = pl.DataFrame(
        excluded_rows,
        schema={
            "block_root": pl.String,
            "slot": pl.UInt64,
            "execution_block_hash": pl.String,
            "execution_block_number": pl.UInt64,
            "canonical_beacon_root": pl.String,
            "canonical_execution_block_hash": pl.String,
            "exclusion_reason": pl.String,
        },
    ).sort("block_root")
    outcome_frame = pl.DataFrame(outcomes).sort("reorg_cluster_id")
    return result, selected_links, excluded, outcome_frame


def check_window() -> None:
    """Keep the Xatu extracts in DATA to the date window they were read for."""
    window = {"start_date": START_DATE.isoformat(), "end_date": END_DATE.isoformat()}
    extracts = [p for p in (REORG_EVENTS, BLOCK_METADATA, CANONICAL_BLOCKS) if p.exists()]
    if extracts and (
        not XATU_WINDOW.exists() or json.loads(XATU_WINDOW.read_text()) != window
    ):
        raise SystemExit(
            f"{DATA} holds Xatu extracts that were not read for the dates "
            f"{START_DATE} to {END_DATE}. Remove "
            f"{', '.join(p.name for p in extracts)} to read this window."
        )
    write_text_atomic(json.dumps(window) + "\n", XATU_WINDOW)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start-date", type=date.fromisoformat, default=START_DATE,
                        help="first UTC day of Xatu data to read (default: %(default)s)")
    parser.add_argument("--end-date", type=date.fromisoformat, default=END_DATE,
                        help="last UTC day of Xatu data to read (default: %(default)s)")
    parser.add_argument("--start-block", type=int, default=START_EXECUTION_BLOCK,
                        help="first execution block kept (default: %(default)s)")
    parser.add_argument("--end-block", type=int, default=END_EXECUTION_BLOCK,
                        help="last execution block kept (default: %(default)s)")
    args = parser.parse_args()
    if args.start_date > args.end_date or args.start_block > args.end_block:
        parser.error("the window must start at or before its end")
    return args


def main() -> None:
    global START_DATE, END_DATE, START_EXECUTION_BLOCK, END_EXECUTION_BLOCK
    args = parse_args()
    START_DATE, END_DATE = args.start_date, args.end_date
    START_EXECUTION_BLOCK, END_EXECUTION_BLOCK = args.start_block, args.end_block
    DATA.mkdir(parents=True, exist_ok=True)
    check_window()
    connection = duckdb.connect(config={"TimeZone": "UTC"})
    connection.execute("INSTALL httpfs")
    connection.execute("LOAD httpfs")
    connection.execute("SET enable_progress_bar = true")
    connection.execute("SET http_retries = 4")

    fetch_reorg_events(connection)
    clusters = make_targets()
    fetch_block_metadata(connection)
    result, links, excluded, outcomes = build_inventory(clusters)
    root_digest = hashlib.sha256(
        "".join(f"{root}\n" for root in result.get_column("block_root")).encode()
    ).hexdigest()
    candidate_roots = sorted(
        result.get_column("block_root").to_list()
        + excluded.get_column("block_root").to_list()
    )
    candidate_digest = hashlib.sha256(
        "".join(f"{root}\n" for root in candidate_roots).encode()
    ).hexdigest()
    # Every reorg cluster gets exactly one outcome row.
    if (
        outcomes.height != clusters.height
        or outcomes.get_column("reorg_cluster_id").n_unique() != outcomes.height
    ):
        raise ValueError(
            f"cluster outcome coverage: {outcomes.height:,} outcome rows for "
            f"{clusters.height:,} clusters"
        )
    outcome_counts = dict(outcomes.group_by("branch_status").len().iter_rows())
    outcome_digest = rows_digest(outcomes, "reorg_cluster_id")
    incomplete = result.filter(~pl.col("branch_complete")).height
    disposition_counts = dict(
        result.group_by("payload_disposition").len().iter_rows()
    )

    full_digest = inventory_digest(result)
    write_parquet_atomic(links, LINKS)
    write_parquet_atomic(outcomes, CLUSTER_OUTCOMES)
    write_parquet_atomic(excluded, EXCLUDED_FINAL_CANONICAL)
    write_parquet_atomic(result, OUTPUT)
    write_text_atomic(f"{full_digest}  {OUTPUT.name}\n", INVENTORY_SHA256)
    print(f"wrote {result.height:,} reorged block identities to {OUTPUT}")
    print(
        f"excluded {excluded.height:,} final-canonical roots to "
        f"{EXCLUDED_FINAL_CANONICAL}"
    )
    print(f"wrote {links.height:,} branch/block links to {LINKS}")
    print(f"wrote {outcomes.height:,} cluster outcomes to {CLUSTER_OUTCOMES}")
    print(f"pre-canonicality candidates: {len(candidate_roots):,}")
    print(f"incomplete-branch roots: {incomplete:,}")
    print(f"cluster outcomes: {outcome_counts}")
    print(f"root-list sha256: {root_digest}")
    print(f"candidate-root sha256: {candidate_digest}")
    print(f"full-inventory sha256: {full_digest}")
    print(f"cluster-outcome sha256: {outcome_digest}")
    print(f"payload dispositions: {disposition_counts}")


if __name__ == "__main__":
    main()
