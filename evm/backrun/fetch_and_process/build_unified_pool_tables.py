#!/usr/bin/env -S uv run --script
# /// script
# requires-python = "==3.14.*"
# dependencies = [
#   "eth-abi==5.2.0",
#   "eth-hash[pycryptodome]==0.8.0",
#   "eth-utils==5.3.1",
#   "httpx==0.28.1",
#   "polars==1.42.1",
#   "pycryptodome==3.23.0",
#   "tqdm==4.68.4",
# ]
# ///

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import httpx
import polars as pl
from eth_abi import decode as abi_decode
from eth_utils import keccak
from tqdm import tqdm


ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
BNT_ADDRESS = "0x1f573d6fb3f13d689ff844b4ce37794d79a7ff1c"
BANCOR_V3_NETWORK = "0xeef417e1d5cc832e619ae18d2f140de2999dd4fb"
CURVE_META_REGISTRY = "0xf98b45fa17de75fb1ad0e7afd971b0ca00e379fc"
BALANCER_TOKENS_REGISTERED_TOPIC = (
    "0xf5847d3f2197b16cdcd2098ec95d0905cd1abdaf415f07bb7cef2bba8ac5dec4"
)
ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")
BLOCK_HASH_RE = re.compile(r"^0x[0-9a-f]{64}$")
DECODE_ERROR_COLUMN = "event__decode_error"
CONTRACT_REVERT_MARKERS = (
    "execution reverted",
    "contract reverted",
    "invalid opcode",
)

# Stage 2 deliberately produces a two-token catalog (plus a separate audit table
# for multi-token pools). Every fetched family must be named here so a newly added
# collector cannot disappear through row accounting or an accidental omission.
HANDLED_FAMILIES = frozenset(
    {
        "v1_style_new_exchange",
        "v2_style_pair_created",
        "v3_style_pool_created",
        "uniswap_v4_initialize",
        "balancer_v2_pool_registered",
        "balancer_v3_pool_registered",
        "curve_factory_plain_pool_deployed",
        "curve_stableng_plain_pool_deployed",
        "curve_meta_pool_deployed",
        "curve_crypto_pool_deployed",
        "curve_twocrypto_pool_deployed",
        "curve_tricrypto_pool_deployed",
        "dodo_dvm_new_dvm",
        "dodo_dpp_new_dpp",
        "dodo_dsp_new_dsp",
        "dodo_gsp_new_gsp",
        "maverick_v1_pool_created",
        "maverick_v2_pool_created",
        "kyber_dmm_pool_created",
        "kyber_static_pool_created",
        "bancor_v3_pool_created",
    }
)


@dataclass(frozen=True)
class CallSpec:
    key: Any
    to: str
    data: str
    block: str


@dataclass(frozen=True)
class LogSpec:
    key: Any
    address: str
    topic1: str
    from_block: int
    to_block: int
    transaction_index: int


@dataclass(frozen=True)
class InputProvenance:
    source_file: str
    chain_id: int
    snapshot_end_block: int
    snapshot_end_block_hash: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--rpc-concurrency", type=int, default=32)
    args = parser.parse_args()
    args.rpc_url = os.environ.get("RPC_URL")
    return args


def selector(signature: str) -> str:
    return "0x" + keccak(text=signature)[:4].hex()


def rpc_response_error(error: Any) -> str:
    """Keep the node's error while distinguishing expected ABI-probe reverts."""
    detail = json.dumps(error, sort_keys=True, default=str)
    prefix = (
        "rpc_contract_revert"
        if any(marker in detail.lower() for marker in CONTRACT_REVERT_MARKERS)
        else "rpc_response_error"
    )
    return f"{prefix}: {detail}"


def is_infrastructure_rpc_error(error: str | None) -> bool:
    if error is None:
        return False
    lowered = error.lower()
    return not (
        error.startswith("rpc_contract_revert:")
        or any(marker in lowered for marker in CONTRACT_REVERT_MARKERS)
    )


def normalize_address(value: Any) -> str | None:
    if value is None:
        return None
    address = str(value).lower()
    return address if ADDRESS_RE.fullmatch(address) else None


def read_input_provenance(input_dir: Path) -> InputProvenance:
    """Read the provenance the fetch step wrote next to its logs."""
    path = input_dir / ".fetch_provenance.tsv"
    if not path.is_file():
        raise ValueError(f"input has no fetch provenance: {path}")
    lines = path.read_text().splitlines()
    if not lines or lines[0].split("\t") != ["key", "value"]:
        raise ValueError(f"invalid provenance header in {path}")

    values: dict[str, str] = {}
    for line_number, line in enumerate(lines[1:], start=2):
        if not line:
            continue
        fields = line.split("\t")
        if len(fields) != 2 or not fields[0] or fields[0] in values:
            raise ValueError(f"invalid provenance row {line_number} in {path}")
        values[fields[0]] = fields[1]

    required = {"chain_id", "snapshot_end_block", "snapshot_end_block_hash"}
    missing = sorted(required - values.keys())
    if missing:
        raise ValueError(f"missing provenance keys in {path}: {', '.join(missing)}")
    try:
        chain_id = int(values["chain_id"], 0)
        snapshot_end_block = int(values["snapshot_end_block"], 0)
    except ValueError as exc:
        raise ValueError(f"invalid numeric provenance value in {path}") from exc
    if chain_id < 0 or snapshot_end_block < 0:
        raise ValueError(f"negative numeric provenance value in {path}")

    block_hash = values["snapshot_end_block_hash"].lower()
    if not BLOCK_HASH_RE.fullmatch(block_hash):
        raise ValueError(f"invalid snapshot block hash in {path}")

    snapshot_marker = input_dir / ".snapshot_end_block"
    if not snapshot_marker.is_file():
        raise ValueError(f"missing snapshot marker: {snapshot_marker}")
    try:
        marker_block = int(snapshot_marker.read_text().strip())
    except ValueError as exc:
        raise ValueError(f"invalid snapshot marker: {snapshot_marker}") from exc
    if marker_block != snapshot_end_block:
        raise ValueError(
            f"snapshot marker {marker_block} does not match provenance "
            f"{snapshot_end_block}"
        )

    return InputProvenance(
        source_file=path.name,
        chain_id=chain_id,
        snapshot_end_block=snapshot_end_block,
        snapshot_end_block_hash=block_hash,
    )


async def rpc_method(rpc_url: str, method: str, params: list[Any]) -> Any:
    """Execute one small provenance RPC query with the pipeline retry policy."""
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    last_error: str | None = None
    async with httpx.AsyncClient(timeout=httpx.Timeout(60.0)) as client:
        for attempt in range(4):
            try:
                response = await client.post(rpc_url, json=payload)
                response.raise_for_status()
                body = response.json()
                if "error" in body:
                    last_error = rpc_response_error(body["error"])
                elif "result" not in body:
                    last_error = "RPC response has no result"
                else:
                    return body["result"]
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
            if attempt < 3:
                await asyncio.sleep(0.25 * (2**attempt))
    raise RuntimeError(f"{method} failed after retries: {last_error}")


async def verify_rpc_provenance(
    rpc_url: str, provenance: InputProvenance
) -> dict[str, Any]:
    """Require the supplied RPC to match the collected chain and snapshot."""
    chain_id_raw = await rpc_method(rpc_url, "eth_chainId", [])
    try:
        rpc_chain_id = int(chain_id_raw, 16)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"eth_chainId returned invalid value: {chain_id_raw!r}") from exc
    if rpc_chain_id != provenance.chain_id:
        raise RuntimeError(
            f"RPC chain id {rpc_chain_id} does not match input provenance "
            f"{provenance.chain_id}"
        )

    block = await rpc_method(
        rpc_url,
        "eth_getBlockByNumber",
        [hex(provenance.snapshot_end_block), False],
    )
    if not isinstance(block, dict):
        raise RuntimeError(
            f"RPC has no block {provenance.snapshot_end_block} required by provenance"
        )
    rpc_block_hash = str(block.get("hash", "")).lower()
    if not BLOCK_HASH_RE.fullmatch(rpc_block_hash):
        raise RuntimeError(
            f"RPC returned an invalid hash for block {provenance.snapshot_end_block}"
        )
    if rpc_block_hash != provenance.snapshot_end_block_hash:
        raise RuntimeError(
            f"RPC block {provenance.snapshot_end_block} hash {rpc_block_hash} does not "
            f"match input provenance {provenance.snapshot_end_block_hash}"
        )

    return {
        "source_file": provenance.source_file,
        "chain_id": provenance.chain_id,
        "snapshot_end_block": provenance.snapshot_end_block,
        "snapshot_end_block_hash": provenance.snapshot_end_block_hash,
    }


def scan_family(parquet_dir: Path, family: str) -> pl.LazyFrame:
    pattern = parquet_dir / family / "*.parquet"
    return pl.scan_parquet(str(pattern))


def input_counts(parquet_dir: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    for family_dir in sorted(path for path in parquet_dir.iterdir() if path.is_dir()):
        files = sorted(family_dir.glob("*.parquet"))
        if not files:
            counts[family_dir.name] = 0
            continue
        count = (
            pl.scan_parquet(files)
            .select(pl.len())
            .collect()
            .item()
        )
        counts[family_dir.name] = int(count)
    return counts


def preflight_decoded_inputs(parquet_dir: Path) -> dict[str, int]:
    """Reject decoder error rows globally before any RPC work or output writes."""
    parquet_files = sorted(parquet_dir.rglob("*.parquet"))
    if not parquet_files:
        raise ValueError(f"no input Parquet files found under {parquet_dir}")

    nested = [
        path
        for path in parquet_files
        if len(path.relative_to(parquet_dir).parts) != 2
    ]
    if nested:
        examples = ", ".join(str(path) for path in nested[:5])
        raise ValueError(
            "Parquet inputs must have layout parquet/<family>/<file>.parquet; "
            f"found nested or root-level files: {examples}"
        )

    decoded_files = 0
    error_files: list[tuple[Path, int]] = []
    for path in parquet_files:
        schema = pl.read_parquet_schema(path)
        if DECODE_ERROR_COLUMN not in schema:
            continue
        decoded_files += 1
        error_count = int(
            pl.scan_parquet(path)
            .select(pl.col(DECODE_ERROR_COLUMN).is_not_null().sum())
            .collect()
            .item()
        )
        if error_count:
            error_files.append((path, error_count))

    if error_files:
        total = sum(count for _, count in error_files)
        examples = ", ".join(
            f"{path} ({count:,})" for path, count in error_files[:5]
        )
        raise ValueError(
            f"input contains {total:,} rows with decode errors across "
            f"{len(error_files):,} files: {examples}"
        )
    return {
        "parquet_files_checked": len(parquet_files),
        "custom_decoded_files_checked": decoded_files,
    }


def validate_input_families(counts: dict[str, int]) -> None:
    unknown = sorted(set(counts) - HANDLED_FAMILIES)
    if unknown:
        raise ValueError(f"unhandled input event families: {', '.join(unknown)}")


def direct_pair(
    parquet_dir: Path,
    family: str,
    token0_column: str,
    token1_column: str | None = None,
    token1_constant: str | None = None,
    predicate: pl.Expr | None = None,
) -> pl.DataFrame:
    token1 = (
        pl.lit(token1_constant)
        if token1_constant is not None
        else pl.col(token1_column or "")
    )
    query = scan_family(parquet_dir, family)
    if predicate is not None:
        query = query.filter(predicate)
    return query.select(
        pl.col("block_number").cast(pl.Int64),
        pl.col("transaction_index").cast(pl.Int64).alias("tx_index"),
        pl.lit(family, dtype=pl.String).alias("pool_type"),
        pl.col(token0_column).cast(pl.String).str.to_lowercase().alias("token0"),
        token1.cast(pl.String).str.to_lowercase().alias("token1"),
    ).collect()


def parse_token_json(raw: str | None, token_config: bool = False) -> list[str]:
    if raw is None:
        return []
    try:
        decoded = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return []

    values = [entry[0] for entry in decoded] if token_config else decoded
    tokens: list[str] = []
    for value in values:
        token = normalize_address(value)
        if token is not None and token != ZERO_ADDRESS:
            tokens.append(token)
    return tokens


def split_token_rows(
    rows: Iterable[tuple[int, int, str, list[str]]],
    pair_rows: list[dict[str, Any]],
    multi_rows: list[dict[str, Any]],
    unresolved_rows: list[dict[str, Any]],
) -> None:
    for block_number, tx_index, pool_type, tokens in rows:
        if len(tokens) == 2:
            pair_rows.append(
                {
                    "block_number": block_number,
                    "tx_index": tx_index,
                    "pool_type": pool_type,
                    "token0": tokens[0],
                    "token1": tokens[1],
                }
            )
        elif len(tokens) > 2:
            multi_rows.append(
                {
                    "block_number": block_number,
                    "tx_index": tx_index,
                    "pool_type": pool_type,
                    "tokens": tokens,
                }
            )
        else:
            unresolved_rows.append(
                {
                    "block_number": block_number,
                    "tx_index": tx_index,
                    "pool_type": pool_type,
                    "reason": f"decoded_{len(tokens)}_tokens",
                    "identifier": None,
                    "emitter": None,
                }
            )


async def execute_calls(
    rpc_url: str,
    calls: list[CallSpec],
    concurrency: int,
    description: str,
) -> dict[Any, tuple[str | None, str | None]]:
    semaphore = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(
        max_connections=concurrency,
        max_keepalive_connections=concurrency,
    )
    timeout = httpx.Timeout(60.0)
    results: dict[Any, tuple[str | None, str | None]] = {}

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        async def one(index: int, call: CallSpec) -> tuple[Any, str | None, str | None]:
            payload = {
                "jsonrpc": "2.0",
                "id": index,
                "method": "eth_call",
                "params": [{"to": call.to, "data": call.data}, call.block],
            }
            last_error: str | None = None
            for attempt in range(4):
                try:
                    async with semaphore:
                        response = await client.post(rpc_url, json=payload)
                    response.raise_for_status()
                    body = response.json()
                    if "error" in body:
                        last_error = rpc_response_error(body["error"])
                    elif not isinstance(body.get("result"), str):
                        last_error = (
                            "rpc_response_error: eth_call response has no hex result: "
                            f"{json.dumps(body, sort_keys=True, default=str)}"
                        )
                    else:
                        return call.key, body["result"], None
                except Exception as exc:  # retain a diagnostic after retries
                    last_error = (
                        f"rpc_transport_error: {type(exc).__name__}: {exc}"
                    )
                if attempt < 3:
                    await asyncio.sleep(0.25 * (2**attempt))
            return call.key, None, last_error or "rpc_unknown_error"

        tasks = [asyncio.create_task(one(index, call)) for index, call in enumerate(calls)]
        for task in tqdm(
            asyncio.as_completed(tasks),
            total=len(tasks),
            desc=description,
            unit="call",
        ):
            key, result, error = await task
            results[key] = (result, error)
    return results


async def execute_log_queries(
    rpc_url: str,
    queries: list[LogSpec],
    concurrency: int,
    description: str,
) -> dict[Any, tuple[list[dict[str, Any]] | None, str | None]]:
    concurrency = min(concurrency, 16)
    semaphore = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(
        max_connections=concurrency,
        max_keepalive_connections=concurrency,
    )
    timeout = httpx.Timeout(60.0)
    results: dict[Any, tuple[list[dict[str, Any]] | None, str | None]] = {}

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        async def one(
            index: int, query: LogSpec
        ) -> tuple[Any, list[dict[str, Any]] | None, str | None]:
            payload = {
                "jsonrpc": "2.0",
                "id": index,
                "method": "eth_getLogs",
                "params": [
                    {
                        "address": query.address,
                        "fromBlock": hex(query.from_block),
                        "toBlock": hex(query.to_block),
                        "topics": [BALANCER_TOKENS_REGISTERED_TOPIC, query.topic1],
                    }
                ],
            }
            last_error: str | None = None
            for attempt in range(4):
                try:
                    async with semaphore:
                        response = await client.post(rpc_url, json=payload)
                    response.raise_for_status()
                    body = response.json()
                    if "error" in body:
                        last_error = rpc_response_error(body["error"])
                    elif not isinstance(body.get("result"), list):
                        last_error = (
                            "rpc_response_error: eth_getLogs response has no list result: "
                            f"{json.dumps(body, sort_keys=True, default=str)}"
                        )
                    else:
                        return query.key, body["result"], None
                except Exception as exc:
                    last_error = (
                        f"rpc_transport_error: {type(exc).__name__}: {exc}"
                    )
                if attempt < 3:
                    await asyncio.sleep(0.25 * (2**attempt))
            return query.key, None, last_error or "rpc_unknown_error"

        tasks = [
            asyncio.create_task(one(index, query))
            for index, query in enumerate(queries)
        ]
        for task in tqdm(
            asyncio.as_completed(tasks),
            total=len(tasks),
            desc=description,
            unit="query",
        ):
            key, logs, error = await task
            results[key] = (logs, error)
    return results


def decode_balancer_tokens(result: str | None) -> list[str]:
    if not result or result == "0x":
        return []
    try:
        tokens, _, _ = abi_decode(
            ["address[]", "uint256[]", "uint256"], bytes.fromhex(result[2:])
        )
    except Exception:
        return []
    return [
        token
        for token in (normalize_address(value) for value in tokens)
        if token is not None and token != ZERO_ADDRESS
    ]


def decode_address(result: str | None) -> str | None:
    if not result or result == "0x":
        return None
    try:
        value = abi_decode(["address"], bytes.fromhex(result[2:]))[0]
    except Exception:
        return None
    address = normalize_address(value)
    return None if address == ZERO_ADDRESS else address


def decodes_as_uint256(result: str | None) -> bool:
    if not result or result == "0x":
        return False
    try:
        abi_decode(["uint256"], bytes.fromhex(result[2:]))
    except Exception:
        return False
    return True


def pool_address_from_balancer_id(pool_id: str) -> str | None:
    normalized = str(pool_id).lower()
    if not re.fullmatch(r"0x[0-9a-f]{64}", normalized):
        return None
    return "0x" + normalized[2:42]


def exclude_balancer_bpt(tokens: list[str], pool_id: str) -> list[str]:
    pool_address = pool_address_from_balancer_id(pool_id)
    return [token for token in tokens if token != pool_address]


def decode_initial_balancer_tokens(
    logs: list[dict[str, Any]], pool_id: str
) -> list[str]:
    if not logs:
        return []
    ordered = sorted(
        logs,
        key=lambda log: (
            int(log["blockNumber"], 16),
            int(log["transactionIndex"], 16),
            int(log["logIndex"], 16),
        ),
    )
    first = ordered[0]
    first_transaction = first.get("transactionHash")
    first_block = first.get("blockNumber")
    tokens: list[str] = []
    for log in ordered:
        if (
            log.get("transactionHash") != first_transaction
            or log.get("blockNumber") != first_block
        ):
            break
        try:
            decoded_tokens, _ = abi_decode(
                ["address[]", "address[]"], bytes.fromhex(log["data"][2:])
            )
        except Exception:
            continue
        for value in decoded_tokens:
            token = normalize_address(value)
            if token is not None and token != ZERO_ADDRESS and token not in tokens:
                tokens.append(token)
    return exclude_balancer_bpt(tokens, pool_id)


async def resolve_balancer_v2(
    frame: pl.DataFrame,
    rpc_url: str,
    snapshot_block: int,
    concurrency: int,
) -> tuple[list[tuple[int, int, str, list[str]]], list[dict[str, Any]], dict[str, Any]]:
    method = selector("getPoolTokens(bytes32)")
    records = list(frame.iter_rows(named=True))
    resolved: dict[int, list[str]] = {}
    observed_asset_counts: dict[int, int] = {}

    # Only TokensRegistered logs from the exact PoolRegistered transaction prove
    # which assets existed then. A block-number eth_call sees end-of-block state.
    log_queries = [
        LogSpec(
            key=index,
            address=str(row["address"]).lower(),
            topic1=str(row["event__pool_id"]).lower(),
            from_block=int(row["block_number"]),
            to_block=int(row["block_number"]),
            transaction_index=int(row["transaction_index"]),
        )
        for index, row in enumerate(records)
    ]
    log_results = await execute_log_queries(
        rpc_url,
        log_queries,
        concurrency,
        "Balancer V2 registration-transaction token logs",
    )
    log_rpc_errors: dict[str, str] = {}
    for query in log_queries:
        logs, error = log_results[query.key]
        if error is not None:
            pool_id = str(records[query.key]["event__pool_id"]).lower()
            log_rpc_errors[pool_id] = error
            continue
        same_transaction_logs: list[dict[str, Any]] = []
        for log in logs or []:
            try:
                same_transaction = (
                    int(log["blockNumber"], 16) == query.from_block
                    and int(log["transactionIndex"], 16)
                    == query.transaction_index
                )
            except (KeyError, TypeError, ValueError):
                continue
            if same_transaction:
                same_transaction_logs.append(log)
        tokens = decode_initial_balancer_tokens(
            same_transaction_logs, records[query.key]["event__pool_id"]
        )
        observed_asset_counts[query.key] = max(
            observed_asset_counts.get(query.key, 0), len(tokens)
        )
        if len(tokens) >= 2:
            resolved[query.key] = tokens

    if log_rpc_errors:
        examples = "; ".join(
            f"{pool_id}: {error}"
            for pool_id, error in list(sorted(log_rpc_errors.items()))[:5]
        )
        raise RuntimeError(
            "Balancer V2 resolution incomplete: exact registration-transaction "
            f"log queries failed for {len(log_rpc_errors):,} pools: {examples}"
        )

    # End-of-registration-block state is diagnostic only: it may include a token
    # mutation later in the block, so it never creates an exact catalog row.
    creation_calls = [
        CallSpec(
            key=index,
            to=str(row["address"]).lower(),
            data=method
            + str(row["event__pool_id"]).lower().removeprefix("0x").zfill(64),
            block=hex(int(row["block_number"])),
        )
        for index, row in enumerate(records)
        if index not in resolved
    ]
    creation_results = await execute_calls(
        rpc_url,
        creation_calls,
        concurrency,
        "Balancer V2 registration-block diagnostic",
    )
    registration_block_assets: dict[int, list[str]] = {}
    creation_rpc_error_details: dict[str, str] = {}
    for call in creation_calls:
        result, error = creation_results[call.key]
        tokens = exclude_balancer_bpt(
            decode_balancer_tokens(result), records[call.key]["event__pool_id"]
        )
        observed_asset_counts[call.key] = max(
            observed_asset_counts.get(call.key, 0), len(tokens)
        )
        if len(tokens) >= 2:
            registration_block_assets[call.key] = tokens
        if error is not None:
            pool_id = str(records[call.key]["event__pool_id"]).lower()
            creation_rpc_error_details[pool_id] = error

    # A later snapshot is also diagnostic. Skip it when registration-block state
    # already demonstrated that only the transaction-level proof is missing.
    current_calls = [
        CallSpec(
            key=index,
            to=str(row["address"]).lower(),
            data=method
            + str(row["event__pool_id"]).lower().removeprefix("0x").zfill(64),
            block=hex(snapshot_block),
        )
        for index, row in enumerate(records)
        if index not in resolved and index not in registration_block_assets
    ]
    current_results = await execute_calls(
        rpc_url, current_calls, concurrency, "Balancer V2 snapshot diagnostic"
    )
    snapshot_only_assets: dict[int, list[str]] = {}
    current_rpc_error_details: dict[str, str] = {}
    for call in current_calls:
        result, error = current_results[call.key]
        tokens = exclude_balancer_bpt(
            decode_balancer_tokens(result), records[call.key]["event__pool_id"]
        )
        observed_asset_counts[call.key] = max(
            observed_asset_counts.get(call.key, 0), len(tokens)
        )
        if len(tokens) >= 2:
            snapshot_only_assets[call.key] = tokens
        if error is not None:
            pool_id = str(records[call.key]["event__pool_id"]).lower()
            current_rpc_error_details[pool_id] = error

    token_rows: list[tuple[int, int, str, list[str]]] = []
    unresolved: list[dict[str, Any]] = []
    for index, row in enumerate(records):
        tokens = resolved.get(index, [])
        if len(tokens) >= 2:
            token_rows.append(
                (
                    int(row["block_number"]),
                    int(row["transaction_index"]),
                    "balancer_v2_pool_registered",
                    tokens,
                )
            )
        else:
            observed_count = observed_asset_counts.get(index, 0)
            unresolved.append(
                {
                    "block_number": int(row["block_number"]),
                    "tx_index": int(row["transaction_index"]),
                    "pool_type": "balancer_v2_pool_registered",
                    "reason": (
                        "registration_block_assets_not_transaction_proof"
                        if index in registration_block_assets
                        else "snapshot_assets_not_historical_proof"
                        if index in snapshot_only_assets
                        else "one_external_asset_after_excluding_bpt"
                        if observed_count == 1
                        else "no_resolvable_external_assets"
                    ),
                    "identifier": str(row["event__pool_id"]).lower(),
                    "emitter": str(row["address"]).lower(),
                }
            )

    diagnostics = {
        "registration_transaction_tokens_registered_resolved": len(resolved),
        "registration_block_observed_not_backdated": len(registration_block_assets),
        "snapshot_block_observed_not_backdated": len(snapshot_only_assets),
        "unresolved": len(unresolved),
        "registration_block_rpc_errors": len(creation_rpc_error_details),
        "registration_block_rpc_error_details": creation_rpc_error_details,
        "snapshot_block_rpc_errors": len(current_rpc_error_details),
        "snapshot_block_rpc_error_details": current_rpc_error_details,
    }
    return token_rows, unresolved, diagnostics


async def resolve_curve_base_pool_tokens(
    base_pools: list[str],
    rpc_url: str,
    snapshot_block: int,
    concurrency: int,
) -> tuple[dict[str, str], dict[str, Any]]:
    methods = [selector("token()"), selector("lp_token()")]
    resolved: dict[str, str] = {}
    rpc_errors_by_base_pool: dict[str, dict[str, str]] = {}

    def record_error(base_pool: str, method_name: str, error: str | None) -> None:
        if error is not None:
            rpc_errors_by_base_pool.setdefault(base_pool, {})[method_name] = error

    for method_name, method in zip(("token", "lp_token"), methods, strict=True):
        pending = [base_pool for base_pool in base_pools if base_pool not in resolved]
        calls = [
            CallSpec(
                key=base_pool,
                to=base_pool,
                data=method,
                block=hex(snapshot_block),
            )
            for base_pool in pending
        ]
        results = await execute_calls(
            rpc_url, calls, concurrency, f"Curve base-pool {method_name}()"
        )
        for base_pool in pending:
            result, error = results[base_pool]
            record_error(base_pool, f"{method_name}()", error)
            token = decode_address(result)
            if token is not None:
                resolved[base_pool] = token

    direct_resolved = len(resolved)
    pending = [base_pool for base_pool in base_pools if base_pool not in resolved]
    registry_method = selector("get_lp_token(address)")
    registry_calls = [
        CallSpec(
            key=base_pool,
            to=CURVE_META_REGISTRY,
            data=registry_method + base_pool.removeprefix("0x").zfill(64),
            block=hex(snapshot_block),
        )
        for base_pool in pending
    ]
    registry_results = await execute_calls(
        rpc_url,
        registry_calls,
        concurrency,
        "Curve MetaRegistry get_lp_token()",
    )
    for base_pool in pending:
        result, error = registry_results[base_pool]
        record_error(base_pool, "MetaRegistry.get_lp_token()", error)
        token = decode_address(result)
        if token is not None:
            resolved[base_pool] = token

    registry_resolved = len(resolved) - direct_resolved
    pending = [base_pool for base_pool in base_pools if base_pool not in resolved]
    total_supply_method = selector("totalSupply()")
    self_token_calls = [
        CallSpec(
            key=base_pool,
            to=base_pool,
            data=total_supply_method,
            block=hex(snapshot_block),
        )
        for base_pool in pending
    ]
    self_token_results = await execute_calls(
        rpc_url,
        self_token_calls,
        concurrency,
        "Curve base-pool ERC-20 verification",
    )
    self_token_verified: list[str] = []
    for base_pool in pending:
        result, error = self_token_results[base_pool]
        record_error(base_pool, "totalSupply()", error)
        if decodes_as_uint256(result):
            resolved[base_pool] = base_pool
            self_token_verified.append(base_pool)

    unresolved = [base_pool for base_pool in base_pools if base_pool not in resolved]
    unresolved_infrastructure_errors = {
        base_pool: {
            method_name: error
            for method_name, error in rpc_errors_by_base_pool.get(base_pool, {}).items()
            if is_infrastructure_rpc_error(error)
        }
        for base_pool in unresolved
    }
    unresolved_infrastructure_errors = {
        base_pool: errors
        for base_pool, errors in unresolved_infrastructure_errors.items()
        if errors
    }
    if unresolved_infrastructure_errors:
        examples = "; ".join(
            f"{base_pool}: {json.dumps(errors, sort_keys=True)}"
            for base_pool, errors in list(
                sorted(unresolved_infrastructure_errors.items())
            )[:5]
        )
        raise RuntimeError(
            "Curve base-pool resolution incomplete because exhausted RPC failures "
            f"affected {len(unresolved_infrastructure_errors):,} unresolved pools: "
            f"{examples}"
        )

    diagnostics = {
        "base_pool_count": len(base_pools),
        "direct_token_or_lp_token_resolved": direct_resolved,
        "meta_registry_resolved": registry_resolved,
        "self_erc20_lp_token_verified": self_token_verified,
        "unresolved": unresolved,
        "rpc_errors_by_base_pool": rpc_errors_by_base_pool,
    }
    return resolved, diagnostics


def frame_from_pair_rows(rows: list[dict[str, Any]]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(
            schema={
                "block_number": pl.Int64,
                "tx_index": pl.Int64,
                "pool_type": pl.String,
                "token0": pl.String,
                "token1": pl.String,
            }
        )
    return pl.DataFrame(rows, schema_overrides={"block_number": pl.Int64, "tx_index": pl.Int64})


def frame_from_multi_rows(rows: list[dict[str, Any]]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(
            schema={
                "block_number": pl.Int64,
                "tx_index": pl.Int64,
                "pool_type": pl.String,
                "tokens": pl.List(pl.String),
            }
        )
    return pl.DataFrame(
        rows,
        schema_overrides={
            "block_number": pl.Int64,
            "tx_index": pl.Int64,
            "tokens": pl.List(pl.String),
        },
    )


def validate_outputs(pair: pl.DataFrame, multi: pl.DataFrame) -> dict[str, int]:
    pair_nulls = sum(pair.null_count().row(0))
    multi_nulls = sum(multi.null_count().row(0))
    invalid_pair_addresses = pair.filter(
        ~pl.col("token0").str.contains(ADDRESS_RE.pattern)
        | ~pl.col("token1").str.contains(ADDRESS_RE.pattern)
    ).height
    invalid_multi_lengths = multi.filter(pl.col("tokens").list.len() <= 2).height
    invalid_multi_addresses = multi.filter(
        pl.col("tokens").list.eval(~pl.element().str.contains(ADDRESS_RE.pattern)).list.any()
    ).height

    if any(
        [
            pair_nulls,
            multi_nulls,
            invalid_pair_addresses,
            invalid_multi_lengths,
            invalid_multi_addresses,
        ]
    ):
        raise ValueError(
            "output validation failed: "
            f"pair_nulls={pair_nulls}, multi_nulls={multi_nulls}, "
            f"invalid_pair_addresses={invalid_pair_addresses}, "
            f"invalid_multi_lengths={invalid_multi_lengths}, "
            f"invalid_multi_addresses={invalid_multi_addresses}"
        )

    pair_duplicates = pair.height - pair.unique().height
    multi_duplicates = multi.height - multi.unique().height
    return {
        "pair_null_values": pair_nulls,
        "multi_null_values": multi_nulls,
        "invalid_pair_addresses": invalid_pair_addresses,
        "invalid_multi_lengths": invalid_multi_lengths,
        "invalid_multi_addresses": invalid_multi_addresses,
        "exact_duplicate_pair_rows_retained": pair_duplicates,
        "exact_duplicate_multi_rows_retained": multi_duplicates,
    }


OUTPUT_FILE_NAMES = frozenset(
    {
        "pool_creation_two_token.parquet",
        "pool_creation_multi_token.parquet",
        "pool_creation_unresolved.parquet",
        "pool_creation_unification_report.json",
    }
)


def publish_output_generation(
    output_dir: Path,
    pair: pl.DataFrame,
    multi: pl.DataFrame,
    unresolved: pl.DataFrame,
    report: dict[str, Any],
) -> None:
    """Stage every output before replacing the previous generation as a set."""
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    if output_dir.exists():
        if not output_dir.is_dir() or output_dir.is_symlink():
            raise ValueError(f"output path is not a regular directory: {output_dir}")
        unexpected = sorted(
            path.name for path in output_dir.iterdir() if path.name not in OUTPUT_FILE_NAMES
        )
        if unexpected:
            raise ValueError(
                "refusing to replace output directory containing unrelated files: "
                + ", ".join(unexpected)
            )

    staging_dir = Path(
        tempfile.mkdtemp(prefix=f".{output_dir.name}.staging-", dir=output_dir.parent)
    )
    backup_dir: Path | None = None
    try:
        pair.write_parquet(
            staging_dir / "pool_creation_two_token.parquet",
            compression="zstd",
            statistics=True,
        )
        multi.write_parquet(
            staging_dir / "pool_creation_multi_token.parquet",
            compression="zstd",
            statistics=True,
        )
        unresolved.write_parquet(
            staging_dir / "pool_creation_unresolved.parquet",
            compression="zstd",
            statistics=True,
        )
        (staging_dir / "pool_creation_unification_report.json").write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n"
        )

        if output_dir.exists():
            backup_dir = Path(
                tempfile.mkdtemp(
                    prefix=f".{output_dir.name}.previous-", dir=output_dir.parent
                )
            )
            backup_dir.rmdir()
            os.replace(output_dir, backup_dir)
        try:
            os.replace(staging_dir, output_dir)
        except Exception:
            if backup_dir is not None and backup_dir.exists() and not output_dir.exists():
                os.replace(backup_dir, output_dir)
            raise
        if backup_dir is not None:
            shutil.rmtree(backup_dir, ignore_errors=True)
    finally:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)


async def async_main(args: argparse.Namespace) -> None:
    input_dir = args.input_dir.resolve()
    parquet_dir = input_dir / "parquet"
    provenance = read_input_provenance(input_dir)
    provenance_report = await verify_rpc_provenance(args.rpc_url, provenance)
    snapshot_block = provenance.snapshot_end_block
    decode_preflight = preflight_decoded_inputs(parquet_dir)
    counts = input_counts(parquet_dir)
    validate_input_families(counts)
    output_dir = args.output_dir.resolve()

    pair_frames: list[pl.DataFrame] = []
    pair_rows: list[dict[str, Any]] = []
    multi_rows: list[dict[str, Any]] = []
    unresolved_rows: list[dict[str, Any]] = []

    pair_frames.extend(
        [
            direct_pair(
                parquet_dir,
                "v1_style_new_exchange",
                "event__token",
                token1_constant=ZERO_ADDRESS,
            ),
            direct_pair(
                parquet_dir,
                "v2_style_pair_created",
                "event__token0",
                "event__token1",
            ),
            direct_pair(
                parquet_dir,
                "v3_style_pool_created",
                "event__token0",
                "event__token1",
            ),
            direct_pair(
                parquet_dir,
                "uniswap_v4_initialize",
                "event__currency0",
                "event__currency1",
            ),
        ]
    )

    for family, token0, token1 in [
        ("dodo_dvm_new_dvm", "event__base_token", "event__quote_token"),
        ("dodo_dpp_new_dpp", "event__base_token", "event__quote_token"),
        ("dodo_dsp_new_dsp", "event__base_token", "event__quote_token"),
        ("dodo_gsp_new_gsp", "event__base_token", "event__quote_token"),
        ("kyber_dmm_pool_created", "event__token0", "event__token1"),
        ("kyber_static_pool_created", "event__token0", "event__token1"),
        ("maverick_v1_pool_created", "event__token_a", "event__token_b"),
        ("maverick_v2_pool_created", "event__token_a", "event__token_b"),
    ]:
        pair_frames.append(direct_pair(parquet_dir, family, token0, token1))

    bancor_all = scan_family(parquet_dir, "bancor_v3_pool_created").select(
        "block_number", "transaction_index", "address", "event__pool"
    ).collect()
    bancor_valid = bancor_all.filter(
        pl.col("address").str.to_lowercase() == BANCOR_V3_NETWORK
    )
    if bancor_valid.height:
        pair_frames.append(
            bancor_valid.select(
                pl.col("block_number").cast(pl.Int64),
                pl.col("transaction_index").cast(pl.Int64).alias("tx_index"),
                pl.lit("bancor_v3_pool_created").alias("pool_type"),
                pl.col("event__pool").str.to_lowercase().alias("token0"),
                pl.lit(BNT_ADDRESS).alias("token1"),
            )
        )
    bancor_excluded = bancor_all.filter(
        pl.col("address").str.to_lowercase() != BANCOR_V3_NETWORK
    )
    unresolved_rows.extend(
        {
            "block_number": int(row["block_number"]),
            "tx_index": int(row["transaction_index"]),
            "pool_type": "bancor_v3_pool_created",
            "reason": "noncanonical_bancor_signature_emitter",
            "identifier": normalize_address(row["event__pool"]),
            "emitter": normalize_address(row["address"]),
        }
        for row in bancor_excluded.iter_rows(named=True)
    )

    json_families = [
        ("curve_factory_plain_pool_deployed", "event__coins", False),
        ("curve_stableng_plain_pool_deployed", "event__coins", False),
        ("curve_crypto_pool_deployed", "event__coins", False),
        ("curve_twocrypto_pool_deployed", "event__coins", False),
        ("curve_tricrypto_pool_deployed", "event__coins", False),
        ("balancer_v3_pool_registered", "event__token_config", True),
    ]
    for family, column, token_config in json_families:
        frame = scan_family(parquet_dir, family).select(
            "block_number", "transaction_index", column
        ).collect()
        rows = (
            (
                int(block_number),
                int(tx_index),
                family,
                parse_token_json(raw, token_config=token_config),
            )
            for block_number, tx_index, raw in frame.iter_rows()
        )
        split_token_rows(rows, pair_rows, multi_rows, unresolved_rows)

    curve_meta = scan_family(parquet_dir, "curve_meta_pool_deployed").select(
        "block_number", "transaction_index", "event__coin", "event__base_pool"
    ).collect()
    base_pools = sorted(
        {
            address
            for address in (
                normalize_address(value)
                for value in curve_meta.get_column("event__base_pool").to_list()
            )
            if address is not None
        }
    )
    base_pool_tokens, base_pool_diagnostics = await resolve_curve_base_pool_tokens(
        base_pools,
        args.rpc_url,
        snapshot_block,
        args.rpc_concurrency,
    )
    for block_number, tx_index, coin, base_pool in curve_meta.iter_rows():
        normalized_coin = normalize_address(coin)
        normalized_base_pool = normalize_address(base_pool)
        token = base_pool_tokens.get(normalized_base_pool or "")
        if normalized_coin is not None and token is not None:
            pair_rows.append(
                {
                    "block_number": int(block_number),
                    "tx_index": int(tx_index),
                    "pool_type": "curve_meta_pool_deployed",
                    "token0": normalized_coin,
                    "token1": token,
                }
            )
        else:
            unresolved_rows.append(
                {
                    "block_number": int(block_number),
                    "tx_index": int(tx_index),
                    "pool_type": "curve_meta_pool_deployed",
                    "reason": "could_not_resolve_meta_pool_assets",
                    "identifier": normalized_base_pool,
                    "emitter": None,
                }
            )

    balancer_v2 = scan_family(parquet_dir, "balancer_v2_pool_registered").select(
        "block_number",
        "transaction_index",
        "address",
        "event__pool_id",
    ).collect()
    balancer_rows, balancer_unresolved, balancer_diagnostics = await resolve_balancer_v2(
        balancer_v2,
        args.rpc_url,
        snapshot_block,
        args.rpc_concurrency,
    )
    split_token_rows(balancer_rows, pair_rows, multi_rows, unresolved_rows)
    unresolved_rows.extend(balancer_unresolved)

    pair_frames.append(frame_from_pair_rows(pair_rows))
    pair = pl.concat(pair_frames, how="vertical_relaxed").select(
        "block_number", "tx_index", "pool_type", "token0", "token1"
    )
    multi = frame_from_multi_rows(multi_rows).select(
        "block_number", "tx_index", "pool_type", "tokens"
    )
    pair = pair.sort("block_number", "tx_index", "pool_type", "token0", "token1")
    multi = multi.sort("block_number", "tx_index", "pool_type", "tokens")

    validation = validate_outputs(pair, multi)
    accounted_rows = pair.height + multi.height + len(unresolved_rows)
    input_total_rows = sum(counts.values())
    if accounted_rows != input_total_rows:
        raise ValueError(
            f"row-accounting mismatch: accounted={accounted_rows}, "
            f"input={input_total_rows}"
        )
    unresolved = pl.DataFrame(
        unresolved_rows,
        schema={
            "block_number": pl.Int64,
            "tx_index": pl.Int64,
            "pool_type": pl.String,
            "reason": pl.String,
            "identifier": pl.String,
            "emitter": pl.String,
        },
    ).sort("block_number", "tx_index", "pool_type")

    pair_type_counts = dict(
        pair.group_by("pool_type").len().sort("pool_type").iter_rows()
    )
    multi_type_counts = dict(
        multi.group_by("pool_type").len().sort("pool_type").iter_rows()
    )
    unresolved_reason_counts = dict(Counter(row["reason"] for row in unresolved_rows))
    report = {
        "input_snapshot_end_block": snapshot_block,
        "input_provenance": provenance_report,
        "input_total_rows": input_total_rows,
        "input_rows_accounted_for": accounted_rows,
        "input_rows_by_family": counts,
        "decoded_input_preflight": decode_preflight,
        "output_two_token_rows": pair.height,
        "output_multi_token_rows": multi.height,
        "unresolved_rows": unresolved.height,
        "two_token_rows_by_pool_type": pair_type_counts,
        "multi_token_rows_by_pool_type": multi_type_counts,
        "unresolved_rows_by_reason": unresolved_reason_counts,
        "bancor_signature_rows_excluded_noncanonical_emitter": (
            bancor_all.height - bancor_valid.height
        ),
        "balancer_v2_resolution": balancer_diagnostics,
        "curve_meta_base_pool_resolution": base_pool_diagnostics,
        "validation": validation,
        "notes": [
            "pool_type is the decoded event-family label, not a guarantee that every topic-compatible emitter is an official deployment.",
            "Uniswap V1 native ETH is represented by the zero address.",
            "Balancer V2 assets require TokensRegistered evidence from the exact registration transaction. End-of-registration-block and later-snapshot getPoolTokens calls are diagnostic only and are never backdated. A pool's own BPT address is excluded.",
            "Curve metapool token1 is the base-pool LP token resolved through token()/lp_token(), Curve MetaRegistry, or verified self-ERC20 pool contracts.",
            "Noncanonical emitters of the generic Bancor PoolCreated(address,address) signature are excluded because BNT pairing cannot be inferred from that event alone.",
            "The output schema has no log_index or pool address, so exact duplicate rows are retained.",
        ],
    }
    publish_output_generation(output_dir, pair, multi, unresolved, report)

    pair_path = output_dir / "pool_creation_two_token.parquet"
    multi_path = output_dir / "pool_creation_multi_token.parquet"
    unresolved_path = output_dir / "pool_creation_unresolved.parquet"
    report_path = output_dir / "pool_creation_unification_report.json"

    print(json.dumps(report, indent=2, sort_keys=True))
    print(f"wrote {pair_path}")
    print(f"wrote {multi_path}")
    print(f"wrote {unresolved_path}")
    print(f"wrote {report_path}")


def main() -> None:
    args = parse_args()
    if not args.rpc_url:
        raise SystemExit("RPC_URL must be set to an Ethereum mainnet archive RPC")
    if args.rpc_concurrency <= 0:
        raise SystemExit("--rpc-concurrency must be positive")
    asyncio.run(async_main(args))


if __name__ == "__main__":
    main()
