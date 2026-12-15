#!/usr/bin/env python3
"""
Fetch swap logs from an EVM RPC and write to DuckDB.

Modes:
  - date range:   --start-date 2025-01-01 --end-date 2026-03-31
  - block range:  --start-block 23000000  --end-block 23499999

Multi-chain: --chain ethereum | base | arbitrum | monad | tron
Each chain writes to its own DuckDB (default: swaps_<chain>.duckdb).

Inputs:  an EVM JSON-RPC endpoint (env var EVM_RPC_<CHAIN>, or --rpc).
Outputs: `swaps` and `ingested_ranges` tables in the chain's DuckDB.

Resumable: blocks already in the DB are skipped. Safe to interrupt and rerun.

Examples:
    python fetch_swaps.py --chain ethereum --start-date 2025-01-01 --end-date 2026-03-31
    python fetch_swaps.py --chain base --start-date 2025-06-01 --end-date 2025-07-01
    python fetch_swaps.py --chain ethereum --start-block 23000000 --end-block 23499999
"""

import argparse
import asyncio
import os
import re
import time
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import duckdb
import pandas as pd

# ---------------------------------------------------------------------------
# Chain registry. RPC endpoints are supplied via --rpc or EVM_RPC_<CHAIN>
# (e.g. EVM_RPC_ETHEREUM). Tron expects an Ethereum-compatible JSON-RPC shim
# (e.g. <provider>/jsonrpc). "v4" = Uniswap v4 PoolManager (singleton) address;
# chains that set it also ingest v4 swaps (see SWAP_V4 / decode_v4).
# ---------------------------------------------------------------------------
CHAINS = {
    "ethereum": {
        "chunk":       50,
        "concurrency": 16,
        "v4":          "0x000000000004444c5dc75cb358380d2e3de08a90",
    },
    "base": {
        # Aerodrome (Solidly fork) dominates Base volume — its v1 Swap event has
        # a different topic0 than UniV2; both are decoded below.
        "chunk":       50,
        "concurrency": 8,
        "v4":          "0x498581ff718922c3f8e6a244956af099b2652b2b",
    },
    "arbitrum": {
        # V2/V3/Solidly decoders cover most Arbitrum swap logs. Curve
        # (StableSwap, tiny slippage), Balancer, and Trader Joe LB are skipped.
        "chunk":       100,
        "concurrency": 8,
        "v4":          "0x360e68faccca8ca495c1b759fd9eee466db9fb32",
    },
    "monad": {
        # Uniswap + PancakeSwap forks use V2/V3 topics. Kuru (hybrid CLOB) is
        # not decoded. Some providers cap eth_getLogs spans; lower --chunk if so.
        "chunk":       50,
        "concurrency": 8,
        "v4":          "0x188d586ddcf52439676ca21a244753fa19f9ea8e",
    },
    "tron": {
        # SunSwap V2/V3 reuse the standard UniV2/UniV3 Swap topics.
        "chunk":       100,
        "concurrency": 8,
    },
}


def rpc_from_env(chain: str, override: Optional[str] = None) -> str:
    """RPC endpoint for a chain: --rpc override, else EVM_RPC_<CHAIN> env var."""
    var = f"EVM_RPC_{chain.upper()}"
    url = override or os.environ.get(var)
    if not url:
        raise SystemExit(f"No RPC endpoint for {chain}: set {var} or pass --rpc")
    return url

cfg = {
    "rpc_url":     "",
    "chunk":       20,
    "concurrency": 16,
    # topic0s to request in eth_getLogs, set in main(): v2, v3 and Aerodrome v1,
    # plus SWAP_V4 on chains that set CHAINS[...]["v4"].
    "topics":      None,
}

# Swap event topic0s
SWAP_V2     = "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822"
SWAP_V3     = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
# Aerodrome/Velodrome/Solidly v1: Swap(address sender, address to, uint a0in,a1in,a0out,a1out)
# Same data layout as UniV2 (4 uint256), trader is topics[2] just like UniV2.
SWAP_AERO_V1 = "0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b"
# Uniswap v4 singleton PoolManager:
#   Swap(PoolId indexed id, address indexed sender, int128 amount0, int128 amount1,
#        uint160 sqrtPriceX96, uint128 liquidity, int24 tick, uint24 fee)
#   topic0 = keccak256("Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)")
# v4 differs structurally from v2/v3 (see decode_v4):
#   - the event is emitted by the PoolManager, not a per-pool contract; the real
#     pool identity is topics[1] = PoolId (bytes32 hash of the PoolKey). We store
#     that hash in `pool` so detection's (trader,pool,token0,token1) grouping works.
#   - `sender` (topics[2]) is the address that locked the PoolManager (a router or
#     the bot's own contract), stored as `trader`. Swaps sent through one router
#     therefore share one `trader`. The `clean` stage of
#     entities/build_bot_entities.py resolves each victim to the signer of its
#     transaction.
#   - amount0/amount1 are the swapper's signed int128 balance deltas, the
#     opposite sign of the v3 event (the pool's delta) — see decode_v4.
# v4 is ingested on the chains whose CHAINS entry sets "v4" = <PoolManager address>.
SWAP_V4 = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"


# ---------------------------------------------------------------------------
# DB setup
# ---------------------------------------------------------------------------
def init_db(con: duckdb.DuckDBPyConnection):
    con.execute("""
        CREATE TABLE IF NOT EXISTS swaps (
            block       UINTEGER NOT NULL,
            tx_index    UINTEGER NOT NULL,
            tx_hash     VARCHAR  NOT NULL,
            evt_index   UINTEGER NOT NULL,
            pool        VARCHAR  NOT NULL,
            version     VARCHAR  NOT NULL,
            trader      VARCHAR  NOT NULL,
            token_in    VARCHAR  NOT NULL,
            token_out   VARCHAR  NOT NULL,
            amount_in   DOUBLE,
            amount_out  DOUBLE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS ingested_ranges (
            from_block  UINTEGER NOT NULL,
            to_block    UINTEGER NOT NULL,
            fetched_at  TIMESTAMP DEFAULT now()
        )
    """)
    # Drop the indexes a completed run built. Each per-batch INSERT pays an
    # O(log n) cost per index, which on a large table dominates ingest. The
    # indexes are rebuilt at the end of main().
    for (idx,) in con.execute(
        "SELECT index_name FROM duckdb_indexes() WHERE schema_name='main' AND table_name='swaps'"
    ).fetchall():
        print(f"[init_db] dropping pre-existing index {idx} (will rebuild at end of run)")
        con.execute(f"DROP INDEX IF EXISTS {idx}")


# ---------------------------------------------------------------------------
# Log parsing
# ---------------------------------------------------------------------------
def hex_to_int(h: str) -> int:
    return int(h, 16) if h and h != "0x" else 0


# Storage is DOUBLE — but pandas will pick int128 (and DuckDB will reject) when a
# Python int exceeds 2^63. Always convert decoded amounts to float at parse time.
# Clamp to 1e36 — well above any realistic token amount (1e36 raw units of an
# 18-decimal token is 1e18 whole tokens, more than any token's max supply) and
# safely below float64's ~1.8e308 ceiling. Anything bigger is a malformed event.
MAX_AMT = 1e36

def _clamp(x: int) -> float:
    f = float(x)
    if f > MAX_AMT: return MAX_AMT
    if f < -MAX_AMT: return -MAX_AMT
    return f


def decode_v2(log: dict) -> Optional[dict]:
    topics = log["topics"]
    data = log["data"][2:]
    a0in  = int(data[0:64],   16)
    a1in  = int(data[64:128], 16)
    a0out = int(data[128:192], 16)
    a1out = int(data[192:256], 16)
    if a0in > 0 and a1out > 0:
        return dict(token_in="token0", token_out="token1",
                    amount_in=_clamp(a0in), amount_out=_clamp(a1out),
                    trader=("0x" + topics[2][-40:]).lower())
    elif a1in > 0 and a0out > 0:
        return dict(token_in="token1", token_out="token0",
                    amount_in=_clamp(a1in), amount_out=_clamp(a0out),
                    trader=("0x" + topics[2][-40:]).lower())
    return None


def decode_v3(log: dict) -> Optional[dict]:
    topics = log["topics"]
    data = log["data"][2:]
    def signed(h):
        v = int(h, 16)
        return v - (1 << 256) if v >= (1 << 255) else v
    a0 = signed(data[0:64])
    a1 = signed(data[64:128])
    if a0 < 0 and a1 > 0:
        return dict(token_in="token1", token_out="token0",
                    amount_in=_clamp(a1), amount_out=_clamp(-a0),
                    trader=("0x" + topics[1][-40:]).lower())
    elif a1 < 0 and a0 > 0:
        return dict(token_in="token0", token_out="token1",
                    amount_in=_clamp(a0), amount_out=_clamp(-a1),
                    trader=("0x" + topics[1][-40:]).lower())
    return None


def decode_v4(log: dict) -> Optional[dict]:
    """Uniswap v4 singleton Swap. The event emits the swapper's BalanceDelta
    (delta.amount0()/amount1()), the opposite sign of v3's pool delta: a negative
    amount is a token the swapper paid in, a positive amount a token it received.
    decode_v3 therefore maps a0<0 to token_out, while here a0<0 maps to token_in.
    Example, a WBTC->USDC swap: amount0=-10_000_000 (WBTC token0, paid in),
    amount1=+8_968_279_324 (USDC token1, received).
    Differences from v3 beyond sign:
      - trader is topics[2] (sender), NOT topics[1] (topics[1] is the PoolId).
      - the pool identity is the PoolId (topics[1]); parse_log uses it as `pool`."""
    topics = log["topics"]
    data = log["data"][2:]
    def signed(h):
        v = int(h, 16)
        return v - (1 << 256) if v >= (1 << 255) else v
    a0 = signed(data[0:64])
    a1 = signed(data[64:128])
    if a0 < 0 and a1 > 0:
        # swapper paid token0, received token1
        return dict(token_in="token0", token_out="token1",
                    amount_in=_clamp(-a0), amount_out=_clamp(a1),
                    trader=("0x" + topics[2][-40:]).lower())
    elif a1 < 0 and a0 > 0:
        # swapper paid token1, received token0
        return dict(token_in="token1", token_out="token0",
                    amount_in=_clamp(-a1), amount_out=_clamp(a0),
                    trader=("0x" + topics[2][-40:]).lower())
    return None


def parse_log(log: dict) -> Optional[tuple]:
    """Row for one log that get_logs validated and filtered to the requested topics."""
    topic0 = log["topics"][0].lower()
    pool   = log["address"].lower()
    if topic0 == SWAP_V4:
        # v4 is a singleton: log["address"] is the PoolManager (same for every
        # pool). The real pool identity is the PoolId in topics[1] (bytes32) —
        # use it as `pool` so detection groups per-pool, not per-PoolManager.
        pool = log["topics"][1].lower()   # 0x + 64 hex chars (bytes32 PoolId)
        dec, ver = decode_v4(log), "v4"
    elif topic0 == SWAP_V2:
        dec, ver = decode_v2(log), "v2"
    elif topic0 == SWAP_V3:
        dec, ver = decode_v3(log), "v3"
    else:
        # Aerodrome v1: same data layout as UniV2, trader in topics[2]
        dec, ver = decode_v2(log), "aero_v1"
    if not dec:
        return None
    # logIndex guard: a malformed/negative logIndex (e.g. a signed -1 wrapped to
    # uint32) would poison evt_index and break detection's chain ordering. A real
    # block never has ~1e6 logs, so anything outside [0, 1e6) is garbage. The
    # log raises instead of being skipped, because its block range would be
    # marked ingested without the swap.
    log_index = hex_to_int(log["logIndex"])
    if not (0 <= log_index < 1_000_000):
        raise ValueError(f"malformed logIndex {log_index} (raw={log.get('logIndex')!r}) in "
                         f"tx {log.get('transactionHash')} — refusing to ingest a corrupt "
                         "evt_index; investigate the RPC response.")
    return (
        hex_to_int(log["blockNumber"]),
        hex_to_int(log["transactionIndex"]),
        log["transactionHash"].lower(),
        log_index,
        pool,
        ver,
        dec["trader"],
        dec["token_in"],
        dec["token_out"],
        dec["amount_in"],
        dec["amount_out"],
    )


# ---------------------------------------------------------------------------
# RPC helpers
# ---------------------------------------------------------------------------
async def rpc_call(session, method: str, params: list):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    async with session.post(cfg["rpc_url"], json=payload) as resp:
        data = await resp.json(content_type=None)
    if "error" in data:
        raise RuntimeError(data["error"]["message"])
    return data.get("result")


async def get_block_header(session, block: int) -> Optional[dict]:
    return await rpc_call(session, "eth_getBlockByNumber", [hex(block), False])


async def get_head_block(session) -> int:
    return hex_to_int(await rpc_call(session, "eth_blockNumber", []))


async def find_earliest_available(session, hi: int) -> int:
    """Find the smallest block number the RPC will serve (handles pruned nodes).
    Doubles forward until non-null, then bisects. Some RPCs have sparse gaps
    near the prune horizon — use --start-block to skip past them if needed."""
    async def ts_of(b: int) -> Optional[int]:
        hdr = await get_block_header(session, b)
        return hex_to_int(hdr["timestamp"]) if hdr else None

    if await ts_of(1) is not None:
        return 1

    probe = 1
    while probe <= hi and await ts_of(probe) is None:
        probe = max(probe * 2, probe + 1)
    if probe > hi:
        raise RuntimeError(f"RPC returns no blocks up to {hi}")

    lo, hi_ok = probe // 2, probe
    while lo + 1 < hi_ok:
        mid = (lo + hi_ok) // 2
        if await ts_of(mid) is None:
            lo = mid
        else:
            hi_ok = mid
    return hi_ok


HEADER_ATTEMPTS = 5          # header fetches per block inside the binary search
HEADER_RETRY_SECONDS = 2.0


async def find_block_for_timestamp(session, target_ts: int, lo: int, hi: int) -> int:
    """Binary search: smallest block in [lo, hi] whose timestamp >= target_ts,
    or hi when every block up to hi is earlier. Timestamps are non-decreasing in
    the block number. If lo is below the RPC's pruning horizon, it auto-advances
    to the earliest available block.

    Inside the search every probed header must be readable. A header the RPC
    does not return is fetched HEADER_ATTEMPTS times, and the search stops with
    an error naming the block if it never arrives, so no bound moves past a
    block whose timestamp is unknown."""

    async def ts_of(b: int) -> Optional[int]:
        hdr = await get_block_header(session, b)
        return hex_to_int(hdr["timestamp"]) if hdr else None

    async def ts_required(b: int) -> int:
        for attempt in range(HEADER_ATTEMPTS):
            if attempt:
                await asyncio.sleep(HEADER_RETRY_SECONDS)
            try:
                ts = await ts_of(b)
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError):
                ts = None
            if ts is not None:
                return ts
        raise SystemExit(f"RPC returned no header for block {b:,} after {HEADER_ATTEMPTS} "
                         "attempts. Rerun when the RPC serves it, or pass --start-block "
                         "and --end-block.")

    async def ts_of_stepping(b: int, max_step: int = 10000) -> tuple[Optional[int], int]:
        """Return (timestamp, actual_block) — steps forward up to max_step blocks if pruned."""
        for delta in range(max_step):
            ts = await ts_of(b + delta)
            if ts is not None:
                return ts, b + delta
        return None, b

    # Auto-advance lo past any pruned region
    lo_ts = await ts_of(lo)
    if lo_ts is None:
        earliest = await find_earliest_available(session, hi)
        print(f"  [info] RPC pruned: earliest available block ≈ {earliest:,}")
        # Step forward until we get a real header (RPC may have gaps near horizon)
        lo_ts, lo = await ts_of_stepping(earliest, max_step=10000)
        if lo_ts is None:
            raise RuntimeError(f"Cannot find any readable block above {earliest}")

    hi_ts = await ts_of(hi)
    if hi_ts is None:
        # head can also be flaky (reorg, just-produced) — step backward
        for delta in range(1, 100):
            t = await ts_of(hi - delta)
            if t is not None:
                hi_ts, hi = t, hi - delta
                break
    if lo_ts is None or hi_ts is None:
        raise RuntimeError(f"Cannot read bounds: lo={lo} hi={hi}")
    if target_ts <= lo_ts:
        return lo
    if target_ts > hi_ts:
        return hi

    # Invariant: ts(lo_initial) < target_ts <= ts(hi), and the answer is in [lo, hi].
    while lo < hi:
        if hi - lo <= 1:
            return hi if (await ts_required(lo)) < target_ts else lo
        mid = (lo + hi) // 2
        if await ts_required(mid) < target_ts:
            lo = mid + 1
        else:
            hi = mid
    return lo


def parse_date(s: str) -> int:
    """Parse YYYY-MM-DD as UTC midnight, return unix timestamp."""
    dt = datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


# ---------------------------------------------------------------------------
# Logs ingest
# ---------------------------------------------------------------------------
_SWAP_LOG_LAYOUTS = {
    SWAP_V2: (3, 4),
    SWAP_AERO_V1: (3, 4),
    SWAP_V3: (2, 2),
    SWAP_V4: (3, 6),
}
_HASH = re.compile(r"0x[0-9a-fA-F]{64}")
_ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")
_LOG_DATA = re.compile(r"0x(?:[0-9a-fA-F]{64})+")
_QUANTITY = re.compile(r"0x[0-9a-fA-F]+")


def validate_swap_log(log: dict, from_block: int, to_block: int) -> None:
    """Validate RPC fields and the ABI layout required by each supported topic."""
    topics = log.get("topics") if isinstance(log, dict) else None
    if (not isinstance(topics, list) or not topics or not isinstance(topics[0], str)
            or not _HASH.fullmatch(topics[0])):
        raise RuntimeError("Malformed eth_getLogs entry")

    topic0 = topics[0].lower()
    layout = _SWAP_LOG_LAYOUTS.get(topic0)
    if layout is None:
        return
    n_topics, n_words = layout
    if len(topics) < n_topics or any(
        not isinstance(topic, str) or not _HASH.fullmatch(topic) for topic in topics[1:n_topics]
    ):
        raise RuntimeError("Malformed swap log topics")
    if topic0 == SWAP_V4 and (len(topics) != 3 or topics[2][2:26] != "0" * 24):
        raise RuntimeError("Malformed Uniswap V4 Swap topics")
    for key, pattern in (
        ("address", _ADDRESS),
        ("transactionHash", _HASH),
        ("blockNumber", _QUANTITY),
        ("transactionIndex", _QUANTITY),
        ("logIndex", _QUANTITY),
        ("data", _LOG_DATA),
    ):
        value = log.get(key)
        if not isinstance(value, str) or not pattern.fullmatch(value):
            raise RuntimeError(f"Malformed swap log {key}")
    if len(log["data"]) < 2 + 64 * n_words:
        raise RuntimeError("Truncated swap log data")
    if topic0 == SWAP_V4:
        if len(log["data"]) != 2 + 64 * n_words:
            raise RuntimeError("Unexpected Uniswap V4 Swap data length")
        # IPoolManager.Swap uses canonical sign/zero extension for all six words.
        fields = ((128, True), (128, True), (160, False), (128, False),
                  (24, True), (24, False))
        data = bytes.fromhex(log["data"][2:])
        for index, (width, signed) in enumerate(fields):
            start = index * 32
            value = int.from_bytes(data[start:start + 32], "big", signed=signed)
            limit = 1 << (width - int(signed))
            if not (-limit if signed else 0) <= value < limit:
                raise RuntimeError("Noncanonical Uniswap V4 Swap data word")
    if log.get("removed", False) is not False or not from_block <= int(log["blockNumber"], 16) <= to_block:
        raise RuntimeError("Swap log is removed or outside the requested block range")


async def get_logs(session: aiohttp.ClientSession, from_block: int, to_block: int) -> list:
    requested_topics = cfg["topics"]
    topic_filter = {topic.lower() for topic in requested_topics}
    payload = {
        "jsonrpc": "2.0", "id": 1,
        "method": "eth_getLogs",
        "params": [{
            "fromBlock": hex(from_block),
            "toBlock":   hex(to_block),
            "topics":    [requested_topics],
        }],
    }
    async with session.post(cfg["rpc_url"], json=payload) as resp:
        if not 200 <= resp.status < 300:
            raise RuntimeError(f"eth_getLogs HTTP {resp.status}")
        data = await resp.json(content_type=None)
    if (not isinstance(data, dict) or data.get("jsonrpc") != "2.0"
            or type(data.get("id")) is not int or data["id"] != payload["id"]
            or "error" in data):
        raise RuntimeError("Invalid or unsuccessful eth_getLogs response")
    logs = data.get("result")
    if not isinstance(logs, list):
        raise RuntimeError("eth_getLogs result must be a list")
    positions = set()
    for log in logs:
        validate_swap_log(log, from_block, to_block)
        if log["topics"][0].lower() not in topic_filter:
            raise RuntimeError("Out-of-filter swap log returned by eth_getLogs")
        position = (int(log["blockNumber"], 16), int(log["logIndex"], 16))
        if position in positions:
            raise RuntimeError("Duplicate eth_getLogs block log position")
        positions.add(position)
    return logs


async def get_logs_safe(session, from_block: int, to_block: int) -> list:
    try:
        return await get_logs(session, from_block, to_block)
    except Exception:
        if from_block == to_block:
            raise RuntimeError(f"Unable to fetch swap logs for block {from_block}") from None
        mid = (from_block + to_block) // 2
        l = await get_logs_safe(session, from_block, mid)
        r = await get_logs_safe(session, mid + 1, to_block)
        return l + r


def _build_todo_chunks(start: int, end: int, covered_ranges: list[tuple[int, int]],
                       chunk: int) -> list[tuple[int, int]]:
    """Build chunk list (memory-efficient — no per-block materialization).

    covered_ranges: sorted list of (lo, hi) ranges already ingested.
    Computes the complement [start..end] \\ covered, then splits into chunks
    of at most `chunk` consecutive blocks.
    """
    # Walk through the requested range, skipping covered intervals
    todo: list[tuple[int, int]] = []
    cursor = start
    for clo, chi in covered_ranges:
        if chi < cursor:
            continue
        if clo > end:
            break
        # Add the gap before this covered interval (if any)
        if clo > cursor:
            todo.append((cursor, min(clo - 1, end)))
        cursor = max(cursor, chi + 1)
        if cursor > end:
            break
    if cursor <= end:
        todo.append((cursor, end))

    # Split each todo interval into chunks of size `chunk`
    chunks: list[tuple[int, int]] = []
    for lo, hi in todo:
        b = lo
        while b <= hi:
            chunks.append((b, min(b + chunk - 1, hi)))
            b += chunk
    return chunks


async def ingest(start: int, end: int, con: duckdb.DuckDBPyConnection):
    """Fetch swaps for the blocks of [start, end] not in ingested_ranges and write
    them, with their ranges, to the swaps and ingested_ranges tables."""
    chunk       = cfg["chunk"]
    concurrency = cfg["concurrency"]

    # Read covered ranges as intervals (not as a per-block set — would be huge for big ranges)
    covered_rows = con.execute("""
        SELECT from_block, to_block FROM ingested_ranges
        WHERE NOT (to_block < ? OR from_block > ?)
        ORDER BY from_block
    """, [start, end]).fetchall()
    covered_ranges = [(int(r[0]), int(r[1])) for r in covered_rows]
    n_covered = sum(min(hi, end) - max(lo, start) + 1 for lo, hi in covered_ranges)
    if n_covered:
        print(f"  resume: {n_covered:,} blocks already ingested, skipping")

    chunks = _build_todo_chunks(start, end, covered_ranges, chunk)
    if not chunks:
        print("  nothing to do")
        return 0

    n_blocks = sum(to - fr + 1 for fr, to in chunks)
    print(f"  {len(chunks):,} chunks ({n_blocks:,} blocks) to fetch")

    sem         = asyncio.Semaphore(concurrency)
    total_swaps = 0
    done_chunks = 0
    t0 = time.time()

    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:

        async def fetch_chunk(fr, to) -> tuple[tuple, list[tuple]]:
            async with sem:
                logs = await get_logs_safe(session, fr, to)
            return (fr, to), [r for log in logs for r in [parse_log(log)] if r]

        BATCH = 50
        blocks_done_so_far = 0
        for batch_start in range(0, len(chunks), BATCH):
            batch = chunks[batch_start:batch_start + BATCH]
            tasks = [asyncio.create_task(fetch_chunk(fr, to)) for fr, to in batch]
            pending = []
            completed_ranges = []
            try:
                for coro in asyncio.as_completed(tasks):
                    rng, rows = await coro
                    pending.extend(rows)
                    completed_ranges.append(rng)
            except BaseException:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise
            del tasks

            con.execute("BEGIN")
            try:
                if pending:
                    df = pd.DataFrame(pending, columns=[
                        "block","tx_index","tx_hash","evt_index","pool","version",
                        "trader","token_in","token_out","amount_in","amount_out"
                    ])
                    con.execute("INSERT INTO swaps SELECT * FROM df")
                    del df
                for fr, to in completed_ranges:
                    con.execute("INSERT INTO ingested_ranges VALUES (?, ?, now())", [fr, to])
                con.execute("COMMIT")
            except BaseException:
                try:
                    con.execute("ROLLBACK")
                except duckdb.TransactionException:
                    # A failed COMMIT can already have rolled back.
                    pass
                raise

            total_swaps += len(pending)
            pending.clear()
            done_chunks += len(batch)

            blocks_done_so_far += sum(to - fr + 1 for fr, to in batch)
            elapsed = time.time() - t0
            pct  = done_chunks / len(chunks) * 100
            rate = blocks_done_so_far / elapsed if elapsed > 0 else 0
            print(
                f"  {pct:5.1f}%  chunks={done_chunks}/{len(chunks)}"
                f"  swaps={total_swaps:,}  {rate:.0f} blocks/s",
                flush=True
            )

    return total_swaps


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
async def resolve_block_range(args, session) -> tuple[int, int]:
    """Resolve --start-date/--end-date or --start-block/--end-block to (start, end)."""
    if args.start_block is not None and args.end_block is not None:
        return args.start_block, args.end_block

    if args.start_date and args.end_date:
        head = await get_head_block(session)

        start_ts = parse_date(args.start_date)
        end_ts   = parse_date(args.end_date)

        print(f"Resolving block range for {args.start_date} → {args.end_date}...")
        # Use head as upper bound; try block 1 as lower bound for safety.
        # Most chains have block 0 as genesis with timestamp 0, so start at 1.
        start_block = await find_block_for_timestamp(session, start_ts, 1, head)
        # For end_date, we want last block before midnight (exclusive end), so use end_ts and subtract 1
        end_block_plus1 = await find_block_for_timestamp(session, end_ts, start_block, head)
        end_block = end_block_plus1 - 1 if end_block_plus1 > start_block else end_block_plus1

        print(f"  block range: {start_block:,} → {end_block:,} ({end_block - start_block + 1:,} blocks)")
        return start_block, end_block

    raise SystemExit("Must provide either --start-date/--end-date or --start-block/--end-block")


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chain",       default="ethereum", choices=list(CHAINS.keys()))
    parser.add_argument("--rpc",         help="Override RPC URL")
    parser.add_argument("--db",          help="DuckDB path (default: swaps_<chain>.duckdb)")
    parser.add_argument("--start-date",  help="Start date YYYY-MM-DD (UTC, inclusive)")
    parser.add_argument("--end-date",    help="End date YYYY-MM-DD (UTC, exclusive)")
    parser.add_argument("--start-block", type=int, help="Start block (alt to --start-date)")
    parser.add_argument("--end-block",   type=int, help="End block (alt to --end-date)")
    parser.add_argument("--chunk",       type=int)
    parser.add_argument("--concurrency", type=int)
    args = parser.parse_args()

    chain_cfg = CHAINS[args.chain]
    cfg["rpc_url"]     = rpc_from_env(args.chain, args.rpc)
    cfg["chunk"]       = args.chunk       or chain_cfg["chunk"]
    cfg["concurrency"] = args.concurrency or chain_cfg["concurrency"]

    # v4 swaps are ingested on the chains that declare a PoolManager.
    cfg["topics"] = [SWAP_V2, SWAP_V3, SWAP_AERO_V1]
    if chain_cfg.get("v4"):
        cfg["topics"].append(SWAP_V4)
        print(f"v4: ENABLED (PoolManager={chain_cfg['v4']})")

    db_path = args.db or f"swaps_{args.chain}.duckdb"

    # Print only the RPC HOST, never the full URL — the path can carry an API credential.
    _rpc_host = cfg['rpc_url'].split('/')[2] if '://' in cfg['rpc_url'] else cfg['rpc_url']
    print(f"chain={args.chain}  rpc_host={_rpc_host}  db={db_path}")
    print(f"chunk={cfg['chunk']}  concurrency={cfg['concurrency']}")

    con = duckdb.connect(db_path, config={"TimeZone": "UTC"})
    init_db(con)

    connector = aiohttp.TCPConnector(limit=4)
    async with aiohttp.ClientSession(connector=connector) as session:
        start, end = await resolve_block_range(args, session)

    if start > end:
        raise SystemExit(f"Invalid range: start={start} > end={end}")

    print(f"Ingesting blocks {start:,}–{end:,} ({end-start+1:,} blocks)")

    t0 = time.time()
    n = await ingest(start, end, con)
    elapsed = time.time() - t0

    print(f"\nDone: {n:,} new swaps in {elapsed:.1f}s")

    print("Building indexes...", flush=True)
    # Cap memory + spill to disk so the rebuild can't OOM on a huge table.
    # The trader index (high-cardinality strings over every row) is the hog.
    tmp = os.path.join(os.path.dirname(os.path.abspath(db_path)) or ".",
                       f"duckdb_idxtmp_{args.chain}")
    os.makedirs(tmp, exist_ok=True)
    con.execute(f"PRAGMA temp_directory='{tmp}'")
    con.execute("PRAGMA memory_limit='50GB'")
    con.execute("CREATE INDEX IF NOT EXISTS idx_swaps_block  ON swaps (block)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_swaps_pool   ON swaps (pool)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_swaps_trader ON swaps (trader)")
    print("Indexes built.")

    row = con.execute("SELECT COUNT(*), COUNT(DISTINCT pool), COUNT(DISTINCT trader) FROM swaps").fetchone()
    print(f"DB totals: {row[0]:,} swaps, {row[1]:,} pools, {row[2]:,} traders")
    con.close()


if __name__ == "__main__":
    asyncio.run(main())
