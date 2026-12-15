"""Enrich EVM sandwich data with token metadata.

EVM ingest stores token_in / token_out as the per-pool labels 'token0' / 'token1'
(not addresses). This script resolves real addresses + symbol/name/decimals in
two stages:

  Stage 1 (pools): for each pool in `sandwiches`, eth_call token0() and token1()
                   to populate a `pools` table (pool -> token0_addr, token1_addr).
  Stage 2 (tokens): for each unique token address, eth_call symbol()/name()/decimals()
                    to populate a `tokens` table.

Inputs:  `sandwiches` table; a JSON-RPC endpoint (EVM_RPC_<CHAIN> or --rpc;
         Tron: an Ethereum-compatible JSON-RPC shim).
Outputs: `pools` and `tokens` tables. Both stages are idempotent and skip
         already-resolved rows.

Usage:
  python enrich_tokens.py --db swaps_tron.duckdb --chain tron --stage pools
  python enrich_tokens.py --db swaps_tron.duckdb --chain tron --stage tokens
"""
import argparse
import asyncio
import json
import os
import re
import sys
import time
from typing import Optional

import aiohttp
import duckdb

CHAIN_CHOICES = ["ethereum", "base", "arbitrum", "monad", "tron"]

SEL_TOKEN0   = "0x0dfe1681"
SEL_TOKEN1   = "0xd21220a7"
SEL_SYMBOL   = "0x95d89b41"
SEL_NAME     = "0x06fdde03"
SEL_DECIMALS = "0x313ce567"

# Uniswap v4 pool resolution. A v4 PoolId (66-char bytes32) is a hash, so token0/1
# can't be eth_call'd. But the PoolManager's Initialize event logs the PoolId with
# its currencies (all indexed → in topics):
#   Initialize(PoolId indexed id, Currency indexed c0, Currency indexed c1, ...)
#   topic0 = 0xdd466e67...
# We scan Initialize over the chain's range, building PoolId -> (token0, token1).
# Native ETH is currency 0x000…0 in v4; map it to the chain's WETH so v4 pools
# share token addresses with v2/v3 WETH pools.
V4_INIT_TOPIC0 = "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"
ZERO_ADDR      = "0x0000000000000000000000000000000000000000"
V4 = {
    # chain: (PoolManager, deploy_block, getLogs_max_span, native_weth_alias)
    "ethereum": ("0x000000000004444c5dc75cb358380d2e3de08a90", 21688329,   1000,
                 "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"),
    "base":     ("0x498581ff718922c3f8e6a244956af099b2652b2b", 25350988, 100000,
                 "0x4200000000000000000000000000000000000006"),
    "arbitrum": ("0x360e68faccca8ca495c1b759fd9eee466db9fb32", 297842872, 10000,
                 "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"),
    "monad":    ("0x188d586ddcf52439676ca21a244753fa19f9ea8e", 29255895,   1000,
                 None),   # Monad native = MON; no canonical WETH alias here
}


def init_tables(con: duckdb.DuckDBPyConnection):
    con.execute("""
        CREATE TABLE IF NOT EXISTS pools (
            pool       VARCHAR PRIMARY KEY,
            token0     VARCHAR,
            token1     VARCHAR,
            fetched_at TIMESTAMP DEFAULT now(),
            error      VARCHAR
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS tokens (
            address    VARCHAR PRIMARY KEY,
            symbol     VARCHAR,
            name       VARCHAR,
            decimals   INTEGER,
            fetched_at TIMESTAMP DEFAULT now(),
            error      VARCHAR
        )
    """)


def decode_addr(hex_data: str) -> Optional[str]:
    if not hex_data or hex_data == "0x":
        return None
    data = bytes.fromhex(hex_data[2:])
    if len(data) < 32:
        return None
    return "0x" + data[-20:].hex()


def decode_string(hex_data: str) -> Optional[str]:
    if not hex_data or hex_data == "0x":
        return None
    data = bytes.fromhex(hex_data[2:])
    if len(data) >= 64:
        try:
            length = int.from_bytes(data[32:64], "big")
            if 0 < length <= len(data) - 64:
                s = data[64:64 + length].decode("utf-8", errors="replace").rstrip("\x00")
                if s:
                    return s
        except Exception:
            pass
    try:
        s = data[:32].decode("utf-8", errors="replace").rstrip("\x00").rstrip()
        return s or None
    except Exception:
        return None


def decode_uint(hex_data: str) -> Optional[int]:
    if not hex_data or hex_data == "0x":
        return None
    try:
        return int(hex_data, 16)
    except Exception:
        return None


async def rpc_batch(session: aiohttp.ClientSession, rpc_url: str, batch: list[dict],
                    retries: int = 3) -> list:
    for attempt in range(retries):
        try:
            async with session.post(rpc_url, json=batch,
                                     timeout=aiohttp.ClientTimeout(total=30)) as r:
                if r.status == 429:
                    await asyncio.sleep(2 ** attempt)
                    continue
                return await r.json()
        except (aiohttp.ClientError, asyncio.TimeoutError):
            if attempt == retries - 1:
                return []
            await asyncio.sleep(1 + attempt)
    return []


async def fetch_pool(session: aiohttp.ClientSession, rpc_url: str, pool: str,
                     req_id: int) -> tuple[str, Optional[str], Optional[str], Optional[str]]:
    batch = [
        {"jsonrpc": "2.0", "id": req_id*2 + 0, "method": "eth_call",
         "params": [{"to": pool, "data": SEL_TOKEN0}, "latest"]},
        {"jsonrpc": "2.0", "id": req_id*2 + 1, "method": "eth_call",
         "params": [{"to": pool, "data": SEL_TOKEN1}, "latest"]},
    ]
    res = await rpc_batch(session, rpc_url, batch)
    if not isinstance(res, list):
        return pool, None, None, "non-list response"
    by_id = {r.get("id"): r for r in res}
    t0_r = by_id.get(req_id*2 + 0, {})
    t1_r = by_id.get(req_id*2 + 1, {})
    t0 = decode_addr(t0_r.get("result")) if "result" in t0_r else None
    t1 = decode_addr(t1_r.get("result")) if "result" in t1_r else None
    err = None
    if t0 is None and t1 is None:
        errs = [r.get("error", {}).get("message") for r in (t0_r, t1_r) if r.get("error")]
        err = "; ".join(filter(None, errs))[:200] or "no result"
    return pool, t0, t1, err


async def fetch_token(session: aiohttp.ClientSession, rpc_url: str, addr: str,
                      req_id: int):
    batch = [
        {"jsonrpc": "2.0", "id": req_id*3 + 0, "method": "eth_call",
         "params": [{"to": addr, "data": SEL_SYMBOL}, "latest"]},
        {"jsonrpc": "2.0", "id": req_id*3 + 1, "method": "eth_call",
         "params": [{"to": addr, "data": SEL_NAME}, "latest"]},
        {"jsonrpc": "2.0", "id": req_id*3 + 2, "method": "eth_call",
         "params": [{"to": addr, "data": SEL_DECIMALS}, "latest"]},
    ]
    res = await rpc_batch(session, rpc_url, batch)
    if not isinstance(res, list):
        return addr, None, None, None, "non-list response"
    by_id = {r.get("id"): r for r in res}
    s_r = by_id.get(req_id*3 + 0, {})
    n_r = by_id.get(req_id*3 + 1, {})
    d_r = by_id.get(req_id*3 + 2, {})
    symbol = decode_string(s_r.get("result")) if "result" in s_r else None
    name   = decode_string(n_r.get("result")) if "result" in n_r else None
    dec    = decode_uint(d_r.get("result"))   if "result" in d_r else None
    err = None
    if symbol is None and name is None and dec is None:
        errs = [r.get("error", {}).get("message") for r in (s_r, n_r, d_r) if r.get("error")]
        err = "; ".join(filter(None, errs))[:200] or "no result"
    return addr, symbol, name, dec, err


async def run_stage(rpc_url: str, items: list[str], fetch_fn, concurrency: int,
                    label: str) -> list:
    sem = asyncio.Semaphore(concurrency)
    results = []
    async with aiohttp.ClientSession() as session:
        async def bound(x, i):
            async with sem:
                return await fetch_fn(session, rpc_url, x, i)
        coros = [bound(x, i) for i, x in enumerate(items)]
        for i, fut in enumerate(asyncio.as_completed(coros)):
            results.append(await fut)
            if (i + 1) % 100 == 0 or (i + 1) == len(items):
                print(f"  {label}: {i+1}/{len(items)}", flush=True)
    return results


async def _get_head_block(session, rpc_url) -> int:
    r = await rpc_batch(session, rpc_url,
                        [{"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []}])
    return int(r[0]["result"], 16) if r and "result" in r[0] else 0


# eth_getLogs answers are not taken at face value. Some providers answer HTTP
# 200 with an empty result for ranges that hold logs, so an empty chunk must
# come back empty GETLOGS_EMPTY_CONFIRM more times before it is believed, and
# a chunk that never gets a well-formed answer fails the scan instead of
# reading as "no Initialize here".
GETLOGS_TRIES = 6           # attempts per request on transient failures
GETLOGS_EMPTY_CONFIRM = 2   # re-requests an empty answer must survive
_TOO_LARGE = re.compile(r"range|too large|too big|exceed|narrow|block limit|max.*block"
                        r"|response size|more than \d+ results", re.I)
_TRANSIENT = re.compile(r"rate.?limit|too many requests|throttl|capacity|timeout|busy", re.I)


class ScanError(RuntimeError):
    """A getLogs chunk could not be read, so its range is unknown, not empty."""


async def _getlogs(session, rpc_url: str, flt: dict) -> tuple[str, object]:
    """One eth_getLogs. Returns ("ok", logs) for a list `result`, or ("too_large",
    message) for a range rejection the caller bisects. Transport failures, non-200
    answers, JSON-RPC errors that are not range rejections, and any `result` that
    is not a list are retried with backoff; ScanError once the tries run out."""
    last = None
    for attempt in range(GETLOGS_TRIES):
        if attempt:
            await asyncio.sleep(min(30, 2 ** attempt))
        try:
            async with session.post(rpc_url, json={"jsonrpc": "2.0", "id": 1,
                                                   "method": "eth_getLogs", "params": [flt]},
                                    timeout=aiohttp.ClientTimeout(total=60)) as r:
                body = await r.text()
                if r.status == 413:
                    return "too_large", f"HTTP 413 {body[:120]}"
                if r.status != 200:
                    last = f"HTTP {r.status} {body[:120]}"
                    continue
            d = json.loads(body)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            last = f"{type(e).__name__}: {e}"[:200]
            continue
        if not isinstance(d, dict):
            last = f"non-object answer ({type(d).__name__})"
            continue
        err = d.get("error")
        if err:
            msg = str(err.get("message") if isinstance(err, dict) else err)[:200]
            if _TOO_LARGE.search(msg) and not _TRANSIENT.search(msg):
                return "too_large", msg
            last = f"JSON-RPC error: {msg}"
            continue
        res = d.get("result")
        if not isinstance(res, list):
            last = f"`result` is {type(res).__name__}, not a list"
            continue
        return "ok", res
    raise ScanError(f"eth_getLogs {int(flt['fromBlock'], 16):,}-{int(flt['toBlock'], 16):,}: "
                    f"no valid answer after {GETLOGS_TRIES} tries (last: {last})")


async def _scan_initialize(rpc_url: str, pm: str, lo: int, hi: int, max_span: int,
                           need: set[str], native_weth: Optional[str]) -> dict[str, tuple]:
    """Scan v4 Initialize logs in [lo,hi], return {poolId: (token0, token1)} for the
    PoolIds in `need`. Reads currencies straight from indexed topics. Bisects on
    range rejections. Stops early once every needed PoolId is found. Raises
    ScanError if any chunk could not be read."""
    out: dict[str, tuple] = {}
    init_topic0 = V4_INIT_TOPIC0
    sem = asyncio.Semaphore(6)   # modest: some providers throttle bigger bursts
    stats = {"chunks": 0, "empty": 0, "empty_then_logs": 0}

    def absorb(logs):
        for lg in logs:
            t = lg.get("topics") or []
            if (lg.get("address") or "").lower() != pm or not t or t[0].lower() != init_topic0:
                raise ScanError(f"provider returned a log outside the filter: "
                                f"address={lg.get('address')} topic0={t[:1]}")
            if len(t) < 4:
                continue
            pid = t[1].lower()
            if pid not in need or pid in out:
                continue
            c0 = "0x" + t[2][-40:].lower()
            c1 = "0x" + t[3][-40:].lower()
            if native_weth:
                if c0 == ZERO_ADDR: c0 = native_weth
                if c1 == ZERO_ADDR: c1 = native_weth
            out[pid] = (c0, c1)

    async with aiohttp.ClientSession() as session:
        # The sem is held only for each HTTP call, never across the bisection.
        async def fetch_safe(fr, to):
            flt = {"fromBlock": hex(fr), "toBlock": hex(to),
                   "address": pm, "topics": [init_topic0]}
            for confirm in range(GETLOGS_EMPTY_CONFIRM + 1):
                if confirm:
                    await asyncio.sleep(0.5 * confirm)
                async with sem:
                    kind, val = await _getlogs(session, rpc_url, flt)
                if kind == "too_large":
                    if fr >= to:
                        raise ScanError(f"eth_getLogs rejects even block {fr:,}: {val}")
                    mid = (fr + to) // 2
                    await fetch_safe(fr, mid)
                    await fetch_safe(mid + 1, to)
                    return
                if val:
                    if confirm:
                        stats["empty_then_logs"] += 1
                    absorb(val)
                    stats["chunks"] += 1
                    return
            stats["empty"] += 1
            stats["chunks"] += 1

        b = lo
        chunks = []
        while b <= hi:
            chunks.append((b, min(b + max_span - 1, hi)))
            b += max_span
        BATCH = 12
        for i in range(0, len(chunks), BATCH):
            await asyncio.gather(*[fetch_safe(fr, to) for fr, to in chunks[i:i+BATCH]])
            if len(out) >= len(need):
                break   # found everything we needed
            if (i // BATCH) % 5 == 0:
                print(f"  v4 Initialize scan: {min(i+BATCH,len(chunks))}/{len(chunks)} chunks, "
                      f"resolved {len(out)}/{len(need)}", flush=True)
    print(f"  {pm}: {stats['chunks']:,} ranges read ({stats['empty']:,} confirmed empty; "
          f"{stats['empty_then_logs']:,} answered [] before returning logs)", flush=True)
    return out


def resolve_v4_pools(con, chain: str, rpc_url: str, v4_ids: list[str]):
    """Resolve v4 PoolIds to token0/token1 via the PoolManager Initialize event."""
    if chain not in V4:
        sys.exit(f"sandwiches holds {len(v4_ids)} Uniswap v4 PoolId(s), but chain '{chain}' "
                 "has no v4 PoolManager in V4. Check that --chain matches --db.")
    pm, deploy, max_span, native_weth = V4[chain]
    need = {p.lower() for p in v4_ids}
    print(f"stage 1 (pools): resolving {len(need)} v4 PoolId(s) via Initialize events "
          f"(PoolManager {pm}, from block {deploy:,})...", flush=True)

    async def _run():
        async with aiohttp.ClientSession() as s:
            head = await _get_head_block(s, rpc_url)
        if not head:
            raise ScanError("eth_blockNumber failed; cannot bound the Initialize scan")
        hi = head
        return await _scan_initialize(rpc_url, pm, deploy, hi, max_span, need, native_weth)

    t = time.time()
    try:
        resolved = asyncio.run(_run())
    except ScanError as e:
        # Nothing is written: an unread range would make "no Initialize event
        # found" a false claim for the PoolIds it might hold.
        sys.exit(f"  v4 Initialize scan FAILED, no v4 pools written: {e}")
    print(f"  done in {time.time()-t:.1f}s — resolved {len(resolved)}/{len(need)} v4 PoolIds")

    rows = []
    for pid in v4_ids:
        key = pid.lower()
        if key in resolved:
            t0, t1 = resolved[key]
            rows.append((pid, t0, t1, None))
        else:
            rows.append((pid, None, None, "v4 PoolId: no Initialize event found in scanned range"))
    con.executemany(
        "INSERT OR REPLACE INTO pools (pool, token0, token1, error) VALUES (?, ?, ?, ?)", rows)
    n_ok = sum(1 for r in rows if r[1])
    print(f"  wrote {len(rows)} v4 pools ({n_ok} resolved; {len(rows)-n_ok} unresolved)")


def stage_pools(con: duckdb.DuckDBPyConnection, rpc_url: str, concurrency: int, chain: str):
    # Pools not yet in `pools`, PLUS v4 PoolIds recorded with NULL tokens, which
    # a re-run scans for again.
    pending = [r[0] for r in con.execute("""
        SELECT DISTINCT pool FROM sandwiches
        WHERE pool NOT IN (SELECT pool FROM pools)
        UNION
        SELECT pool FROM pools
        WHERE length(pool) = 66 AND token0 IS NULL
        ORDER BY pool
    """).fetchall()]

    # Uniswap v4 pools are stored as the bytes32 PoolId (66 chars), not a contract
    # address (42 chars). token0()/token1() can't be eth_call'd on a hash — instead
    # we resolve via the PoolManager Initialize event (see resolve_v4_pools), which
    # logs each PoolId's currencies.
    v4_ids  = [p for p in pending if len(p) == 66]
    pending = [p for p in pending if len(p) != 66]
    if v4_ids:
        resolve_v4_pools(con, chain, rpc_url, v4_ids)

    print(f"stage 1 (pools): {len(pending)} pools to resolve")
    if not pending:
        return
    t = time.time()
    results = asyncio.run(run_stage(rpc_url, pending, fetch_pool, concurrency, "pools"))
    print(f"  done in {time.time()-t:.1f}s")
    con.executemany(
        "INSERT OR REPLACE INTO pools (pool, token0, token1, error) VALUES (?, ?, ?, ?)",
        results,
    )
    n_ok = sum(1 for r in results if r[1] or r[2])
    print(f"  wrote {len(results)} pools ({n_ok} resolved; {len(results)-n_ok} failed)")


def stage_tokens(con: duckdb.DuckDBPyConnection, rpc_url: str, concurrency: int):
    pending = [r[0] for r in con.execute("""
        WITH all_tokens AS (
            SELECT token0 AS addr FROM pools WHERE token0 IS NOT NULL
            UNION
            SELECT token1 AS addr FROM pools WHERE token1 IS NOT NULL
        )
        SELECT DISTINCT addr FROM all_tokens
        WHERE addr NOT IN (SELECT address FROM tokens)
        ORDER BY addr
    """).fetchall()]
    print(f"stage 2 (tokens): {len(pending)} tokens to enrich")
    if not pending:
        return
    t = time.time()
    results = asyncio.run(run_stage(rpc_url, pending, fetch_token, concurrency, "tokens"))
    print(f"  done in {time.time()-t:.1f}s")
    con.executemany(
        "INSERT OR REPLACE INTO tokens (address, symbol, name, decimals, error) VALUES (?, ?, ?, ?, ?)",
        results,
    )
    n_ok = sum(1 for r in results if r[1] or r[3] is not None)
    print(f"  wrote {len(results)} tokens ({n_ok} with symbol or decimals; {len(results)-n_ok} failed)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--chain", required=True, choices=CHAIN_CHOICES)
    ap.add_argument("--rpc", help="JSON-RPC endpoint (default: $EVM_RPC_<CHAIN>)")
    ap.add_argument("--concurrency", type=int, default=8)
    ap.add_argument("--stage", choices=["pools", "tokens"], required=True)
    args = ap.parse_args()

    rpc_url = args.rpc or os.environ.get(f"EVM_RPC_{args.chain.upper()}")
    if not rpc_url:
        sys.exit(f"No RPC endpoint: set EVM_RPC_{args.chain.upper()} or pass --rpc")
    if not os.path.exists(args.db):
        sys.exit(f"DB not found: {args.db}")

    # Print only the RPC host — the URL path can carry an API credential.
    rpc_host = rpc_url.split("/")[2] if "://" in rpc_url else rpc_url
    print(f"DB:    {args.db}")
    print(f"chain: {args.chain}")
    print(f"RPC:   {rpc_host}")

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    init_tables(con)

    if args.stage == "pools":
        stage_pools(con, rpc_url, args.concurrency, args.chain)
    else:
        stage_tokens(con, rpc_url, args.concurrency)


if __name__ == "__main__":
    main()
