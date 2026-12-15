#!/usr/bin/env python3
"""
For each distinct block where a real-bot private-victim sandwich landed (front
or back leg), fetch the block header from the RPC and record the builder
(`miner`/`feeRecipient`) plus `extraData` (builders typically self-identify there).

Inputs:  `eth_entity_private_sw_view` and `day_blocks` tables (default mode) —
or an explicit block window (--census-from/--census-to); an Ethereum JSON-RPC
endpoint ($EVM_RPC_ETHEREUM or --rpc).
Output: `block_builders` table in the same DB with (block, builder, extra_data,
extra_data_decoded, gas_used, gas_limit, base_fee_wei, timestamp).

Resumable: skips blocks already in the table.

Usage:
    python fetch_block_builders.py --db swaps_ethereum.duckdb
"""

import argparse
import asyncio
import os
import time
from urllib.parse import urlsplit

import aiohttp
import duckdb


RPC_URL = os.environ.get("EVM_RPC_ETHEREUM")


def hex_to_int(h):
    return int(h, 16) if h and h != "0x" else 0


def safe_decode_extra(hex_str: str) -> str:
    """Decode hex extraData to printable ASCII; junk bytes get replaced."""
    if not hex_str or hex_str == "0x":
        return ""
    try:
        b = bytes.fromhex(hex_str[2:])
        # Keep printable ASCII; replace others with ·
        s = b.decode("utf-8", errors="replace")
        return "".join(c if 32 <= ord(c) < 127 else "·" for c in s)
    except Exception:
        return ""


async def rpc_call(session, method, params, retries=3):
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    last_err = None
    for attempt in range(retries):
        try:
            async with session.post(RPC_URL, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status >= 500 or resp.status == 429:
                    await asyncio.sleep(0.5 * (attempt + 1))
                    last_err = f"HTTP {resp.status}"
                    continue
                d = await resp.json(content_type=None)
            if "error" in d:
                last_err = d["error"].get("message", "unknown")
                await asyncio.sleep(0.3 * (attempt + 1))
                continue
            return d.get("result")
        except Exception as e:
            last_err = e
            await asyncio.sleep(0.3 * (attempt + 1))
    raise RuntimeError(f"rpc retries exhausted: {last_err}")


async def get_header(session, block: int):
    return await rpc_call(session, "eth_getBlockByNumber", [hex(block), False])


def init_table(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS block_builders (
            block               UBIGINT PRIMARY KEY,
            builder             VARCHAR,            -- miner / feeRecipient (lowercase)
            extra_data          VARCHAR,            -- raw hex
            extra_data_decoded  VARCHAR,            -- ASCII-printable best-effort
            gas_used            UBIGINT,
            gas_limit           UBIGINT,
            base_fee_wei        VARCHAR,            -- string for safety
            timestamp           UBIGINT
        )
    """)


def get_target_blocks(con, baseline_per_day: int = 12) -> list[int]:
    """Blocks to fetch headers for: every real-bot private-victim sandwich block,
    plus a random BASELINE sample of ordinary blocks.

    The baseline is what makes a builder excess ratio computable. Excess is
    (builder's share of sandwiches) / (builder's share of blocks), and the
    denominator cannot come from sandwich blocks -- using those as their own
    denominator is circular and would report every builder at ~1.0 by
    construction. The study spans far too many blocks to fetch, so we
    draw a uniform sample per day instead: builder market share moves slowly
    (over months, as builders enter and exit), so a daily sample estimates it
    accurately at a tiny fraction of the requests.

    Sampling is deterministic (hash of the block number) so re-runs pick the
    same baseline blocks and the resume logic stays meaningful.
    """
    sw_blocks = [r[0] for r in con.execute("""
        SELECT DISTINCT block FROM (
            SELECT front_block AS block FROM eth_entity_private_sw_view
            UNION
            SELECT back_block  AS block FROM eth_entity_private_sw_view
        ) ORDER BY block
    """).fetchall()]

    # Uniform baseline over the same block range, `baseline_per_day` per day.
    # hash(block) % n < k keeps a deterministic pseudo-random subset; day_blocks
    # gives the per-day ranges so the sample tracks the study's own calendar.
    base_blocks = [r[0] for r in con.execute(f"""
        WITH rng AS (
            SELECT MIN(front_block) AS lo, MAX(back_block) AS hi
            FROM eth_entity_private_sw_view
        ),
        d AS (
            SELECT block_lo, block_hi FROM day_blocks, rng
            WHERE block_hi >= rng.lo AND block_lo <= rng.hi
        ),
        cand AS (
            SELECT block_lo + CAST(
                       (HASH(block_lo * 1000 + g.i) % (block_hi - block_lo + 1))
                       AS BIGINT) AS block
            FROM d, generate_series(0, {baseline_per_day - 1}) AS g(i)
            WHERE block_hi > block_lo
        )
        SELECT DISTINCT block FROM cand ORDER BY block
    """).fetchall()]

    both = sorted(set(sw_blocks) | set(base_blocks))
    print(f"  sandwich blocks: {len(sw_blocks):,}")
    print(f"  baseline blocks: {len(base_blocks):,} "
          f"({baseline_per_day}/day, deterministic sample)")
    print(f"  union:           {len(both):,}")
    return both


async def ingest_block_headers(con, blocks: list[int], concurrency: int = 16):
    """Fetch headers for `blocks` (skip those already in the table). Commits per batch."""
    # Skip already-done
    existing = {r[0] for r in con.execute("SELECT block FROM block_builders").fetchall()}
    todo = [b for b in blocks if b not in existing]
    print(f"  total target blocks: {len(blocks):,}")
    print(f"  already done: {len(existing):,}")
    print(f"  to fetch: {len(todo):,}")
    if not todo:
        return 0

    sem = asyncio.Semaphore(concurrency)
    BATCH = 200
    n_done = 0
    n_failed = 0
    pending = []
    t0 = time.time()

    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:

        async def fetch(b):
            async with sem:
                try:
                    h = await get_header(session, b)
                except Exception as e:
                    return b, None, str(e)
                return b, h, None

        for batch_start in range(0, len(todo), BATCH):
            batch = todo[batch_start:batch_start + BATCH]
            tasks = [asyncio.create_task(fetch(b)) for b in batch]
            results = await asyncio.gather(*tasks)

            for b, h, err in results:
                if err or not h:
                    n_failed += 1
                    continue
                builder = (h.get("miner") or "").lower() or None
                extra = h.get("extraData") or ""
                pending.append((
                    b,
                    builder,
                    extra,
                    safe_decode_extra(extra),
                    hex_to_int(h.get("gasUsed", "0x0")),
                    hex_to_int(h.get("gasLimit", "0x0")),
                    str(hex_to_int(h.get("baseFeePerGas", "0x0"))),
                    hex_to_int(h.get("timestamp", "0x0")),
                ))

            if pending:
                con.execute("BEGIN")
                con.executemany("""
                    INSERT OR IGNORE INTO block_builders
                    (block, builder, extra_data, extra_data_decoded,
                     gas_used, gas_limit, base_fee_wei, timestamp)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, pending)
                con.execute("COMMIT")
                n_done += len(pending)
                pending.clear()

            elapsed = time.time() - t0
            rate = (n_done + n_failed) / elapsed if elapsed > 0 else 0
            print(f"  {n_done+n_failed:,}/{len(todo):,}  "
                  f"({rate:.1f} blk/s, failed={n_failed})", flush=True)

    return n_done


def summary(con):
    n = con.execute("SELECT COUNT(*) FROM block_builders").fetchone()[0]
    print(f"\n=== {n:,} block headers fetched ===")
    print(f"\n--- Top builders by block count ---")
    print(f"{'builder':<44s}  {'blocks':>8s}  {'sample extra_data':<40s}")
    for r in con.execute("""
        SELECT builder, COUNT(*) AS n,
               ANY_VALUE(extra_data_decoded) AS sample_extra
        FROM block_builders
        GROUP BY builder
        ORDER BY n DESC
        LIMIT 25
    """).fetchall():
        ex = (r[2] or "")[:40]
        print(f"{r[0]}  {r[1]:>8,}  {ex}")

    # Group by extra_data (often more reliable than fee recipient — builders rotate addrs but extra_data is consistent)
    print(f"\n--- Top extra_data tags (builder self-identification) ---")
    print(f"{'extra_data_decoded':<40s}  {'blocks':>8s}")
    for r in con.execute("""
        SELECT extra_data_decoded, COUNT(*) AS n
        FROM block_builders
        WHERE extra_data_decoded != ''
        GROUP BY extra_data_decoded
        ORDER BY n DESC
        LIMIT 20
    """).fetchall():
        print(f"{r[0][:40]:<40s}  {r[1]:>8,}")


async def main():
    global RPC_URL
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--rpc", default=RPC_URL,
                        help="Ethereum JSON-RPC endpoint (default: $EVM_RPC_ETHEREUM)")
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--baseline-per-day", type=int, default=12,
                        help="random non-sandwich blocks per day, for the "
                             "builder market-share denominator (0 disables)")
    parser.add_argument("--census-from", type=int,
                        help="fetch EVERY block from here (inclusive), instead "
                             "of a sample. Use with --census-to for an exact "
                             "market-share denominator over a window.")
    parser.add_argument("--census-to", type=int)
    args = parser.parse_args()
    if not args.rpc:
        raise SystemExit("No RPC endpoint: set EVM_RPC_ETHEREUM or pass --rpc")
    RPC_URL = args.rpc

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    init_table(con)

    print(f"DB: {args.db}")
    print(f"RPC host: {urlsplit(RPC_URL).hostname}")
    print(f"Concurrency: {args.concurrency}")

    if args.census_from is not None and args.census_to is not None:
        # Census mode: every block in the window. A sampled denominator is fine
        # for a builder holding tens of percent, but a 3%-share builder gets
        # only a handful of sampled blocks per month, so its excess ratio
        # carries error bars far wider than the effect being measured. Over a
        # short window a census is affordable and removes the uncertainty.
        print(f"\nCensus mode: blocks {args.census_from:,}..{args.census_to:,}")
        blocks = list(range(args.census_from, args.census_to + 1))
        print(f"  {len(blocks):,} blocks in range")
    else:
        print("\nResolving target blocks (sandwich blocks + baseline sample)...")
        blocks = get_target_blocks(con, baseline_per_day=args.baseline_per_day)
    if not blocks:
        return

    print(f"\nFetching headers...")
    n = await ingest_block_headers(con, blocks, args.concurrency)
    print(f"\nDone: {n:,} new headers")

    summary(con)
    con.close()


if __name__ == "__main__":
    asyncio.run(main())
