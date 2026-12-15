#!/usr/bin/env python3
"""
Fetch RPC block timestamps for the front and back blocks of the bot sandwiches.

Each `ts` is the `timestamp` field that eth_getBlockByNumber returns, in unix
seconds.

Scope: the DISTINCT set of front_block and back_block over the sandwiches in
`bot_entity_sandwiches` (--members) minus the attacks in --exclude. Chains:
Tron, Base, Arbitrum and Monad; Ethereum uses fetch_block_times_eth.py.

Stores results in block_times:
  block UBIGINT PRIMARY KEY, ts BIGINT

Idempotent / resumable: skips blocks already present in block_times.

Usage:
  python fetch_block_times.py --chain base --exclude mutual_attacks/excluded_attacks.parquet
  python fetch_block_times.py --chain arbitrum --exclude mutual_attacks/excluded_attacks.parquet
  python fetch_block_times.py --chain tron --exclude mutual_attacks/excluded_attacks.parquet \
      --rpc <url> --concurrency 8
"""
import argparse
import asyncio
import os
import sys

import aiohttp
import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "entities"))
from population import add_arguments, population_sql  # noqa: E402

# DB defaults per chain. The RPC endpoint comes from --rpc or EVM_RPC_<CHAIN>
# (Tron: an Ethereum-compatible JSON-RPC shim). Some Tron providers time out at
# concurrency 16 → default is 8.
CHAINS = {
    "tron": {"db": "swaps_tron.duckdb"},
    "base": {"db": "swaps_base.duckdb"},
    "arbitrum": {"db": "swaps_arbitrum.duckdb"},
    "monad": {"db": "swaps_monad.duckdb"},
}

BATCH    = 200   # concurrent RPC calls per flush
REPORT_N = 1000


async def rpc(session, rpc_url, method, params, idx=1):
    payload = {"jsonrpc": "2.0", "id": idx, "method": method, "params": params}
    async with session.post(rpc_url, json=payload) as resp:
        return await resp.json()


async def fetch_one(session, rpc_url, block, sem):
    async with sem:
        try:
            res = await rpc(session, rpc_url, "eth_getBlockByNumber",
                            [hex(block), False])
            r = res.get("result")
            if not r or "timestamp" not in r:
                return block, None
            return block, int(r["timestamp"], 16)
        except Exception:
            return block, None


async def main_async(args):
    cfg = CHAINS[args.chain]
    rpc_url = args.rpc or os.environ.get(f"EVM_RPC_{args.chain.upper()}")
    if not rpc_url:
        raise SystemExit(f"No RPC endpoint: set EVM_RPC_{args.chain.upper()} or pass --rpc")
    db_path = args.db or cfg["db"]
    con = duckdb.connect(db_path, config={"TimeZone": "UTC"})

    con.execute("""
        CREATE TABLE IF NOT EXISTS block_times (
            block UBIGINT PRIMARY KEY,
            ts    BIGINT
        )
    """)

    # DISTINCT front+back blocks of the bot population.
    print("Collecting bot blocks...", flush=True)
    pop = population_sql(con, args.members, args.exclude)
    parts = [f"SELECT front_block AS b FROM ({pop})",
             f"SELECT back_block  AS b FROM ({pop})"]
    rows = con.execute(
        "SELECT DISTINCT b FROM (" + " UNION ALL ".join(parts) + ") WHERE b IS NOT NULL"
    ).fetchall()
    all_blocks = [int(r[0]) for r in rows]
    print(f"  total unique blocks: {len(all_blocks):,}", flush=True)

    done = {int(r[0]) for r in con.execute("SELECT block FROM block_times").fetchall()}
    todo = [b for b in all_blocks if b not in done]
    print(f"  already fetched: {len(done):,}  remaining: {len(todo):,}", flush=True)

    if not todo:
        print("All done.", flush=True)
        con.close()
        return

    sem = asyncio.Semaphore(args.concurrency)
    connector = aiohttp.TCPConnector(limit=args.concurrency + 10)
    fetched = 0
    errors  = 0

    async with aiohttp.ClientSession(connector=connector) as session:
        for i in range(0, len(todo), BATCH):
            batch = todo[i:i + BATCH]
            tasks = [fetch_one(session, rpc_url, b, sem) for b in batch]
            results = await asyncio.gather(*tasks)

            insert_rows = []
            for block, ts in results:
                if ts is None:
                    errors += 1
                else:
                    insert_rows.append((block, ts))

            if insert_rows:
                con.executemany(
                    "INSERT OR IGNORE INTO block_times VALUES (?, ?)", insert_rows)
                con.commit()

            fetched += len(insert_rows)
            if (i // BATCH) % (REPORT_N // BATCH + 1) == 0 or i + BATCH >= len(todo):
                pct = (i + len(batch)) / len(todo) * 100
                print(f"  {fetched:,} fetched  {errors:,} errors  {pct:.1f}%", flush=True)

    print(f"\nDone. fetched={fetched:,}  errors={errors:,}", flush=True)
    con.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--chain", required=True, choices=sorted(CHAINS))
    p.add_argument("--db", default=None, help="Override DB path")
    p.add_argument("--rpc", default=None, help="Override RPC URL")
    p.add_argument("--concurrency", type=int, default=8,
                   help="Concurrent RPC calls (some Tron providers time out above 8)")
    add_arguments(p, "bot_entity_sandwiches")
    args = p.parse_args()
    asyncio.run(main_async(args))
