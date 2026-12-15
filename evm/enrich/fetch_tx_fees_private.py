#!/usr/bin/env python3
"""
Fetch gas fees + coinbase payments for the private-scope bot sandwiches (ETH only).

Strategy:
  - eth_getBlockReceipts per block that holds a leg -> gas_fee = gasUsed * effectiveGasPrice
  - debug_traceTransaction per bot tx                -> coinbase_payment = ETH sent to builder addrs

Inputs:  `sandwiches` and `bot_entity_sandwiches_private` (--members; the legs
of every sandwich of the private-scope bot entities, minus the attacks in
--exclude), and the attempts of `real_bot_attempts` by `real_bots_only_private`;
`swaps`, which gives the block of every leg; an Ethereum JSON-RPC endpoint with
eth_getBlockReceipts + debug_traceTransaction ($EVM_RPC_ETHEREUM or --rpc).
Outputs: tx_fees table (created if not exists):
  tx_hash TEXT PK, gas_fee_wei HUGEINT, coinbase_payment_wei HUGEINT, block UINTEGER

Each leg is looked up in the receipts of the block that `swaps` records for
it. A run of legs spans up to --max-blocks-apart blocks (run_detection.py and
extract_real_bot_attempts.py), so a leg in front_tx_list or back_tx_list can
sit in another block than front_block or back_block.

A tx is stored only when its block receipts list it and its trace was fetched.
The others count as errors. The run exits 3 while any selected tx has no row
in tx_fees, so it is repeated until it exits 0.
Idempotent: skips already-fetched hashes.

Usage:
  python fetch_tx_fees_private.py --exclude mutual_attacks/excluded_attacks.parquet
  python fetch_tx_fees_private.py --exclude mutual_attacks/excluded_attacks.parquet \
      --db swaps_ethereum.duckdb --concurrency 32
"""
import argparse
import asyncio
import os
import sys
from collections import defaultdict

import aiohttp
import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "entities"))
from population import add_arguments, population_sql  # noqa: E402

RPC_URL     = os.environ.get("EVM_RPC_ETHEREUM")
DB_PATH     = "swaps_ethereum.duckdb"
CONCURRENCY = 32

BUILDER_ADDRESSES = {
    "0x4838b106fce9647bdf1e7877bf73ce8b0bad5f97",
    "0x1f9090aae28b8a3dceadf281b0f12828e676c326",
    "0xf573d99385c05c23b24ed33de616ad16a43a0919",
    "0x95222290dd7278aa3ddd389cc1e1d165cc4bafe5",
    "0x388c818ca8b9251b393131c08a736a67ccb19297",
    "0x0b92619dabb5fb823451754f16c32773c6cf05d8",
    "0xdafea492d9c6733ae3d56b7ed1adb60692c98bc5",
    "0xe688b84b23f322a994a53dbf8e15fa82cdb71127",
    "0xd4e96ef8eee8678dbff4d535e033ed1a4f7605b7",
    "0x199d5ed7f45f4ee35960cf22eade2076e95b253f",
}


def sum_coinbase(call):
    total = 0
    if call.get("to", "").lower() in BUILDER_ADDRESSES:
        total += int(call.get("value", "0x0"), 16)
    for c in call.get("calls", []):
        total += sum_coinbase(c)
    return total


async def rpc(session, method, params):
    async with session.post(RPC_URL, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}) as r:
        return await r.json()


async def fetch_block_receipts(session, sem, block_hex, bot_txs):
    """Returns {tx_hash: gas_fee_wei} for the bot txs listed in this block's
    receipts, or None on an RPC error."""
    async with sem:
        try:
            d = await rpc(session, "eth_getBlockReceipts", [block_hex])
            receipts = d["result"]
            out = {}
            for r in receipts:
                tx = r.get("transactionHash", "").lower()
                if tx in bot_txs:
                    out[tx] = int(r["gasUsed"], 16) * int(r["effectiveGasPrice"], 16)
            return out
        except Exception:
            return None


async def fetch_trace(session, sem, tx_hash):
    """Returns (tx_hash, coinbase_payment_wei), with None on an RPC error."""
    async with sem:
        try:
            d = await rpc(session, "debug_traceTransaction",
                          [tx_hash, {"tracer": "callTracer",
                                     "tracerConfig": {"onlyTopCall": False}}])
            return tx_hash, sum_coinbase(d["result"])
        except Exception:
            return tx_hash, None


def collect_legs(con, members, exclude):
    """Return {tx_hash: block} for every leg of the population sandwiches and
    of the attempts by real_bots_only_private, with the block from `swaps`."""
    pop = population_sql(con, members, exclude)
    rows = con.execute(f"""
        WITH s AS ({pop}),
        legs AS (
            SELECT front_tx AS tx FROM s
            UNION
            SELECT UNNEST(front_tx_list) FROM s
            UNION
            SELECT back_tx FROM s
            UNION
            SELECT UNNEST(back_tx_list) FROM s
            UNION
            SELECT UNNEST(a.front_tx_list)
            FROM real_bot_attempts a JOIN real_bots_only_private rb ON rb.bot = a.bot
            UNION
            SELECT UNNEST(a.back_tx_list)
            FROM real_bot_attempts a JOIN real_bots_only_private rb ON rb.bot = a.bot
        )
        SELECT DISTINCT legs.tx, sw.block
        FROM legs JOIN swaps sw ON sw.tx_hash = legs.tx
    """).fetchall()
    return {tx.lower(): blk for tx, blk in rows}


async def main_async(args):
    global RPC_URL
    RPC_URL = args.rpc or RPC_URL
    if not RPC_URL:
        raise SystemExit("No RPC endpoint: set EVM_RPC_ETHEREUM or pass --rpc")
    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    code = await fetch_fees(con, args)
    con.close()
    if code:
        raise SystemExit(code)


async def fetch_fees(con, args):
    """Fetch and store the missing fees. Returns 0 when every selected tx has
    a row in tx_fees, 3 otherwise."""
    con.execute("""
        CREATE TABLE IF NOT EXISTS tx_fees (
            tx_hash              VARCHAR PRIMARY KEY,
            gas_fee_wei          HUGEINT,
            coinbase_payment_wei HUGEINT,
            block                UINTEGER
        )
    """)

    print("Collecting private-scope bot txs (sandwiches + attempts)...", flush=True)
    all_txs   = collect_legs(con, args.members, args.exclude)  # tx_hash -> block
    done_set  = {r[0] for r in con.execute("SELECT tx_hash FROM tx_fees").fetchall()}
    todo_txs  = {tx: blk for tx, blk in all_txs.items() if tx not in done_set}

    print(f"  total: {len(all_txs):,}  done: {len(done_set):,}  remaining: {len(todo_txs):,}", flush=True)

    if not todo_txs:
        print("All done.", flush=True)
        return 0

    # Group by block
    block_to_txs = defaultdict(set)
    for tx, blk in todo_txs.items():
        block_to_txs[blk].add(tx)

    blocks = sorted(block_to_txs.keys())
    print(f"  unique blocks: {len(blocks):,}", flush=True)

    sem = asyncio.Semaphore(args.concurrency)
    connector = aiohttp.TCPConnector(limit=args.concurrency + 8)
    gas_fees = {}   # tx_hash -> wei
    cb_fees  = {}   # tx_hash -> wei

    async with aiohttp.ClientSession(connector=connector) as session:
        # Phase 1: block receipts
        print("Phase 1: fetching block receipts...", flush=True)
        tasks = [fetch_block_receipts(session, sem, hex(b), block_to_txs[b]) for b in blocks]
        failed_blocks = 0
        for i, coro in enumerate(asyncio.as_completed(tasks)):
            result = await coro
            if result is None:
                failed_blocks += 1
            else:
                gas_fees.update(result)
            if (i + 1) % 1000 == 0 or i + 1 == len(blocks):
                print(f"  blocks done: {i+1:,}/{len(blocks):,}  gas fees collected: {len(gas_fees):,}", flush=True)
        print(f"  failed blocks: {failed_blocks:,}", flush=True)

        # Phase 2: traces for coinbase payments
        print("Phase 2: fetching traces for coinbase payments...", flush=True)
        tx_list = list(todo_txs.keys())
        tasks = [fetch_trace(session, sem, tx) for tx in tx_list]
        for i, coro in enumerate(asyncio.as_completed(tasks)):
            tx_hash, cb = await coro
            if cb is not None:
                cb_fees[tx_hash] = cb
            if (i + 1) % 5000 == 0 or i + 1 == len(tx_list):
                print(f"  traces done: {i+1:,}/{len(tx_list):,}", flush=True)

    # Insert
    print("Inserting...", flush=True)
    insert_rows = [(tx, gas_fees[tx], cb_fees[tx], blk) for tx, blk in todo_txs.items()
                   if tx in gas_fees and tx in cb_fees]
    errors = len(todo_txs) - len(insert_rows)

    if insert_rows:
        con.executemany("INSERT OR IGNORE INTO tx_fees VALUES (?,?,?,?)", insert_rows)
        con.commit()
    print(f"Done. inserted {len(insert_rows):,} rows, errors={errors:,}.", flush=True)

    stored = {r[0] for r in con.execute("SELECT tx_hash FROM tx_fees").fetchall()}
    missing = sum(1 for tx in all_txs if tx not in stored)
    if missing:
        print(f"{missing:,} selected txs have no fee in tx_fees. Run again to fetch them.",
              flush=True)
        return 3
    return 0


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", default=DB_PATH)
    p.add_argument("--rpc", default=None,
                   help="Ethereum JSON-RPC endpoint (default: $EVM_RPC_ETHEREUM)")
    p.add_argument("--concurrency", type=int, default=CONCURRENCY)
    add_arguments(p, "bot_entity_sandwiches_private")
    args = p.parse_args()
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
