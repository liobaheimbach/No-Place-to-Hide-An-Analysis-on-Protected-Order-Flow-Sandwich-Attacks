#!/usr/bin/env python3
"""
Fetch gas fees for the bot sandwich txs in swaps_base.duckdb (BASE / OP-stack L2).

Transactions: every leg of the sandwiches in `bot_entity_sandwiches` (--members),
minus the attacks in --exclude, and the legs of failed `real_bot_attempts` by
`real_bots`.

BASE fee model differs from ETH mainnet:
  - L2 execution fee = gasUsed * effectiveGasPrice          (eth_getTransactionReceipt)
  - L1 data fee      = l1Fee field in the receipt           (cost of posting the tx to L1)
  Total on-chain fee = L2 execution fee + L1 data fee.

  There is NO competitive builder market on BASE (centralized sequencer), so there
  are no coinbase/builder payments — coinbase_payment_wei is always 0. We keep that
  column (set to 0) so the tx_fees schema matches the ETH one downstream.

Stores results in tx_fees table:
  tx_hash TEXT PK, gas_fee_wei HUGEINT, coinbase_payment_wei HUGEINT, block UINTEGER

  gas_fee_wei here = L2 execution fee + L1 data fee (both in wei).

Idempotent: skips already-fetched hashes.

Usage:
  python fetch_tx_fees_base.py --exclude mutual_attacks/excluded_attacks.parquet
  python fetch_tx_fees_base.py --exclude mutual_attacks/excluded_attacks.parquet \
      --concurrency 16 --rpc <url>
"""
import argparse
import asyncio
import os
import sys

import aiohttp
import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "entities"))
from population import add_arguments, population_sql  # noqa: E402

RPC_URL  = os.environ.get("EVM_RPC_BASE")
DB_PATH  = "swaps_base.duckdb"
BATCH    = 200   # concurrent RPC calls per flush
REPORT_N = 1000


async def rpc(session, rpc_url, method, params, idx=1):
    payload = {"jsonrpc": "2.0", "id": idx, "method": method, "params": params}
    async with session.post(rpc_url, json=payload) as resp:
        return await resp.json()


async def fetch_one(session, rpc_url, tx_hash, sem):
    async with sem:
        try:
            receipt = await rpc(session, rpc_url, "eth_getTransactionReceipt", [tx_hash])
            r = receipt.get("result")
            if not r:
                return tx_hash, None, None, None
            l2_fee = int(r["gasUsed"], 16) * int(r["effectiveGasPrice"], 16)
            # l1Fee absent on some early/edge txs → treat as 0
            l1_fee = int(r.get("l1Fee", "0x0") or "0x0", 16)
            gas_fee = l2_fee + l1_fee
            block   = int(r["blockNumber"], 16)
            return tx_hash, gas_fee, 0, block        # coinbase always 0 on BASE
        except Exception:
            return tx_hash, None, None, None


async def main_async(args):
    rpc_url = args.rpc or RPC_URL
    if not rpc_url:
        raise SystemExit("No RPC endpoint: set EVM_RPC_BASE or pass --rpc")
    con = duckdb.connect(args.db or DB_PATH, config={"TimeZone": "UTC"})

    con.execute("""
        CREATE TABLE IF NOT EXISTS tx_fees (
            tx_hash              VARCHAR PRIMARY KEY,
            gas_fee_wei          HUGEINT,
            coinbase_payment_wei HUGEINT,
            block                UINTEGER
        )
    """)

    # Collect all real-bot front/back txs (single + aggregated legs).
    # Includes the legs of FAILED attempts (real_bot_attempts.profitable=FALSE) so
    # net P&L can subtract the gas burned on failed sandwiches, the same way the
    # Ethereum model does. Without these, net would dock failed-attempt trade
    # losses but not their gas — too optimistic.
    if not con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name='real_bot_attempts'"
    ).fetchone()[0]:
        raise SystemExit("real_bot_attempts is missing. Run realbots/extract_real_bot_attempts.py "
                         "(stage 9) first.")
    attempts_union = """
            UNION
            SELECT UNNEST(front_tx_list) FROM real_bot_attempts a JOIN real_bots rb ON rb.bot = a.bot
              WHERE a.profitable = FALSE
            UNION
            SELECT UNNEST(back_tx_list)  FROM real_bot_attempts a JOIN real_bots rb ON rb.bot = a.bot
              WHERE a.profitable = FALSE
    """
    print("Collecting bot txs (incl. failed-attempt legs)...", flush=True)
    pop = population_sql(con, args.members, args.exclude)
    rows = con.execute(f"""
        WITH s AS ({pop})
        SELECT DISTINCT tx FROM (
            SELECT front_tx AS tx FROM s
            UNION
            SELECT UNNEST(front_tx_list) FROM s
            UNION
            SELECT back_tx  AS tx FROM s
            UNION
            SELECT UNNEST(back_tx_list) FROM s
            {attempts_union}
        )
    """).fetchall()
    all_txs = [r[0] for r in rows]
    print(f"  total unique txs: {len(all_txs):,}", flush=True)

    done = {r[0] for r in con.execute("SELECT tx_hash FROM tx_fees").fetchall()}
    todo = [t for t in all_txs if t not in done]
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
            tasks = [fetch_one(session, rpc_url, tx, sem) for tx in batch]
            results = await asyncio.gather(*tasks)

            insert_rows = []
            for tx_hash, gas_fee, coinbase, block in results:
                if gas_fee is None:
                    errors += 1
                else:
                    insert_rows.append((tx_hash, gas_fee, coinbase, block))

            if insert_rows:
                con.executemany(
                    "INSERT OR IGNORE INTO tx_fees VALUES (?, ?, ?, ?)", insert_rows)
                con.commit()

            fetched += len(insert_rows)
            if (i // BATCH) % (REPORT_N // BATCH + 1) == 0 or i + BATCH >= len(todo):
                pct = (i + len(batch)) / len(todo) * 100
                print(f"  {fetched:,} fetched  {errors:,} errors  {pct:.1f}%", flush=True)

    print(f"\nDone. fetched={fetched:,}  errors={errors:,}", flush=True)
    con.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--db", default=DB_PATH)
    p.add_argument("--rpc", default=None,
                   help="Base JSON-RPC endpoint (default: $EVM_RPC_BASE)")
    p.add_argument("--concurrency", type=int, default=16)
    add_arguments(p, "bot_entity_sandwiches")
    args = p.parse_args()
    asyncio.run(main_async(args))
