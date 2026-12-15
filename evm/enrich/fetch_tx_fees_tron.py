#!/usr/bin/env python3
"""
Fetch fees (burned TRX) for the bot sandwich txs in swaps_tron.duckdb.

Transactions: every leg of the sandwiches in `bot_entity_sandwiches` (--members),
minus the attacks in --exclude, and the legs of failed `real_bot_attempts` by
`real_bots`.

TRON fee model differs fundamentally from EVM gas:
  - Transactions consume Energy (computation) and Bandwidth (size).
  - Each is covered by either STAKING TRX (no burn) or BURNING TRX (if no stake).
  - The EVM JSON-RPC shim's gasUsed*effectiveGasPrice is the *hypothetical*
    burn cost and OVERSTATES the real fee: staked-energy bots burn almost nothing.

True burned TRX comes from the NATIVE TRON HTTP API:
  POST <base>/wallet/gettransactioninfobyid  {"value": "<txid>"}
  -> receipt.energy_fee + receipt.net_fee  (both in SUN; 1 TRX = 1e6 sun)
  (top-level `fee` == energy_fee + net_fee, but is often None/absent,
   so we sum the two receipt fields with a 0 default instead.)

Stores results in tx_fees table (same schema as ETH/BASE for downstream use):
  tx_hash TEXT PK, gas_fee_wei HUGEINT, coinbase_payment_wei HUGEINT, block UINTEGER
  -- gas_fee_wei here = burned SUN (divide by 1e6 for TRX). coinbase always 0.

Idempotent: skips already-fetched hashes.

Usage:
  python fetch_tx_fees_tron.py --exclude mutual_attacks/excluded_attacks.parquet
  python fetch_tx_fees_tron.py --exclude mutual_attacks/excluded_attacks.parquet \
      --concurrency 16 --rpc <wallet-api-base>
"""
import argparse
import asyncio
import os
import sys

import aiohttp
import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "entities"))
from population import add_arguments, population_sql  # noqa: E402

# Native TRON wallet HTTP API root (NOT the JSON-RPC endpoint; for providers that
# expose both, this is the JSON-RPC base with the /jsonrpc suffix stripped).
RPC_BASE = os.environ.get("TRON_NATIVE_API")
DB_PATH  = "swaps_tron.duckdb"
BATCH    = 200
REPORT_N = 1000


async def fetch_one(session, base_url, tx_hash, sem):
    async with sem:
        try:
            # TRON txids are case-insensitive hex; the 0x prefix is tolerated.
            txid = tx_hash[2:] if tx_hash.startswith("0x") else tx_hash
            async with session.post(f"{base_url}/wallet/gettransactioninfobyid",
                                    json={"value": txid}) as resp:
                d = await resp.json()
            if not d:                      # empty {} → unknown tx, skip
                return tx_hash, None, None, None
            rc = d.get("receipt", {}) or {}
            burned_sun = (rc.get("energy_fee") or 0) + (rc.get("net_fee") or 0)
            block = d.get("blockNumber")
            return tx_hash, int(burned_sun), 0, (int(block) if block is not None else None)
        except Exception:
            return tx_hash, None, None, None


async def main_async(args):
    base_url = args.rpc or RPC_BASE
    if not base_url:
        raise SystemExit("No endpoint: set TRON_NATIVE_API or pass --rpc")
    base_url = base_url.rstrip("/")
    con = duckdb.connect(args.db or DB_PATH, config={"TimeZone": "UTC"})

    con.execute("""
        CREATE TABLE IF NOT EXISTS tx_fees (
            tx_hash              VARCHAR PRIMARY KEY,
            gas_fee_wei          HUGEINT,
            coinbase_payment_wei HUGEINT,
            block                UINTEGER
        )
    """)

    # Include FAILED-attempt legs (real_bot_attempts.profitable=FALSE) so net P&L
    # can subtract the TRX burned on failed sandwiches, mirroring the ETH model.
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
            tasks = [fetch_one(session, base_url, tx, sem) for tx in batch]
            results = await asyncio.gather(*tasks)

            insert_rows = []
            for tx_hash, burned, coinbase, block in results:
                if burned is None:
                    errors += 1
                else:
                    insert_rows.append((tx_hash, burned, coinbase, block))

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
                   help="Native wallet-API base URL (default: $TRON_NATIVE_API)")
    p.add_argument("--concurrency", type=int, default=16)
    add_arguments(p, "bot_entity_sandwiches")
    args = p.parse_args()
    asyncio.run(main_async(args))
