#!/usr/bin/env python3
"""Record the account that signed every swap transaction.

The density of a sender or pair bot divides its sandwich legs by all swaps its
accounts signed. Swap events do not name the signer, so this looks up tx.from
of every distinct transaction in the swaps table and writes
swap_tx_senders(tx_hash, from_addr), one row per transaction. It works through
block slices and commits each slice once all of its transactions are resolved;
rerun to resume. Transactions already in the table are skipped, so a rerun with
another --slice-blocks adds no duplicate rows.

The lookups and endpoints are those of ../ingest/fetch_victim_to_addresses.py
(EVM_RPC_<CHAIN> or TRON_NATIVE_API, or --rpc).
"""
import argparse
import asyncio
import os
import sys

import aiohttp
import duckdb
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ingest"))
from fetch_victim_to_addresses import endpoint_for, fetch_batch, fetch_tron_one  # noqa: E402


async def lookup(session, url, hashes, a, sem):
    if a.chain == "tron":
        parts = await asyncio.gather(*(fetch_tron_one(session, url, h, sem) for h in hashes))
    else:
        parts = await asyncio.gather(*(fetch_batch(session, url, hashes[i:i + a.batch], sem)
                                       for i in range(0, len(hashes), a.batch)))
    return {row[0]: row[6] for rows, _ in parts for row in rows if row[6]}


async def run(a):
    con = duckdb.connect(a.db, config={"TimeZone": "UTC"})
    con.execute("CREATE TABLE IF NOT EXISTS swap_tx_senders (tx_hash VARCHAR, from_addr VARCHAR)")
    con.execute("CREATE TABLE IF NOT EXISTS swap_tx_senders_done (first_block BIGINT)")
    lo, hi = con.execute(f"SELECT MIN(block), MAX(block) FROM {a.swaps}").fetchone()
    done = {r[0] for r in con.execute("SELECT first_block FROM swap_tx_senders_done").fetchall()}
    url = endpoint_for(a.chain, a.rpc).rstrip("/")
    sem = asyncio.Semaphore(a.concurrency)
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=a.concurrency + 8),
                                     timeout=aiohttp.ClientTimeout(total=300)) as session:
        for first in range(lo, hi + 1, a.slice_blocks):
            if first in done:
                continue
            last = min(first + a.slice_blocks - 1, hi)
            todo = [r[0] for r in con.execute(
                f"""SELECT DISTINCT tx_hash FROM {a.swaps} w WHERE block BETWEEN ? AND ?
                    AND NOT EXISTS (SELECT 1 FROM swap_tx_senders x
                                    WHERE x.tx_hash = w.tx_hash)""",
                [first, last]).fetchall()]
            found = {}
            for _ in range(a.retries):
                missing = [h for h in todo if h not in found]
                if not missing:
                    break
                found.update(await lookup(session, url, missing, a, sem))
            if len(found) < len(todo):
                raise SystemExit(f"blocks {first}-{last}: {len(todo) - len(found)} "
                                 "transactions unresolved; rerun to resume")
            df = pd.DataFrame(list(found.items()), columns=["tx_hash", "from_addr"])
            con.execute("BEGIN")
            con.execute("""INSERT INTO swap_tx_senders SELECT * FROM df d
                           WHERE NOT EXISTS (SELECT 1 FROM swap_tx_senders x
                                             WHERE x.tx_hash = d.tx_hash)""")
            con.execute("INSERT INTO swap_tx_senders_done VALUES (?)", [first])
            con.execute("COMMIT")
            print(f"blocks {first}-{last}: {len(df):,} transactions", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--chain", required=True,
                    choices=["ethereum", "base", "arbitrum", "monad", "tron"])
    ap.add_argument("--db", required=True)
    ap.add_argument("--swaps", default="swaps", help="swaps of the study window")
    ap.add_argument("--rpc")
    ap.add_argument("--slice-blocks", type=int, default=20_000)
    ap.add_argument("--batch", type=int, default=200, help="lookups per JSON-RPC request")
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--retries", type=int, default=5)
    asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    main()
