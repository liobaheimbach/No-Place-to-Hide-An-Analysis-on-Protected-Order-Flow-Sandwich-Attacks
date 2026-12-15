#!/usr/bin/env python3
"""
Build day_blocks (UTC date -> first/last block) by binary search over block timestamps.

For each UTC day from --from-date to the date of the last swap block, binary-search
the chain for the first block with timestamp >= the day's start; a day ends one
block before the next day starts. Creates `day_blocks` if it does not exist and
rewrites its rows from --from-date onward; earlier rows are kept.

Inputs:  `swaps` table; an Ethereum JSON-RPC endpoint ($EVM_RPC_ETHEREUM).
Outputs: `day_blocks(d, block_lo, block_hi)` rows from --from-date onward.

Usage:
  python build_day_blocks.py                          # from the study start, 2023-07-01
  python build_day_blocks.py --from-date 2025-12-30   # rewrite from a later date
"""
import argparse
import datetime
import json
import os
import urllib.request

import duckdb

RPC = os.environ.get("EVM_RPC_ETHEREUM")
DB = "swaps_ethereum.duckdb"


def rpc_block_ts(blk):
    req = urllib.request.Request(
        RPC,
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber",
                         "params": [hex(blk), False]}).encode(),
        headers={"Content-Type": "application/json"})
    r = json.loads(urllib.request.urlopen(req, timeout=30).read())["result"]
    return int(r["timestamp"], 16)


def first_block_at_or_after(ts_target, lo, hi):
    """Smallest block in [lo,hi] whose timestamp >= ts_target (binary search)."""
    while lo < hi:
        mid = (lo + hi) // 2
        if rpc_block_ts(mid) < ts_target:
            lo = mid + 1
        else:
            hi = mid
    return lo


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-date", default="2023-07-01")
    ap.add_argument("--db", default=DB)
    args = ap.parse_args()

    if not RPC:
        raise SystemExit("No RPC endpoint: set EVM_RPC_ETHEREUM")

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    con.execute("CREATE TABLE IF NOT EXISTS day_blocks "
                "(d DATE PRIMARY KEY, block_lo UBIGINT, block_hi UBIGINT)")
    chain_lo = con.execute("SELECT MIN(block) FROM swaps").fetchone()[0]
    chain_hi = con.execute("SELECT MAX(block) FROM swaps").fetchone()[0]
    hi_ts = rpc_block_ts(chain_hi)
    last_full_day = datetime.datetime.fromtimestamp(hi_ts, datetime.timezone.utc).date()

    start = datetime.date.fromisoformat(args.from_date)
    print(f"chain blocks {chain_lo:,}..{chain_hi:,}  last block date={last_full_day}")
    print(f"building day_blocks from {start} to {last_full_day}")

    # boundaries: day_start_ts for each date d → first block; block_hi[d] = block_lo[d+1]-1
    d = start
    day_first = {}
    row = con.execute("SELECT block_lo FROM day_blocks WHERE d = ?", [start]).fetchone()
    search_lo = row[0] - 14400 if row else chain_lo  # ~2d cushion below a known start
    while d <= last_full_day + datetime.timedelta(days=1):
        day_start_ts = int(datetime.datetime(d.year, d.month, d.day,
                                              tzinfo=datetime.timezone.utc).timestamp())
        b = first_block_at_or_after(day_start_ts, max(search_lo, chain_lo), chain_hi)
        if rpc_block_ts(b) < day_start_ts:  # no swap-range block on this day yet
            b = chain_hi + 1
        day_first[d] = b
        search_lo = b
        d += datetime.timedelta(days=1)

    # replace the rows from `start` on (delete, then insert)
    con.execute("DELETE FROM day_blocks WHERE d >= ?", [start])
    rows = []
    days = sorted(day_first)
    for i, d in enumerate(days):
        if d > last_full_day:
            break
        lo = day_first[d]
        hi = (day_first[days[i + 1]] - 1) if i + 1 < len(days) else chain_hi
        rows.append((d, lo, hi))
    con.executemany("INSERT INTO day_blocks (d, block_lo, block_hi) VALUES (?, ?, ?)", rows)
    con.commit()
    print(f"rewrote {len(rows)} day_blocks rows ({rows[0][0]}..{rows[-1][0]})")
    con.close()


if __name__ == "__main__":
    main()
