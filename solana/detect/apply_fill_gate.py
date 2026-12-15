#!/usr/bin/env python3
"""Gate the raw Solana detections into the final `sandwiches` table.

Sell-back gate. Rebuilds sandwiches from sandwiches_raw:
    back_fill_ratio >= 0.99 OR eventual_fill >= 0.99
i.e. an attack is kept when the bot resold at least 99% of the front
position, within the pairing window or over a staged exit. Rows keep the
detector's is_profitable flag.

Inputs (tables read): sandwiches_raw (after enrich_eventual_fill.py).
Outputs: sandwiches, replaced.

Run enrich_eventual_fill.py over the same slot range first. NULL fill values
never satisfy the staged-exit branch. When staged rows exist but their fill
values are all NULL, the gate stops for inspection.

Usage:
    python apply_fill_gate.py --db swaps_solana.duckdb
"""
import argparse
from pathlib import Path
import time

import duckdb

# Study window used for the paper: 2023-07-01 .. 2026-06-30 UTC.
WINDOW_LO = 202_671_500
WINDOW_HI = 429_980_964


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default="swaps_solana.duckdb")
    ap.add_argument("--slot-lo", type=int, default=WINDOW_LO,
                    help="first front_slot to gate (default: study window)")
    ap.add_argument("--slot-hi", type=int, default=WINDOW_HI,
                    help="last front_slot to gate (default: study window)")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--memory-limit", default="30GB")
    args = ap.parse_args()
    lo_slot, hi_slot = args.slot_lo, args.slot_hi
    db = Path(args.db).resolve()
    if not db.is_file():
        ap.error(f"database does not exist: {db}")
    if lo_slot > hi_slot:
        ap.error("the first slot must be at or before the last slot")

    con = duckdb.connect(str(db), config={"TimeZone": "UTC"})
    con.execute(f"PRAGMA threads={args.threads}")
    con.execute(f"PRAGMA memory_limit='{args.memory_limit}'")
    con.execute("SET preserve_insertion_order=false")
    t0 = time.time()

    # --- precondition: the staged rows must carry eventual_fill, else the
    # OR-gate silently collapses into a plain 0.99 amount match.
    pre = con.execute(f"""
        SELECT COUNT(*) AS n,
               COUNT(eventual_fill) FILTER (WHERE back_fill_ratio < 0.99) AS has_ef,
               COUNT(*) FILTER (WHERE back_fill_ratio < 0.99) AS staged
        FROM sandwiches_raw
        WHERE front_slot BETWEEN {lo_slot} AND {hi_slot}
    """).fetchone()
    print(f"raw rows in window : {pre[0]:,}")
    print(f"  staged with eventual_fill: {pre[1]:,}")
    print(f"  staged (bfr<0.99) : {pre[2]:,}")
    if pre[2] > 0 and pre[1] == 0:
        raise SystemExit(
            f"ABORT: eventual_fill is NULL for all {pre[2]:,} staged rows. "
            "Run enrich_eventual_fill.py or verify its coverage over this window.")
    if pre[1] < pre[2]:
        # A staged front that opens no position keeps eventual_fill NULL and is
        # gated on back_fill_ratio alone; a large share here can also mean that
        # enrichment did not cover the window.
        print(f"  note: eventual_fill missing for {pre[2] - pre[1]:,} of {pre[2]:,} staged rows")

    n_all, n_prof = con.execute(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE is_profitable) FROM sandwiches_raw").fetchone()
    print(f"profit flag: {n_prof:,} of {n_all:,} raw rows profitable")

    con.execute(f"""
        CREATE OR REPLACE TABLE sandwiches AS
        SELECT * FROM sandwiches_raw
        WHERE front_slot BETWEEN {lo_slot} AND {hi_slot}
          AND (back_fill_ratio >= 0.99 OR eventual_fill >= 0.99)
    """)
    con.execute("CHECKPOINT")

    # --- report
    print(con.execute(f"""
        WITH r AS (
          SELECT back_fill_ratio, eventual_fill
          FROM sandwiches_raw
          WHERE front_slot BETWEEN {lo_slot} AND {hi_slot})
        SELECT COUNT(*) AS raw_rows,
               COUNT(*) FILTER (WHERE back_fill_ratio >= 0.99)
                   AS "bfr>=0.99",
               COUNT(*) FILTER (WHERE back_fill_ratio < 0.99
                                  AND eventual_fill >= 0.99)
                   AS "bfr<0.99, eventual_fill>=0.99",
               COUNT(*) FILTER (WHERE back_fill_ratio >= 0.99
                                   OR eventual_fill >= 0.99) AS gated,
               100.0 * COUNT(*) FILTER (WHERE back_fill_ratio >= 0.99
                                          OR eventual_fill >= 0.99)
                     / NULLIF(COUNT(*), 0) AS pass_pct
        FROM r
    """).fetchdf().to_string())

    n, lo, hi = con.execute(
        "SELECT COUNT(*), MIN(front_slot), MAX(front_slot) FROM sandwiches").fetchone()
    span = f", front_slot {lo:,}..{hi:,}" if n else ""
    print(f"\nsandwiches: {n:,} rows{span} ({time.time()-t0:,.0f}s)")
    con.close()


if __name__ == "__main__":
    main()
