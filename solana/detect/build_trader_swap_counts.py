#!/usr/bin/env python3
"""Build `trader_swap_counts`, the per-trader total swap count.

`build_real_bots.py` divides a trader's sandwich legs by this count to get
`sandwich_density`, which saves rescanning the whole `swaps` table on every
rebuild. The table has to cover the same slot range as the sandwich table it is
divided into. The build stops when a bot of the sandwich table has no swap count
or has more sandwich legs than counted swaps.

Only traders that appear as `<sandwich_table>.bot_front` are counted.
build_real_bots inner-joins this table against the per-bot sandwich aggregate,
so other traders would be discarded anyway, and grouping every trader over the
full swaps table does not fit in memory.

Needs the DuckDB write lock.

Usage:
    python build_trader_swap_counts.py --sandwich-table sandwiches
"""
from pathlib import Path
import argparse
import shutil
import time

import duckdb

from run_detection_solana import exclusion_sql

MAIN = Path("swaps_solana.duckdb")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(MAIN))
    # Must match the table build_real_bots.py is run against, or the scoped
    # denominator will not cover every bot in the numerator.
    ap.add_argument("--sandwich-table", default="sandwiches")
    # Slot window for the denominator. density = sandwich legs / total swaps is
    # a share only when both sides count the SAME slot range, so this window
    # must match the one the sandwich table covers. Defaults to the study
    # window, 2023-07-01 .. 2026-06-30 UTC.
    ap.add_argument("--start-slot", type=int, default=202_671_500)
    ap.add_argument("--end-slot", type=int, default=429_980_964)
    # The default chunk size is chosen to keep each chunk's aggregate in memory.
    ap.add_argument("--chunk-slots", type=int, default=10_000_000)
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--memory-limit", default="40GB")
    ap.add_argument("--min-free-gb", type=float, default=300.0,
                    help="abort if the volume drops below this")
    args = ap.parse_args()

    db = Path(args.db).resolve()
    if not db.is_file():
        ap.error(f"database does not exist: {db}")
    if args.chunk_slots <= 0 or args.start_slot > args.end_slot:
        ap.error("use a positive chunk size and a start slot at or before the end slot")
    tmp = db.with_suffix(db.suffix + ".tmp")
    con = duckdb.connect(str(db), config={"TimeZone": "UTC"})
    con.execute(f"PRAGMA threads={args.threads}")
    con.execute(f"PRAGMA memory_limit='{args.memory_limit}'")
    con.execute("SET temp_directory = ?", [str(tmp)])

    have = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    if "trader_swap_counts" in have:
        existing = con.execute(
            "SELECT COUNT(*), SUM(total_swaps) FROM trader_swap_counts").fetchone()
        print(f"existing: {existing[0]:,} traders, {existing[1] or 0:,.0f} swaps")

    # Count swap rows for front signers. The bot aggregate inner-joins these
    # counts, so a missing signer would disappear from bot_stats.
    # Sum counts over disjoint slot chunks to bound memory while preserving
    # the full-window count for each signer.
    t0 = time.time()
    bots = con.execute(
        f"SELECT COUNT(DISTINCT bot_front) FROM {args.sandwich_table}").fetchone()[0]
    print(f"scoping to {bots:,} traders that appear as "
          f"{args.sandwich_table}.bot_front", flush=True)

    c_lo, c_hi = con.execute("SELECT MIN(slot), MAX(slot) FROM swaps").fetchone()
    if c_lo is None:
        raise SystemExit("ABORT: swaps has no slots")
    # The window selects fronts. Include swaps through the last selected back
    # slot so the density denominator covers the back legs in the numerator.
    mb = con.execute(f"SELECT MAX(back_slot) FROM {args.sandwich_table}").fetchone()[0]
    end_eff = max(args.end_slot, mb or 0)
    if end_eff > args.end_slot:
        print(f"  extending denominator end {args.end_slot:,} -> {end_eff:,} "
              f"to cover trailing back legs")
    lo, hi = max(c_lo, args.start_slot), min(c_hi, end_eff)
    if lo > hi:
        raise SystemExit("ABORT: the requested window does not overlap the swap slots")
    step = args.chunk_slots
    chunks = [(s, min(s + step - 1, hi)) for s in range(lo, hi + 1, step)]
    # The denominator must cover the same rows as the numerator. The pipeline
    # excludes the programs in EXCLUDED_PROGRAMS (Meteora DAMM v1), so their
    # swaps are dropped here as they are from the sandwich population.
    excl = f"AND {exclusion_sql('s.program')}"
    print(f"counting swaps per sandwich trader over slots {lo:,}..{hi:,} "
          f"(window-clamped from corpus {c_lo:,}..{c_hi:,}) "
          f"in {len(chunks)} chunks of {step:,} ...", flush=True)

    con.execute(f"""
        CREATE TEMP TABLE _tsc_bots AS
        SELECT DISTINCT bot_front AS bot FROM {args.sandwich_table}
    """)
    con.execute("""
        CREATE TEMP TABLE _tsc_partial (
            bot VARCHAR, n BIGINT)
    """)
    for i, (a, b) in enumerate(chunks, 1):
        con.execute(f"""
            INSERT INTO _tsc_partial
            SELECT s.trader, COUNT(*)::BIGINT
            FROM swaps s
            WHERE s.trader IS NOT NULL AND s.slot BETWEEN {a} AND {b}
              AND EXISTS (SELECT 1 FROM _tsc_bots t WHERE t.bot = s.trader)
              {excl}
            GROUP BY s.trader
        """)
        # Disk guard: an unchunked aggregation over the full swaps table can
        # spill hundreds of GB; stop while the DB is consistent rather
        # than hitting a hard ENOSPC mid-write.
        free_gb = shutil.disk_usage(db.parent).free / 2**30
        spill_gb = sum(f.stat().st_size for f in tmp.glob("*.tmp")) / 2**30
        if free_gb < args.min_free_gb:
            raise SystemExit(
                f"ABORT at chunk {i}/{len(chunks)}: only {free_gb:,.0f} GB free "
                f"({spill_gb:,.0f} GB of DuckDB spill). Existing counts kept. "
                f"Lower --chunk-slots and re-run.")
        if i % 5 == 0 or i == len(chunks):
            print(f"  chunk {i}/{len(chunks)}  slots {a:,}..{b:,}  "
                  f"{time.time() - t0:,.0f}s  spill={spill_gb:,.0f}GB  "
                  f"free={free_gb:,.0f}GB", flush=True)

    con.execute("""
        CREATE TEMP TABLE _tsc_result AS
        SELECT bot, SUM(n)::BIGINT AS total_swaps
        FROM _tsc_partial GROUP BY bot
    """)
    con.execute("DROP TABLE _tsc_partial")
    con.execute("DROP TABLE _tsc_bots")
    print(f"  {time.time() - t0:,.1f}s", flush=True)

    n, tot = con.execute(
        "SELECT COUNT(*), COALESCE(SUM(total_swaps), 0) FROM _tsc_result").fetchone()
    print(f"  traders          : {n:,}")
    print(f"  swaps counted    : {tot:,}")

    # CHUNKING. The chunks tile [lo, hi] contiguously and without overlap by
    # construction. The properties below are asserted with cheap queries
    # against the result table. Recounting the same rows in one unchunked
    # query would need the semi-join that spills hundreds of GB.

    # COVERAGE. Every sandwich bot must get a denominator, or the inner join in
    # build_real_bots drops it. A bot is missing when it has no `swaps.trader`
    # row in the counted slot range.
    missing = con.execute(f"""
        SELECT COUNT(*) FROM (
            SELECT DISTINCT bot_front FROM {args.sandwich_table}
            EXCEPT SELECT bot FROM _tsc_result)""").fetchone()[0]
    print(f"  sandwich bots w/o swap count: {missing:,}")
    if missing:
        raise SystemExit(
            f"ABORT: {missing:,} bots of {args.sandwich_table}.bot_front have no "
            f"swap row in slots {lo:,}..{hi:,}. Rerun with --start-slot and "
            f"--end-slot set to the front-slot range of {args.sandwich_table}.")

    # Density cannot exceed one. Count distinct front and back leg
    # transactions for their respective signers, as in the bot aggregate.
    over = con.execute(f"""
        WITH legs AS (
            SELECT bot, COUNT(DISTINCT sw_tx) AS n FROM (
                SELECT bot_front AS bot, UNNEST(front_txs) AS sw_tx
                  FROM {args.sandwich_table}
                UNION
                SELECT bot_back  AS bot, UNNEST(back_txs) AS sw_tx
                  FROM {args.sandwich_table}
            ) GROUP BY bot)
        SELECT COUNT(*) FROM legs l JOIN _tsc_result t USING (bot)
        WHERE l.n > t.total_swaps""").fetchone()[0]
    print(f"  bots with legs > total_swaps: {over:,}  (must be 0)")
    if over:
        raise SystemExit(
            f"ABORT: {over:,} bots have more sandwich legs in {args.sandwich_table} "
            f"than swap rows in slots {lo:,}..{hi:,}, so density would exceed 1. "
            f"Rerun with --start-slot and --end-slot set to the front-slot range "
            f"of {args.sandwich_table}.")
    con.execute("CREATE OR REPLACE TABLE trader_swap_counts AS FROM _tsc_result")
    print("  every sandwich bot has a count and no more legs than swaps; wrote trader_swap_counts")
    con.close()


if __name__ == "__main__":
    main()
