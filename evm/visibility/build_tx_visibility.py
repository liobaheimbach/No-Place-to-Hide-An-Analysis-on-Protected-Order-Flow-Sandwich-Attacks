#!/usr/bin/env python3
"""
Build tx_visibility(tx_hash, visibility, hour_status) for every distinct ETH swap tx.
Single table; each run replaces tx_visibility wholesale.

Requires (already built):
  - block_times(block, ts)         RPC block timestamps           (fetch_block_times_eth.py)
  - hour_quality.csv               per (day,hour) good/bad/...     (classify_hours.py)
  - mempool_dumpster/*/*.parquet   per-tx hash + mempool timestamp

Rules (priority):
  public   = mempool_ts < block_ts (seen before inclusion), where mempool_ts is the
             earliest sighting of the hash in any mempool_dumpster/ parquet,
             rounded to the nearest second,
             OR hash in public_mempool_sightings (optional table, read when it
             exists; it is meant to list transactions sighted before inclusion
             by a mempool collection outside the Dumpster archive, and every
             listed hash counts without a timestamp check).
  private  = not public AND hour_status='good'
  unknown  = not public AND hour_status in ('bad','no_parquet')
  NULL     = hour_status in ('not_yet','unknown_baseline') or block has no timestamp → unlabeled
hour_status comes from block_times.ts → UTC (day,hour) → hour_quality.

Usage: python build_tx_visibility.py
"""
import argparse
import glob
import time

import duckdb

DB = "swaps_ethereum.duckdb"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DB)
    ap.add_argument("--hour-csv", default="hour_quality.csv")
    ap.add_argument("--memory-limit-gb", type=float, default=45)
    ap.add_argument("--threads", type=int, default=6)
    args = ap.parse_args()

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    con.execute(f"PRAGMA threads={args.threads}")
    con.execute(f"PRAGMA memory_limit='{int(args.memory_limit_gb)}GB'")
    con.execute("PRAGMA temp_directory='duckdb_tmp'")
    con.execute("PRAGMA preserve_insertion_order=false")
    t0 = time.time()

    # pre-checks
    n_bt = con.execute("SELECT COUNT(*) FROM block_times").fetchone()[0]
    print(f"block_times rows: {n_bt:,}", flush=True)

    # 0. hour_quality → temp table keyed by (day, hour)
    con.execute("DROP TABLE IF EXISTS _hour_quality")
    con.execute(f"""
        CREATE TEMP TABLE _hour_quality AS
        SELECT CAST(day AS DATE) AS day, CAST(hour_utc AS INTEGER) AS hour_utc, status
        FROM read_csv_auto('{args.hour_csv}')
    """)

    # 1. per swap tx: its block, ts, derived (day,hour), and hour_status.
    #    Persisted (not TEMP) so it spills to disk and survives memory pressure.
    print("building per-swap hour_status...", flush=True)
    con.execute("DROP TABLE IF EXISTS _swap_hour")
    con.execute("""
        CREATE TABLE _swap_hour AS
        SELECT s.tx_hash,
               s.block,
               bt.ts AS block_ts,
               q.status AS hour_status
        FROM (SELECT DISTINCT tx_hash, block FROM swaps) s
        LEFT JOIN block_times bt ON bt.block = s.block
        LEFT JOIN _hour_quality q
          ON q.day = CAST(to_timestamp(bt.ts) AS DATE)
         AND q.hour_utc = CAST(date_part('hour', to_timestamp(bt.ts)) AS INTEGER)
    """)
    n = con.execute("SELECT COUNT(*) FROM _swap_hour").fetchone()[0]
    print(f"  swap txs: {n:,}  ({time.time()-t0:.0f}s)", flush=True)

    # 2a. earliest mempool sighting per hash, built INCREMENTALLY over parquet
    #     batches (a single read_parquet over all files exceeds memory). On-disk table.
    paths = sorted(glob.glob("mempool_dumpster/*/*.parquet"))
    print(f"building mempool-hash table from {len(paths)} parquets (batched)...", flush=True)
    con.execute("DROP TABLE IF EXISTS _mempool_raw")
    con.execute("CREATE TABLE _mempool_raw (h VARCHAR, mempool_ts BIGINT)")
    BATCH = 30
    for i in range(0, len(paths), BATCH):
        grp = paths[i:i + BATCH]
        plist = "[" + ",".join(f"'{p}'" for p in grp) + "]"
        con.execute(f"""
            INSERT INTO _mempool_raw
            SELECT LOWER(hash) AS h, CAST(epoch(MIN(timestamp)) AS BIGINT) AS mempool_ts
            FROM read_parquet({plist})
            GROUP BY LOWER(hash)
        """)
        print(f"    parquets {i+len(grp)}/{len(paths)}  ({time.time()-t0:.0f}s)", flush=True)
    # collapse to one min ts per hash
    con.execute("DROP TABLE IF EXISTS _mempool")
    con.execute("CREATE TABLE _mempool AS SELECT h, MIN(mempool_ts) AS mempool_ts FROM _mempool_raw GROUP BY h")
    con.execute("DROP TABLE _mempool_raw")
    nm = con.execute("SELECT COUNT(*) FROM _mempool").fetchone()[0]
    print(f"  mempool hashes: {nm:,}  ({time.time()-t0:.0f}s)", flush=True)

    # 2b. PUBLIC set: swap tx in mempool AND mempool_ts < block_ts (seen before inclusion).
    con.execute("DROP TABLE IF EXISTS _public")
    con.execute("""
        CREATE TABLE _public AS
        SELECT sh.tx_hash
        FROM _swap_hour sh
        JOIN _mempool m ON m.h = sh.tx_hash
        WHERE sh.block_ts IS NOT NULL AND m.mempool_ts < sh.block_ts
    """)
    con.execute("DROP TABLE _mempool")
    n_pub = con.execute("SELECT COUNT(*) FROM _public").fetchone()[0]
    print(f"  public (seen-before-block): {n_pub:,}  ({time.time()-t0:.0f}s)", flush=True)

    # 2c. Sightings from a mempool collection outside the Dumpster archive
    # (public_mempool_sightings, when that table exists). The table is meant to
    # list transactions sighted before their inclusion. Every tx_hash in it is
    # added to the public set without a timestamp or hour-quality check. This
    # script reads the table and leaves it unchanged.
    has_ext = con.execute(
        "SELECT COUNT(*) FROM information_schema.tables "
        "WHERE table_name='public_mempool_sightings'").fetchone()[0] > 0
    if has_ext:
        con.execute("""
            INSERT INTO _public
            SELECT s.tx_hash FROM public_mempool_sightings s
            WHERE s.tx_hash NOT IN (SELECT tx_hash FROM _public)
        """)
        n_ext = con.execute("SELECT COUNT(*) FROM _public").fetchone()[0] - n_pub
        print(f"  + external sightings: {n_ext:,}", flush=True)

    # 3. assemble final visibility + hour_status, rebuild tx_visibility
    print("assembling tx_visibility...", flush=True)
    con.execute("DROP TABLE IF EXISTS tx_visibility")
    con.execute("""
        CREATE TABLE tx_visibility AS
        SELECT sh.tx_hash,
               CASE
                   WHEN pub.tx_hash IS NOT NULL THEN 'public'
                   WHEN sh.hour_status = 'good' THEN 'private'
                   WHEN sh.hour_status IN ('bad','no_parquet') THEN 'unknown'
                   ELSE NULL                       -- not_yet / unknown_baseline / no block ts
               END AS visibility,
               sh.hour_status
        FROM _swap_hour sh
        LEFT JOIN _public pub ON pub.tx_hash = sh.tx_hash
    """)
    # no PRIMARY KEY: a PK build over hundreds of millions of rows is slow and
    # memory-hungry; tx_hash is already distinct (SELECT DISTINCT in _swap_hour)
    # and downstream only joins on it.
    con.execute("DROP TABLE IF EXISTS _swap_hour")
    con.execute("DROP TABLE IF EXISTS _public")

    dist = con.execute("""
        SELECT COALESCE(visibility,'(null)') AS v, COUNT(*) FROM tx_visibility GROUP BY 1 ORDER BY 2 DESC
    """).df()
    print("\ntx_visibility distribution:")
    print(dist.to_string(index=False))
    print(f"\nDONE ({time.time()-t0:.0f}s)", flush=True)
    con.close()


if __name__ == "__main__":
    main()
