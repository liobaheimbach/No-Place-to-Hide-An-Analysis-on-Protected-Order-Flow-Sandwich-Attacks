#!/usr/bin/env python3
"""
Reorged-block private-tx sandwich analysis (Ethereum).

Question: which txs sat in a REORGED (stale) block, were PRIVATE at the time
the stale block was built, were NOT part of a sandwich in the stale ordering,
but ended up INSIDE a sandwich (as a victim) once they landed on the canonical
chain?

Key subtlety: tx_visibility 'public' means "seen in the public mempool before
CANONICAL inclusion". A tx can be private at stale-block time and only get
broadcast publicly AFTER the reorg dropped it. So visibility-at-stale-time is
recomputed here from raw Mempool-Dumpster first-seen timestamps vs the stale
block timestamp, with hour_quality gating evidence-of-absence:

  public_at_stale   = first mempool sighting < stale block ts
  private_at_stale  = no sighting before stale ts AND stale hour is 'good'
  unknown_at_stale  = no sighting before stale ts AND stale hour not 'good'

Stale-ordering sandwich detection: stale blocks only give us tx hashes +
positions, not receipts. We proxy each tx's swap events with its CANONICAL
decode (same calldata; amounts may differ slightly under the different
ordering) and re-run the standard detector (run_detection.py with the
settings passed in stage_detect) on the stale ordering. Stale blocks are
grouped into fork-chains via parent-hash links and renumbered into an isolated
block space with >max_blocks_apart gaps between chains so the detector never
bridges unrelated forks.

Stages (--stage all runs them in order, and --stage summary prints the summary again):
  build      read the parquet, fork-chain grouping, stale swaps table
  detect     run run_detection.py on reorg_stale_swaps.duckdb (subprocess)
  firstseen  earliest mempool sighting per reorg tx hash (dumpster scan)
  classify   final per-tx classification table + summary

Outputs:
  reorg_analysis.duckdb     reorg_txs, stale_blocks, first_seen, reorg_tx_class
  reorg_stale_swaps.duckdb  swaps (stale ordering), sandwiches (stale detection)

Inputs (all paths are flags; defaults are relative to the current directory,
except --reorg-parquet, which defaults to the output of stage 03 in this tree):
  --reorg-parquet  per-transaction stale-block inventory
                   (03_parse_reorged_blocks.py -> data/reorged_block_transactions.parquet)
  --db             swaps_ethereum.duckdb (swaps, sandwiches, block_times, tx_visibility, real_bots)
  --bots           table of persistent bots in --db (column bot) for the summary's
                   bot-restricted counts; default real_bots
  --hour-csv       hour_quality.csv (../visibility/classify_hours.py)
  --dumpster-dir   Mempool-Dumpster mirror (mempool_dumpster/YYYY-MM/*.parquet)
  --work-dir       where reorg_analysis.duckdb and reorg_stale_swaps.duckdb are written

Usage:
    python analyze_reorg_private_sandwiches.py --stage all --db swaps_ethereum.duckdb
"""
import argparse
import glob
import os
import subprocess
import sys
import time

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
# Set from the command line in main(); see the docstring.
MAIN_DB = "swaps_ethereum.duckdb"
WORK_DIR = "."
ANALYSIS_DB = "reorg_analysis.duckdb"
STALE_DB = "reorg_stale_swaps.duckdb"
REORG_PARQUET = os.path.join(HERE, "data", "reorged_block_transactions.parquet")
HOUR_CSV = "hour_quality.csv"
DUMPSTER_DIR = "mempool_dumpster"
BOTS = "real_bots"
CHAIN_GAP = 100  # synthetic block gap between fork-chains (>> max_blocks_apart=5)


def same_db_path(left, right):
    if os.path.realpath(left) == os.path.realpath(right):
        return True
    if os.path.exists(left) and os.path.exists(right):
        return os.path.samefile(left, right)
    return False


def connect(db, read_only=False, threads=8, mem_gb=48):
    con = duckdb.connect(db, read_only=read_only)
    con.execute(f"SET threads={threads}")
    con.execute(f"SET memory_limit='{mem_gb}GB'")
    con.execute("SET TimeZone='UTC'")  # never trust session TZ for day/hour math
    con.execute(f"SET temp_directory='{os.path.join(WORK_DIR, 'duckdb_tmp_reorg')}'")
    return con


# ---------------------------------------------------------------------------
# Stage 1: build
# ---------------------------------------------------------------------------

def stage_build():
    t0 = time.time()
    if not os.path.exists(REORG_PARQUET):
        sys.exit(f"{REORG_PARQUET} not found. Run 03_parse_reorged_blocks.py to write it, "
                 "or pass its path with --reorg-parquet.")

    con = connect(ANALYSIS_DB)
    con.execute(f"ATTACH '{MAIN_DB}' AS main_db (READ_ONLY)")

    # Raw reorg tx rows, deduped. One row per (stale block hash, tx hash, index).
    con.execute("DROP TABLE IF EXISTS reorg_txs")
    con.execute(f"""
        CREATE TABLE reorg_txs AS
        SELECT DISTINCT
            LOWER(execution_block_hash)   AS block_hash,
            execution_block_number        AS block_number,
            LOWER(execution_parent_hash)  AS parent_hash,
            block_timestamp               AS stale_ts,
            transaction_index             AS tx_index,
            LOWER(transaction_hash)       AS tx_hash,
            payload_disposition           AS disposition
        FROM '{REORG_PARQUET}'
    """)
    n = con.execute("SELECT COUNT(*) FROM reorg_txs").fetchone()[0]
    print(f"reorg_txs: {n:,} rows  ({time.time()-t0:.0f}s)", flush=True)

    # Fork-chain grouping: link stale blocks whose parent is also a stale block.
    blocks = con.execute("""
        SELECT DISTINCT block_hash, block_number, parent_hash, stale_ts, disposition
        FROM reorg_txs
    """).fetchall()
    by_hash = {b[0]: b for b in blocks}
    chain_of = {}
    chains = []  # chain_id -> list of block_hashes

    def root_of(h):
        seen = set()
        while h in by_hash and by_hash[h][2] in by_hash and h not in seen:
            seen.add(h)
            h = by_hash[h][2]
        return h

    roots = {}
    for h in by_hash:
        r = root_of(h)
        if r not in roots:
            roots[r] = len(chains)
            chains.append([])
        chain_of[h] = roots[r]
        chains[roots[r]].append(h)

    # Synthetic numbering: chains ordered by root block number; block deltas
    # within a chain preserved so blocks_apart semantics survive.
    rows = []
    offset = 0
    order = sorted(range(len(chains)),
                   key=lambda c: min(by_hash[h][1] for h in chains[c]))
    for cid in order:
        hs = sorted(chains[cid], key=lambda h: by_hash[h][1])
        base = by_hash[hs[0]][1]
        span = by_hash[hs[-1]][1] - base
        for h in hs:
            b = by_hash[h]
            rows.append((h, b[1], b[2], b[3], b[4], cid, offset + (b[1] - base)))
        offset += span + CHAIN_GAP

    con.execute("DROP TABLE IF EXISTS stale_blocks")
    con.execute("""
        CREATE TABLE stale_blocks (
            block_hash VARCHAR, block_number UBIGINT, parent_hash VARCHAR,
            stale_ts UBIGINT, disposition VARCHAR, chain_id INTEGER, synth_block UINTEGER
        )
    """)
    con.executemany("INSERT INTO stale_blocks VALUES (?,?,?,?,?,?,?)", rows)
    nc = con.execute("SELECT COUNT(DISTINCT chain_id) FROM stale_blocks").fetchone()[0]
    multi = con.execute("""
        SELECT COUNT(*) FROM (SELECT chain_id FROM stale_blocks GROUP BY 1 HAVING COUNT(*) > 1)
    """).fetchone()[0]
    print(f"stale_blocks: {len(rows):,} blocks in {nc:,} fork-chains "
          f"({multi} multi-block)  ({time.time()-t0:.0f}s)", flush=True)

    # Stale-ordering swaps table for the detector, in its own DB (run_detection
    # expects a table literally named `swaps`). Canonical decode per tx hash,
    # stale block/tx_index for position. evt_index kept: it only tie-breaks
    # within a tx in ord_key, so canonical values are safe under re-ordering.
    if os.path.exists(STALE_DB):
        os.remove(STALE_DB)
    con.execute(f"ATTACH '{STALE_DB}' AS stale_db")
    con.execute("""
        CREATE TABLE stale_db.swaps AS
        SELECT
            sb.synth_block                 AS block,
            CAST(rt.tx_index AS UINTEGER)  AS tx_index,
            rt.tx_hash                     AS tx_hash,
            s.evt_index, s.pool, s.version, s.trader,
            s.token_in, s.token_out, s.amount_in, s.amount_out
        FROM reorg_txs rt
        JOIN stale_blocks sb ON sb.block_hash = rt.block_hash
        JOIN main_db.swaps s ON s.tx_hash = rt.tx_hash
    """)
    ns, nt, nb = con.execute("""
        SELECT COUNT(*), COUNT(DISTINCT tx_hash), COUNT(DISTINCT block) FROM stale_db.swaps
    """).fetchone()
    print(f"stale swaps: {ns:,} events / {nt:,} txs / {nb:,} stale blocks with swaps "
          f"({time.time()-t0:.0f}s)", flush=True)
    con.close()


# ---------------------------------------------------------------------------
# Stage 2: detect (subprocess with --max-blocks-apart 5, amount match 0.99 to
# 1.01 and the detector's default --chunk-blocks)
# ---------------------------------------------------------------------------

def stage_detect():
    cmd = [
        sys.executable, "-u", os.path.join(HERE, "..", "detect", "run_detection.py"),
        "--db", STALE_DB,
        "--max-blocks-apart", "5",
        "--amount-match-lo", "0.99", "--amount-match-hi", "1.01",
        "--memory-limit-gb", "32", "--threads", "8",
    ]
    print("running:", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


# ---------------------------------------------------------------------------
# Stage 3: firstseen (earliest mempool sighting per reorg tx hash)
# ---------------------------------------------------------------------------

def stage_firstseen(since_month):
    t0 = time.time()
    con = connect(ANALYSIS_DB, mem_gb=40)
    paths = sorted(glob.glob(os.path.join(DUMPSTER_DIR, "*/*.parquet")))
    paths = [p for p in paths
             if os.path.basename(os.path.dirname(p)) >= since_month]
    print(f"scanning {len(paths)} dumpster parquets (months >= {since_month})",
          flush=True)
    con.execute("DROP TABLE IF EXISTS _fs_raw")
    con.execute("CREATE TABLE _fs_raw (tx_hash VARCHAR, first_seen BIGINT)")
    con.execute("""
        CREATE OR REPLACE TABLE _hashes AS
        SELECT DISTINCT tx_hash FROM reorg_txs
    """)
    BATCH = 20
    for i in range(0, len(paths), BATCH):
        grp = paths[i:i + BATCH]
        plist = "[" + ",".join(f"'{p}'" for p in grp) + "]"
        con.execute(f"""
            INSERT INTO _fs_raw
            SELECT LOWER(m.hash), CAST(epoch(MIN(m.timestamp)) AS BIGINT)
            FROM read_parquet({plist}) m
            WHERE LOWER(m.hash) IN (SELECT tx_hash FROM _hashes)
            GROUP BY LOWER(m.hash)
        """)
        print(f"  {min(i+BATCH, len(paths))}/{len(paths)}  ({time.time()-t0:.0f}s)",
              flush=True)
    con.execute("DROP TABLE IF EXISTS first_seen")
    con.execute("""
        CREATE TABLE first_seen AS
        SELECT tx_hash, MIN(first_seen) AS first_seen_ts FROM _fs_raw GROUP BY 1
    """)
    con.execute("DROP TABLE _fs_raw")
    con.execute("DROP TABLE _hashes")
    n = con.execute("SELECT COUNT(*) FROM first_seen").fetchone()[0]
    print(f"first_seen: {n:,} of the reorg tx hashes ever seen in public mempool "
          f"({time.time()-t0:.0f}s)", flush=True)
    con.close()


# ---------------------------------------------------------------------------
# Stage 4: classify
# ---------------------------------------------------------------------------

def stage_classify():
    t0 = time.time()
    con = connect(ANALYSIS_DB)
    con.execute(f"ATTACH '{MAIN_DB}' AS main_db (READ_ONLY)")
    con.execute(f"ATTACH '{STALE_DB}' AS stale_db (READ_ONLY)")

    # Canonical sandwich roles (victim / leg), full sandwiches table.
    print("unnesting canonical sandwich roles...", flush=True)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _canon_victims AS
        SELECT DISTINCT LOWER(UNNEST(victim_txs)) AS tx_hash FROM main_db.sandwiches
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _canon_legs AS
        SELECT DISTINCT LOWER(tx) AS tx_hash FROM (
            SELECT UNNEST(front_tx_list) AS tx FROM main_db.sandwiches
            UNION ALL SELECT UNNEST(back_tx_list) FROM main_db.sandwiches
        )
    """)
    # Stale-ordering sandwich roles.
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _stale_victims AS
        SELECT DISTINCT LOWER(UNNEST(victim_txs)) AS tx_hash FROM stale_db.sandwiches
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _stale_legs AS
        SELECT DISTINCT LOWER(tx) AS tx_hash FROM (
            SELECT UNNEST(front_tx_list) AS tx FROM stale_db.sandwiches
            UNION ALL SELECT UNNEST(back_tx_list) FROM stale_db.sandwiches
        )
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _hourq AS
        SELECT CAST(day AS DATE) AS day, CAST(hour_utc AS INTEGER) AS hour_utc, status
        FROM read_csv_auto('{HOUR_CSV}')
    """)

    print("building reorg_tx_class...", flush=True)
    con.execute("DROP TABLE IF EXISTS reorg_tx_class")
    con.execute("""
        CREATE TABLE reorg_tx_class AS
        WITH per_tx AS (  -- one row per distinct reorged tx; earliest stale occurrence
            SELECT tx_hash,
                   MIN(stale_ts)                                    AS stale_ts,
                   ARG_MIN(block_number, stale_ts)                  AS stale_block_number,
                   ARG_MIN(block_hash, stale_ts)                    AS stale_block_hash,
                   COUNT(*)                                         AS n_stale_occurrences,
                   BOOL_OR(disposition = 'DISTINCT_STALE_EXECUTION_PAYLOAD') AS in_distinct_stale
            FROM reorg_txs GROUP BY tx_hash
        ),
        canon AS (        -- canonical landing, via swap decode (swap txs only)
            SELECT tx_hash, MIN(block) AS canonical_block
            FROM main_db.swaps
            WHERE tx_hash IN (SELECT tx_hash FROM per_tx)
            GROUP BY tx_hash
        )
        SELECT
            p.tx_hash,
            p.stale_block_number, p.stale_block_hash, p.stale_ts,
            p.n_stale_occurrences, p.in_distinct_stale,
            c.canonical_block,
            bt.ts                                          AS canonical_ts,
            fs.first_seen_ts,
            hq.status                                      AS stale_hour_status,
            tv.visibility                                  AS tx_visibility_label,
            (fs.first_seen_ts IS NOT NULL
             AND fs.first_seen_ts < p.stale_ts)            AS public_at_stale,
            CASE
                WHEN fs.first_seen_ts IS NOT NULL
                     AND fs.first_seen_ts < p.stale_ts     THEN 'public'
                WHEN hq.status = 'good'                    THEN 'private'
                ELSE 'unknown'
            END                                            AS vis_at_stale,
            (sv.tx_hash IS NOT NULL)                       AS stale_victim,
            (sl.tx_hash IS NOT NULL)                       AS stale_leg,
            (cv.tx_hash IS NOT NULL)                       AS canon_victim,
            (cl.tx_hash IS NOT NULL)                       AS canon_leg,
            (fs.first_seen_ts IS NOT NULL
             AND fs.first_seen_ts >= p.stale_ts
             AND bt.ts IS NOT NULL
             AND fs.first_seen_ts < bt.ts)                 AS went_public_after_reorg
        FROM per_tx p
        LEFT JOIN canon c              ON c.tx_hash = p.tx_hash
        LEFT JOIN main_db.block_times bt ON bt.block = c.canonical_block
        LEFT JOIN first_seen fs        ON fs.tx_hash = p.tx_hash
        LEFT JOIN _hourq hq
               ON hq.day = CAST(to_timestamp(p.stale_ts) AS DATE)
              AND hq.hour_utc = CAST(date_part('hour', to_timestamp(p.stale_ts)) AS INTEGER)
        LEFT JOIN main_db.tx_visibility tv ON tv.tx_hash = p.tx_hash
        LEFT JOIN _stale_victims sv    ON sv.tx_hash = p.tx_hash
        LEFT JOIN _stale_legs sl       ON sl.tx_hash = p.tx_hash
        LEFT JOIN _canon_victims cv    ON cv.tx_hash = p.tx_hash
        LEFT JOIN _canon_legs cl       ON cl.tx_hash = p.tx_hash
    """)
    n = con.execute("SELECT COUNT(*) FROM reorg_tx_class").fetchone()[0]
    print(f"reorg_tx_class: {n:,} distinct reorged txs  ({time.time()-t0:.0f}s)\n",
          flush=True)

    summarize(con)
    con.close()


def summarize(con):
    q = lambda sql: con.execute(sql).fetchone()[0]
    print("=" * 72)
    print("SUMMARY  (universe: distinct txs from DISTINCT_STALE_EXECUTION_PAYLOAD"
          " stale blocks)")
    print("=" * 72)
    base = "FROM reorg_tx_class WHERE in_distinct_stale"
    total = q(f"SELECT COUNT(*) {base}")
    swaps = q(f"SELECT COUNT(*) {base} AND canonical_block IS NOT NULL")
    print(f"reorged txs:                              {total:>10,}")
    print(f"  landed canonically as a swap:           {swaps:>10,}"
          f"   (sandwich analysis universe)")
    for vis in ("public", "private", "unknown"):
        c = q(f"SELECT COUNT(*) {base} AND canonical_block IS NOT NULL"
              f" AND vis_at_stale = '{vis}'")
        print(f"    vis at stale-block time = {vis:<8}    {c:>10,}")

    print()
    hl = (base + " AND canonical_block IS NOT NULL"
                 " AND vis_at_stale = 'private'"
                 " AND NOT stale_victim AND NOT stale_leg"
                 " AND canon_victim")
    n_hl = q(f"SELECT COUNT(*) {hl}")
    print(f"HEADLINE — private at stale time, NOT in a stale-ordering sandwich,")
    print(f"           victim in a canonical sandwich:  {n_hl:>8,}")
    n_leak = q(f"SELECT COUNT(*) {hl} AND went_public_after_reorg")
    print(f"    of which went PUBLIC between reorg and canonical inclusion:"
          f" {n_leak:,}")
    print(f"    of which stayed private throughout:"
          f" {n_hl - n_leak:,}")

    # The same set, restricted to victims of sandwiches by the persistent bots
    # in --bots, with the sandwiches and bots behind them.
    if not q("SELECT COUNT(*) FROM duckdb_databases() WHERE database_name = 'main_db'"):
        con.execute(f"ATTACH '{MAIN_DB}' AS main_db (READ_ONLY)")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _bot_victims AS
        SELECT DISTINCT front_tx, back_tx, pool, bot, LOWER(UNNEST(victim_txs)) AS victim_tx
        FROM main_db.sandwiches
        WHERE bot IN (SELECT bot FROM main_db.{BOTS})
    """)
    hl_bots = hl + " AND tx_hash IN (SELECT victim_tx FROM _bot_victims)"
    n_hl_bots = q(f"SELECT COUNT(*) {hl_bots}")
    n_leak_bots = q(f"SELECT COUNT(*) {hl_bots} AND went_public_after_reorg")
    n_sw_bots, n_bots = con.execute(f"""
        SELECT COUNT(DISTINCT (front_tx, back_tx, pool)), COUNT(DISTINCT bot)
        FROM _bot_victims WHERE victim_tx IN (SELECT tx_hash {hl_bots})
    """).fetchone()
    print()
    print(f"HEADLINE, sandwiches by bots in {BOTS} only:  {n_hl_bots:>8,}")
    print(f"    of which went PUBLIC between reorg and canonical inclusion:"
          f" {n_leak_bots:,}")
    print(f"    of which stayed private throughout:"
          f" {n_hl_bots - n_leak_bots:,}")
    print(f"    sandwiches with such a victim: {n_sw_bots:,}  bots: {n_bots:,}")

    print()
    print("cross-checks:")
    n_pv = q(f"SELECT COUNT(*) {base} AND canonical_block IS NOT NULL"
             f" AND vis_at_stale = 'private' AND canon_victim AND stale_victim")
    print(f"  private + canonical victim but ALREADY stale victim: {n_pv:,}")
    n_flip = q(f"SELECT COUNT(*) {base} AND canonical_block IS NOT NULL"
               f" AND tx_visibility_label = 'public' AND vis_at_stale = 'private'")
    print(f"  labeled 'public' in tx_visibility but private at stale time"
          f" (post-reorg broadcast): {n_flip:,}")


# ---------------------------------------------------------------------------

def main():
    global MAIN_DB, WORK_DIR, ANALYSIS_DB, STALE_DB, REORG_PARQUET
    global HOUR_CSV, DUMPSTER_DIR, BOTS
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--stage", default="all", choices=["all", "summary"],
                    help="all runs build, detect, firstseen and classify, and summary "
                         "prints the summary of a finished run")
    ap.add_argument("--since-month", default="2023-12",
                    help="earliest mempool_dumpster month dir to scan (default 2023-12; "
                         "reorg blocks start Jan 2024)")
    ap.add_argument("--db", default=MAIN_DB)
    ap.add_argument("--reorg-parquet", default=REORG_PARQUET)
    ap.add_argument("--hour-csv", default=HOUR_CSV)
    ap.add_argument("--dumpster-dir", default=DUMPSTER_DIR)
    ap.add_argument("--work-dir", default=WORK_DIR)
    ap.add_argument("--bots", default=BOTS,
                    help="table of persistent bots in --db for the summary (default real_bots)")
    args = ap.parse_args()

    MAIN_DB, HOUR_CSV, DUMPSTER_DIR, BOTS = args.db, args.hour_csv, args.dumpster_dir, args.bots
    REORG_PARQUET = args.reorg_parquet
    WORK_DIR = args.work_dir
    os.makedirs(WORK_DIR, exist_ok=True)
    ANALYSIS_DB = os.path.join(WORK_DIR, "reorg_analysis.duckdb")
    STALE_DB = os.path.join(WORK_DIR, "reorg_stale_swaps.duckdb")

    for left, right in ((MAIN_DB, ANALYSIS_DB), (MAIN_DB, STALE_DB), (ANALYSIS_DB, STALE_DB)):
        if same_db_path(left, right):
            ap.error("canonical, analysis, and stale-swap databases must be distinct files")

    if args.stage == "summary":
        con = connect(ANALYSIS_DB, read_only=True)
        summarize(con)
        return
    for fn, fn_args in ((stage_build, ()), (stage_detect, ()),
                        (stage_firstseen, (args.since_month,)), (stage_classify, ())):
        print(f"\n===== stage: {fn.__name__} =====", flush=True)
        fn(*fn_args)


if __name__ == "__main__":
    main()
