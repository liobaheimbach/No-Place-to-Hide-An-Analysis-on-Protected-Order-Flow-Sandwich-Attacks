#!/usr/bin/env python3
"""
Run sandwich detection on a large EVM swaps DuckDB, in chunked block ranges.

The output table has its own coverage ledger. Reuse it with the same input
and detector settings. Each transaction commits its output and coverage together.

Idempotency: the sandwiches table has a UNIQUE index on (front_tx, back_tx, pool);
inserts use INSERT OR IGNORE so re-running a chunk never creates duplicates.

Adaptive chunking: --target-swaps-per-chunk builds a per-block swap-count table
once and picks chunk boundaries so each chunk has roughly the same number of swaps.
Useful for Base where swap density varies by 100x across blocks.

Usage:
    python -u run_detection.py --db swaps_base.duckdb --memory-limit-gb 32 --threads 4
    python -u run_detection.py --db swaps_arbitrum.duckdb --memory-limit-gb 32 --threads 4
    python -u run_detection.py --db swaps_base.duckdb --target-swaps-per-chunk 5000000
    python -u run_detection.py --db swaps_base.duckdb --profile-dir profiles/base
"""

import argparse
import os
import re
import time
from collections import deque
from typing import Optional

import duckdb


# ---------------------------------------------------------------------------
# Schema helpers
# ---------------------------------------------------------------------------

def _relation_type(con, name: str):
    # Match DuckDB's ASCII case-insensitive lookup in the default schema.
    row = con.execute("""
        SELECT table_type
        FROM information_schema.tables
        WHERE (table_catalog = 'temp' OR
               (table_catalog = current_database() AND table_schema = current_schema()))
          AND translate(table_name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') =
              translate(?, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')
        ORDER BY table_catalog = 'temp' DESC
        LIMIT 1
    """, [name]).fetchone()
    return row[0] if row else None


def has_table(con, name: str) -> bool:
    return _relation_type(con, name) in ("BASE TABLE", "LOCAL TEMPORARY")


# ---------------------------------------------------------------------------
# Output-specific coverage ledger
# ---------------------------------------------------------------------------

def init_runs_table(con, runs_table="detection_runs"):
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {runs_table} (
            label        VARCHAR,
            start_block  UBIGINT NOT NULL,
            end_block    UBIGINT NOT NULL,
            n_added      UBIGINT,
            duration_s   DOUBLE,
            run_at       TIMESTAMP DEFAULT now()
        )
    """)
    # Index for fast coverage lookups
    con.execute(f"""
        CREATE INDEX IF NOT EXISTS idx_{runs_table}_range
        ON {runs_table}(start_block, end_block)
    """)


def is_covered(con, lo: int, hi: int, runs_table="detection_runs") -> bool:
    """Return whether the output ledger fully covers [lo, hi].

    Uses a greedy interval-cover check: sort completed intervals by start,
    advance a 'frontier' pointer.  O(n) scan over the ledger rows.
    """
    rows = con.execute(f"""
        SELECT start_block, end_block
        FROM {runs_table}
        WHERE start_block <= ? AND end_block >= ?
        ORDER BY start_block
    """, [hi, lo]).fetchall()

    frontier = lo
    for s, e in rows:
        if s > frontier:
            break           # gap found
        if e >= frontier:
            frontier = e + 1
        if frontier > hi:
            return True
    return frontier > hi


def _coverage_gaps(con, lo: int, hi: int, runs_table="detection_runs"):
    """Return the parts of [lo, hi] missing from the output ledger."""
    rows = con.execute(f"""
        SELECT start_block, end_block
        FROM {runs_table}
        WHERE start_block <= ? AND end_block >= ?
        ORDER BY start_block
    """, [hi, lo]).fetchall()
    gaps = []
    frontier = lo
    for s, e in rows:
        if s > frontier:
            gaps.append([frontier, min(s - 1, hi)])
        if e + 1 > frontier:
            frontier = e + 1
        if frontier > hi:
            break
    if frontier <= hi:
        gaps.append([frontier, hi])
    return gaps


# ---------------------------------------------------------------------------
# Output table — idempotent via UNIQUE index + INSERT OR IGNORE
# ---------------------------------------------------------------------------

def init_output(con, output_table: str, swaps_table: str):
    if not has_table(con, output_table):
        print(f"  creating output table '{output_table}'...", flush=True)
        sql = _build_detect_sql_runs(swaps_table, -1, -1,
                                 max_blocks_apart=1,
                                 amount_match_lo=1.0, amount_match_hi=1.0,
                                 victim_count=1)
        con.execute(f"CREATE TABLE {output_table} AS {sql}")


def ensure_dedup_index(con, output_table: str):
    """Add the unique index on (front_tx, back_tx, pool) before any insert."""
    con.execute(f"""
        CREATE UNIQUE INDEX IF NOT EXISTS idx_{output_table}_dedup
        ON {output_table}(front_tx, back_tx, pool)
    """)


# ---------------------------------------------------------------------------
# Adaptive chunking
# ---------------------------------------------------------------------------

def build_block_counts(con, swaps_table: str) -> str:
    """Build (or reuse) a _block_swap_counts table with one row per block.

    Returns the table name.  Building it once costs ~1 full table scan but
    lets adaptive chunking avoid repeated scans.
    """
    tbl = "_block_swap_counts"
    if has_table(con, tbl):
        print(f"  reusing existing {tbl}", flush=True)
        return tbl
    print(f"  building {tbl} (one-time full scan)...", flush=True)
    t0 = time.time()
    con.execute(f"""
        CREATE TABLE {tbl} AS
        SELECT block, COUNT(*) AS n_swaps
        FROM {swaps_table}
        GROUP BY block
        ORDER BY block
    """)
    rows = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
    print(f"  {tbl}: {rows:,} blocks in {time.time()-t0:.1f}s", flush=True)
    return tbl


def adaptive_chunks(con, swaps_table: str, sb: int, eb: int,
                    target_swaps: int) -> list:
    """Return list of (lo, hi) tuples with ~target_swaps swaps each."""
    tbl = build_block_counts(con, swaps_table)
    rows = con.execute(f"""
        SELECT block, n_swaps
        FROM {tbl}
        WHERE block >= ? AND block <= ?
        ORDER BY block
    """, [sb, eb]).fetchall()

    if not rows:
        return [(sb, eb)]

    chunks = []
    chunk_start = rows[0][0]
    running = 0
    last_block = rows[0][0]
    for block, n in rows:
        running += n
        last_block = block
        if running >= target_swaps:
            chunks.append((chunk_start, block))
            chunk_start = block + 1
            running = 0

    # Flush remainder
    if not chunks or chunks[-1][1] < eb:
        end = max(last_block, eb)
        if chunks and chunk_start > chunks[-1][1]:
            chunks.append((chunk_start, end))
        elif not chunks:
            chunks.append((sb, end))

    return chunks


# ---------------------------------------------------------------------------
# Core detection SQL
# ---------------------------------------------------------------------------

def _build_detect_sql_runs(swaps_table: str, start_block: int, end_block: int,
                           max_blocks_apart: int, amount_match_lo: float,
                           amount_match_hi: float, victim_count: int,
                           front_end: Optional[int] = None,
                           front_start: Optional[int] = None,
                           leg_front_lo: Optional[int] = None,
                           leg_front_hi: Optional[int] = None) -> str:
    """Run-length encoding algorithm.

    Chunk boundary handling (BOTH edges): `start_block`..`end_block` is the SCAN range
    (caller passes owned_start - MBA .. owned_end + MBA). `front_start`..`front_end` is the
    OWNED front window — only fronts in [front_start, front_end] are emitted, so each front
    is claimed by exactly one chunk (no gaps, no double-emit). The LEFT overlap
    (start_block below front_start) gives run-detection the context to see a same-direction
    run that began before the chunk, so an in-chunk leg isn't mis-treated as a new run
    start; the RIGHT overlap lets a front near the owned end pair with a back in the next
    chunk. front_start/front_end default to start_block/end_block (single non-chunked call).

    Steps:
    1. Annotate each bot swap with canonical token pair + direction side.
    2. Detect run boundaries via LAG (direction flip or block gap).
    3. Aggregate each run in one GROUP BY — no self-joins.
    4. Pair adjacent runs with LEAD — one window pass.
    5. Filter on amount match (profit is a flag, not a gate).
    6. Join victims once.

    Runs come from window functions over bot_swaps, and fronts pair with backs
    in a single adjacent-run join.
    """
    if front_end is None:
        front_end = end_block
    if front_start is None:
        front_start = start_block
    # leg-context front window (±MBA around owned) — feeds leg_txs for the one-role guard.
    # Defaults to the owned window (single non-chunked call has no neighbours to consider).
    if leg_front_lo is None:
        leg_front_lo = front_start
    if leg_front_hi is None:
        leg_front_hi = front_end

    # Prefilter: only keep (trader, pool, token0, token1) groups that have
    # BOTH sides present within max_blocks_apart of each other — far tighter
    # than "both directions anywhere in the chunk".
    return f"""
    WITH
    -- Narrow materialization: only needed columns + precomputed ord_key/side.
    window_swaps AS (
        SELECT
            CAST(block     AS BIGINT) AS block,
            CAST(tx_index  AS BIGINT) AS tx_index,
            CAST(evt_index AS BIGINT) AS evt_index,
            tx_hash, trader, pool, version,
            token_in, token_out, amount_in, amount_out,
            LEAST(token_in, token_out)    AS token0,
            GREATEST(token_in, token_out) AS token1,
            -- side=TRUE means token_in=token0 (the "buy" direction for token1)
            (token_in = LEAST(token_in, token_out)) AS side,
            -- Global chain-order rank: a row number over (block, tx_index,
            -- evt_index) — block dominates, then tx position; log index only
            -- tiebreaks within a tx. ROW_NUMBER (not an arithmetic pack) so it
            -- fits BIGINT on every chain, and a corrupt evt_index can only
            -- reorder events within its own tx, never across txs. Computed once
            -- so every downstream ord_key comparison uses the same rank.
            ROW_NUMBER() OVER (ORDER BY block, tx_index, evt_index) AS ord_key
        FROM {swaps_table}
        WHERE block >= {start_block} AND block <= {end_block}
    ),
    -- ROUND-TRIP txs: a (tx_hash, pool) whose swap events on the pool span BOTH
    -- directions (a buy AND a sell in one tx). Such a tx is not a valid single-
    -- direction leg, so any sandwich whose front OR back leg list contains it is
    -- dropped (explicit disqualify guard in sandwich_candidates below).
    roundtrip_txs AS (
        SELECT tx_hash, pool
        FROM window_swaps
        GROUP BY tx_hash, pool
        HAVING COUNT(DISTINCT (token_in, token_out)) > 1
    ),
    -- Bot candidates: traders that appear on both sides of the same pool+pair
    -- AND have a side flip within max_blocks_apart (tight prefilter).
    bot_pool_directions AS (
        SELECT trader, pool, token0, token1, side, MIN(block) AS first_block, MAX(block) AS last_block
        FROM window_swaps
        GROUP BY trader, pool, token0, token1, side
    ),
    bot_candidates AS (
        SELECT DISTINCT a.trader, a.pool, a.token0, a.token1
        FROM bot_pool_directions a
        JOIN bot_pool_directions b
          ON  b.trader = a.trader AND b.pool = a.pool
          AND b.token0 = a.token0 AND b.token1 = a.token1
          AND b.side  != a.side
          -- At least one flip within max_blocks_apart
          AND b.first_block <= a.last_block + {max_blocks_apart}
          AND a.first_block <= b.last_block + {max_blocks_apart}
    ),
    -- Bot swaps filtered to candidates only
    bot_swaps AS (
        SELECT s.block, s.tx_index, s.evt_index,
               s.tx_hash, s.trader AS bot, s.pool, s.version,
               s.token_in, s.token_out, s.amount_in, s.amount_out,
               s.token0, s.token1, s.side, s.ord_key
        FROM bot_candidates bc
        JOIN window_swaps s
          ON s.trader = bc.trader AND s.pool = bc.pool
          AND s.token0 = bc.token0 AND s.token1 = bc.token1
    ),
    -- Detect run boundaries: a new run starts when side flips or block gap exceeds max_blocks_apart
    bot_swaps_with_run_boundary AS (
        SELECT *,
               LAG(side)  OVER w AS prev_side,
               LAG(block) OVER w AS prev_block,
               CASE
                   WHEN LAG(side)  OVER w IS NULL                             THEN 1
                   WHEN LAG(side)  OVER w != side                             THEN 1
                   WHEN LAG(block) OVER w < block - {max_blocks_apart}        THEN 1
                   ELSE 0
               END AS is_run_start
        FROM bot_swaps
        WINDOW w AS (PARTITION BY bot, pool, token0, token1 ORDER BY ord_key)
    ),
    -- Assign run IDs via cumulative sum of is_run_start
    bot_swaps_with_run_id AS (
        SELECT *,
               SUM(is_run_start) OVER (
                   PARTITION BY bot, pool, token0, token1
                   ORDER BY ord_key
                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
               ) AS run_id
        FROM bot_swaps_with_run_boundary
    ),
    -- PER-TX COLLAPSE: a leg tx that emits MULTIPLE same-direction swap events
    -- on the pool (a split front or back) must be listed ONCE per tx, not once
    -- per event. Collapse events -> tx here, keeping MIN(ord_key) as the tx's
    -- anchor position, a per-tx SUM of amounts (the true directional token
    -- flow), and the event count. Collapsing first, then LIST(tx_hash ORDER BY
    -- tx_ord_key) in `runs`, keeps first_tx == tx_list[1] and len(list) == n_legs.
    run_tx AS (
        SELECT
            bot, pool, token0, token1, side, run_id, tx_hash,
            MIN(ord_key)     AS tx_ord_key,
            ARG_MIN(block,     ord_key) AS tx_block,
            ARG_MIN(tx_index,  ord_key) AS tx_txidx,
            ARG_MIN(evt_index, ord_key) AS tx_evt,
            ARG_MIN(version,   ord_key) AS tx_version,
            SUM(amount_in)   AS tx_amount_in,
            SUM(amount_out)  AS tx_amount_out,
            COUNT(*)         AS tx_n_events
        FROM bot_swaps_with_run_id
        GROUP BY bot, pool, token0, token1, side, run_id, tx_hash
    ),
    -- Aggregate each run: one row per (bot, pool, token0, token1, run_id), aggregated over
    -- run_tx (per-tx), so n_legs = DISTINCT tx count and tx_list has each tx at most once, while
    -- total_amount_* remains the SUM over EVENTS (per-tx sums summed = event sum), and n_events
    -- counts underlying swap EVENTS (drives the split_leg flag).
    -- NOTE: the back run's tail fields here (last_*, total_*, n_legs, tx_list) span the WHOLE
    -- run. They are RE-AGGREGATED per front in `capped_back` below to enforce the per-back-leg
    -- block cap (block <= front_block + MBA); the whole-run values are used only for the front
    -- run and for pairing (LEAD) — never emitted for the back.
    runs AS (
        SELECT
            bot, pool, token0, token1, side, run_id,
            -- Front of run (by tx anchor position)
            ARG_MIN(tx_hash,   tx_ord_key) AS first_tx,
            ARG_MIN(tx_block,  tx_ord_key) AS first_block,
            ARG_MIN(tx_txidx,  tx_ord_key) AS first_txidx,
            ARG_MIN(tx_evt,    tx_ord_key) AS first_evt,
            MIN(tx_ord_key)                AS first_ord_key,
            -- Back of run
            ARG_MAX(tx_hash,   tx_ord_key) AS last_tx,
            ARG_MAX(tx_block,  tx_ord_key) AS last_block,
            ARG_MAX(tx_txidx,  tx_ord_key) AS last_txidx,
            ARG_MAX(tx_evt,    tx_ord_key) AS last_evt,
            MAX(tx_ord_key)                AS last_ord_key,
            -- Aggregates: amount SUM over EVENTS (sum of per-tx sums); leg count = DISTINCT txs;
            -- event count drives split_leg.
            SUM(tx_amount_in)              AS total_amount_in,
            SUM(tx_amount_out)             AS total_amount_out,
            COUNT(*)                       AS n_legs,
            SUM(tx_n_events)               AS n_events,
            LIST(tx_hash ORDER BY tx_ord_key) AS tx_list,
            -- version from first tx
            ARG_MIN(tx_version, tx_ord_key) AS version
        FROM run_tx
        GROUP BY bot, pool, token0, token1, side, run_id
    ),
    -- Pair each run with the immediately following run on the same (bot,pool,token0,token1)
    -- using LEAD — O(n) window pass, no self-join. (RAW: back tail not yet block-capped.)
    run_pairs_raw AS (
        SELECT
            r.bot, r.pool, r.token0, r.token1,
            r.side         AS front_side,
            -- Front run fields
            r.first_tx     AS front_tx,
            r.first_block  AS front_block,
            r.first_txidx  AS front_txidx,
            r.first_evt    AS front_evt,
            r.first_ord_key AS front_ord_key,
            r.total_amount_in  AS front_amount_in,
            r.total_amount_out AS front_amount_out,
            r.n_legs       AS n_front_legs,
            r.n_events     AS front_n_events,
            r.tx_list      AS front_tx_list,
            r.version      AS front_version,
            -- Next (back) run identity via LEAD. The back run's amount/leg/tail values are
            -- NOT taken from here (they'd span the whole run, ignoring the block cap) — they
            -- are recomputed in capped_back. We only need the back run's id + start to (a)
            -- pair, (b) locate its legs, (c) gate the start within MBA.
            LEAD(r.side)              OVER w AS back_side,
            LEAD(r.run_id)            OVER w AS back_run_id,
            LEAD(r.first_ord_key)     OVER w AS back_start_ord_key,
            LEAD(r.first_block)       OVER w AS back_first_block
        FROM runs r
        WINDOW w AS (PARTITION BY bot, pool, token0, token1 ORDER BY first_ord_key)
    ),
    -- BACK-RUN BLOCK CAP: a back run is an unbroken same-direction chain, each
    -- leg within max_blocks_apart (MBA) of the previous, so its TAIL can drift
    -- to front_block + k*MBA for arbitrary k. Taking the whole-run tail would
    -- emit sandwiches with blocks_apart > MBA and break chunk-invariance (a
    -- small chunk truncates the tail at its scan edge; a big chunk sees it
    -- whole). So re-aggregate each back run's legs restricted to
    -- block <= front_block + MBA. Guarantees blocks_apart <= MBA and a
    -- chunk-invariant back tail.
    -- Per-tx collapse of the block-capped back run's events (mirrors run_tx for
    -- the front): one row per (front anchor, back tx) with a per-tx amount SUM +
    -- event count, so the back list/count are PER-TX and amount stays SUM over events.
    capped_back_tx AS (
        SELECT
            rp.bot, rp.pool, rp.token0, rp.token1, rp.front_ord_key,
            b.tx_hash                       AS back_tx_hash,
            MIN(b.ord_key)                  AS back_tx_ord_key,
            ARG_MIN(b.block,     b.ord_key) AS back_tx_block,
            ARG_MIN(b.tx_index,  b.ord_key) AS back_tx_txidx,
            ARG_MIN(b.evt_index, b.ord_key) AS back_tx_evt,
            SUM(b.amount_in)                AS back_tx_amount_in,
            SUM(b.amount_out)               AS back_tx_amount_out,
            COUNT(*)                        AS back_tx_n_events
        FROM run_pairs_raw rp
        JOIN bot_swaps_with_run_id b
          ON  b.bot = rp.bot AND b.pool = rp.pool
          AND b.token0 = rp.token0 AND b.token1 = rp.token1
          AND b.run_id = rp.back_run_id
          AND b.block <= rp.front_block + {max_blocks_apart}
        WHERE rp.back_side IS NOT NULL
        GROUP BY rp.bot, rp.pool, rp.token0, rp.token1, rp.front_ord_key, b.tx_hash
    ),
    capped_back AS (
        SELECT
            bot, pool, token0, token1, front_ord_key,
            ARG_MAX(back_tx_hash,  back_tx_ord_key) AS back_tx,
            ARG_MAX(back_tx_block, back_tx_ord_key) AS back_block,
            ARG_MAX(back_tx_txidx, back_tx_ord_key) AS back_txidx,
            ARG_MAX(back_tx_evt,   back_tx_ord_key) AS back_evt,
            -- FIRST back leg (within the MBA cap): bounds the victim window.
            -- Victims sit strictly between the front and the FIRST back leg --
            -- once the bot starts unwinding, later same-pool swaps are not
            -- victims (matches the Solana detector's window).
            ARG_MIN(back_tx_block, back_tx_ord_key) AS back_first_leg_block,
            ARG_MIN(back_tx_txidx, back_tx_ord_key) AS back_first_leg_txidx,
            MAX(back_tx_ord_key)                    AS back_end_ord_key,
            SUM(back_tx_amount_in)                  AS back_amount_in,
            SUM(back_tx_amount_out)                 AS back_amount_out,
            COUNT(*)                                AS n_back_legs,
            SUM(back_tx_n_events)                   AS back_n_events,
            LIST(back_tx_hash ORDER BY back_tx_ord_key) AS back_tx_list
        FROM capped_back_tx
        GROUP BY bot, pool, token0, token1, front_ord_key
    ),
    -- Recombine: raw front fields + pairing/start gates + the BLOCK-CAPPED back aggregates.
    -- INNER JOIN drops fronts whose back run had NO leg within MBA (nothing to close it), and
    -- fronts with no next run (back_side NULL). back_* come from capped_back only.
    run_pairs AS (
        SELECT
            rp.bot, rp.pool, rp.token0, rp.token1, rp.front_side,
            rp.front_tx, rp.front_block, rp.front_txidx, rp.front_evt, rp.front_ord_key,
            rp.front_amount_in, rp.front_amount_out, rp.n_front_legs, rp.front_n_events,
            rp.front_tx_list, rp.front_version,
            rp.back_side, rp.back_first_block,
            -- back_tx/back_block/back_txidx/back_evt/back_amount_* are the
            -- capped back run's LAST leg + full aggregates, computed BEFORE the
            -- round-trip strip below (which only removes from back_tx_list a tx
            -- also in front_tx_list). A dangling back_tx anchor is impossible:
            -- the run-boundary split forces a side flip between the front and
            -- back runs, so the back run's last leg is a genuine sell that is
            -- never a front leg; the n_back_legs>0 guard drops any candidate
            -- whose back list empties.
            cb.back_tx, cb.back_block, cb.back_txidx, cb.back_evt,
            cb.back_first_leg_block, cb.back_first_leg_txidx,
            cb.back_end_ord_key, cb.back_amount_in, cb.back_amount_out,
            cb.n_back_legs, cb.back_n_events, cb.back_tx_list
        FROM run_pairs_raw rp
        JOIN capped_back cb
          ON cb.bot = rp.bot AND cb.pool = rp.pool
          AND cb.token0 = rp.token0 AND cb.token1 = rp.token1
          AND cb.front_ord_key = rp.front_ord_key
    ),
    -- Filter to valid sandwich pairs:
    -- 1. Direction flips (front_side != back_side)
    -- 2. Back starts within max_blocks_apart of front start
    -- 3. Amount match gate
    -- 4. (profit is a flag, not a gate)
    -- 5. Front block in our chunk window (not the extended overlap)
    sandwich_candidates AS (
        SELECT
            front_tx, back_tx,
            front_block, back_block, back_txidx,
            back_first_leg_block, back_first_leg_txidx,
            front_txidx, front_evt, back_evt,
            front_ord_key, back_end_ord_key,
            bot, pool, front_version AS version,
            -- Map side back to token_in/token_out
            CASE WHEN front_side THEN token0 ELSE token1 END AS front_token_in,
            CASE WHEN front_side THEN token1 ELSE token0 END AS front_token_out,
            front_amount_in, front_amount_out,
            back_amount_in, back_amount_out,
            n_front_legs,
            -- FIRST-TOUCH strip: a round-trip tx (a buy AND a sell on the pool)
            -- aggregates into BOTH the front and back run, landing in both leg
            -- lists of the SAME sandwich. A tx belongs to whichever role its
            -- EARLIEST event serves — the front run precedes the back run in
            -- ord_key, so strip any front-list tx out of the back list.
            -- n_back_legs is recomputed from the filtered list.
            front_tx_list,
            list_filter(back_tx_list, x -> NOT list_contains(front_tx_list, x)) AS back_tx_list,
            len(list_filter(back_tx_list, x -> NOT list_contains(front_tx_list, x))) AS n_back_legs,
            -- SPLIT-LEG flag: TRUE when the front OR back leg emits >1 swap
            -- EVENT (all same-direction, since round-trip legs are disqualified
            -- below) — a bot spreading its front/back across multiple swaps.
            -- n_*_legs count DISTINCT txs; n_*_events count swap events.
            (front_n_events > n_front_legs
             OR back_n_events > len(list_filter(back_tx_list, x -> NOT list_contains(front_tx_list, x)))
            ) AS split_leg,
            CAST(back_block - front_block AS BIGINT) * 1000000
                + (back_txidx - front_txidx) AS width_score
        FROM run_pairs
        WHERE back_side IS NOT NULL
          AND back_side != front_side
          -- ROUND-TRIP DISQUALIFY: drop the sandwich if ANY front or back leg tx
          -- is a round-trip tx on this pool (has an opposite-direction swap
          -- event). The per-side run aggregation keeps only the leg's own
          -- direction in each list, so the direction filter alone would NOT
          -- drop such a tx — hence this explicit guard over the (pre-strip)
          -- front and back leg lists.
          AND NOT EXISTS (
              SELECT 1 FROM roundtrip_txs rt
              WHERE rt.pool = run_pairs.pool
                AND (list_contains(run_pairs.front_tx_list, rt.tx_hash)
                     OR list_contains(run_pairs.back_tx_list, rt.tx_hash))
          )
          -- Back run starts within max_blocks_apart of front run start
          AND back_first_block <= front_block + {max_blocks_apart}
          -- Back must come AFTER front in real chain order. A sandwich is
          -- front -> victim(s) -> back, so txs_apart MUST be positive (same block)
          -- or the back block strictly later. This is a hard structural guard against
          -- mis-ordered legs (e.g. corrupt evt_index) producing back-before-front
          -- "sandwiches" with victim_count=0 and negative txs_apart.
          AND (back_block > front_block
               OR (back_block = front_block AND back_txidx > front_txidx))
          -- Amount match: back buys back roughly what front sold
          AND back_amount_in <= front_amount_out * {amount_match_hi}
          AND back_amount_in >= front_amount_out * {amount_match_lo}
          -- Profit is a FLAG, not a gate: an amount-matched, victim-wedged
          -- round-trip is a sandwich whether or not it netted a token-level
          -- profit (fees/tips can push a real attack negative). Recorded as the
          -- is_profitable flag on the emitted row.
          -- LEG-CONTEXT front window [leg_front_lo, leg_front_hi] = owned ±MBA. Candidates
          -- whose front is within MBA of this chunk are qualified so their legs populate
          -- leg_txs (one-role guard). EMISSION is narrowed later to the owned window via
          -- classified_owned. Single non-chunked calls have leg_front_lo/hi = owned window.
          AND front_block BETWEEN {leg_front_lo} AND {leg_front_hi}
    ),
    -- classified_all = every qualified (amount-matched, ordered) candidate whose
    -- front is in the leg-context window. Independent of victims → breaks the circularity:
    -- leg_txs is a stable fixed point (does not depend on which candidates keep a victim).
    classified_all AS (
        SELECT *,
            CASE
                WHEN back_block > front_block        THEN 'cross_block_wide'
                WHEN (back_txidx - front_txidx) = 2  THEN 'tight'
                ELSE                                      'within_block_wide'
            END AS sandwich_type,
            back_block - front_block AS blocks_apart,
            -- txs_apart = number of transactions between the legs. Within one
            -- block it is the index delta. Across blocks the value needs the
            -- per-block transaction counts, which this query does not read, so
            -- txs_apart is NULL for cross-block sandwiches.
            CASE WHEN back_block = front_block
                 THEN back_txidx - front_txidx END AS txs_apart
        FROM sandwich_candidates
        -- Degenerate guard: if stripping round-trip txs emptied the back list,
        -- the "back" was only the front's own round trip — a self-arb, not a
        -- sandwich. Drop it.
        WHERE n_back_legs > 0
    ),
    -- ONE-ROLE guard: the set of all leg txs of any qualified candidate. A tx in leg_txs is
    -- a bot's own paired buy/sell and can NEVER be a third-party victim (attacker-role wins).
    -- Keyed on TX (not address): a tx that merely shares a trader with some attacker is NOT
    -- excluded — only actual leg txs are.
    leg_txs AS (
        SELECT DISTINCT UNNEST(front_tx_list) AS tx FROM classified_all
        UNION
        SELECT DISTINCT UNNEST(back_tx_list)  AS tx FROM classified_all
    ),
    -- classified_owned = candidates actually EMITTED by this chunk (front in owned window).
    -- ONE SWAP, ONE ROLE across attacks: the swap that closes one round trip
    -- cannot open the next. A tx claimed as a BACK leg by an EARLIER candidate
    -- (same bot+pool, by front_ord_key) invalidates any LATER candidate whose
    -- front list contains it; the earlier attack keeps the swap. Claims come
    -- from classified_all, a chunk-invariant fixed point like leg_txs.
    back_claims AS (
        SELECT UNNEST(back_tx_list) AS tx, bot, pool, front_ord_key
        FROM classified_all
    ),
    classified_valid AS (
        SELECT c.* FROM classified_all c
        WHERE NOT EXISTS (
            SELECT 1 FROM back_claims bc
            WHERE bc.bot = c.bot AND bc.pool = c.pool
              AND bc.front_ord_key < c.front_ord_key
              AND list_contains(c.front_tx_list, bc.tx)
        )
    ),
    classified_owned AS (
        SELECT * FROM classified_valid
        WHERE front_block BETWEEN {front_start} AND {front_end}
    ),
    -- PER-BOT VICTIM OWNERSHIP: a (bot, pool) may sandwich a given victim swap
    -- AT MOST ONCE — the bot's TIGHTEST bracketing pair (smallest ord-key span,
    -- ties broken by (front_tx, back_tx)) owns it. Keyed per bot: different
    -- bots sandwiching the same victim is genuine competition and is kept.
    -- Computed over the guard-filtered leg-context candidates so ownership is
    -- identical regardless of chunk boundaries.
    -- Every (candidate, victim-swap-it-brackets) membership over classified_all.
    all_memberships AS (
        SELECT
            c.front_tx, c.back_tx, c.pool, c.bot,
            c.front_ord_key, c.back_end_ord_key,
            v.tx_hash AS mtx
        FROM classified_valid c
        JOIN window_swaps v
          ON  v.pool = c.pool AND v.trader != c.bot
          AND v.token_in  = c.front_token_in
          AND v.token_out = c.front_token_out
          AND NOT EXISTS (SELECT 1 FROM leg_txs lt WHERE lt.tx = v.tx_hash)
          AND (v.block > c.front_block
               OR (v.block = c.front_block AND v.tx_index > c.front_txidx))
          AND (v.block < c.back_first_leg_block
               OR (v.block = c.back_first_leg_block
                   AND v.tx_index < c.back_first_leg_txidx))
    ),
    -- Owner of each (victim tx, pool, BOT): that bot's tightest bracketing pair (det. tiebreak).
    -- Different bots each get their own owner row -> different-bot competition is preserved.
    victim_owner AS (
        SELECT mtx, pool, bot,
               ARG_MIN(front_tx, (back_end_ord_key - front_ord_key, front_tx, back_tx)) AS owner_front,
               ARG_MIN(back_tx,  (back_end_ord_key - front_ord_key, front_tx, back_tx)) AS owner_back
        FROM all_memberships
        GROUP BY mtx, pool, bot
    ),
    victims AS (
        SELECT
            c.front_tx, c.back_tx, c.front_block, c.back_block,
            c.front_txidx, c.back_txidx, c.bot, c.pool, c.version AS front_version,
            c.front_token_in, c.front_token_out,
            c.sandwich_type, c.blocks_apart, c.txs_apart, c.width_score,
            c.front_amount_in, c.front_amount_out, c.back_amount_in, c.back_amount_out,
            c.n_front_legs, c.n_back_legs, c.split_leg,
            c.front_tx_list, c.back_tx_list,
            v.tx_hash AS victim_tx, v.trader AS victim_address,
            v.amount_in AS victim_amount_in, v.amount_out AS victim_amount_out
        FROM classified_owned c
        JOIN window_swaps v
          ON  v.pool = c.pool AND v.trader != c.bot
          AND v.token_in  = c.front_token_in
          AND v.token_out = c.front_token_out
          -- one-role: a candidate's victim must NOT be any qualified candidate's leg.
          AND NOT EXISTS (SELECT 1 FROM leg_txs lt WHERE lt.tx = v.tx_hash)
          AND (v.block > c.front_block
               OR (v.block = c.front_block AND v.tx_index > c.front_txidx))
          AND (v.block < c.back_first_leg_block
               OR (v.block = c.back_first_leg_block
                   AND v.tx_index < c.back_first_leg_txidx))
          -- Victim ownership: keep this victim ONLY if THIS candidate is its
          -- owning bot's tightest pair. Owner keyed on (victim, pool, BOT) —
          -- different bots each keep it (competition).
          AND EXISTS (
              SELECT 1 FROM victim_owner vo
              WHERE vo.mtx = v.tx_hash AND vo.pool = c.pool AND vo.bot = c.bot
                AND vo.owner_front = c.front_tx AND vo.owner_back = c.back_tx
          )
    )
    SELECT
        front_tx, back_tx, front_block, back_block, blocks_apart, txs_apart,
        bot, pool, sandwich_type, width_score, front_version,
        front_token_in, front_token_out,
        front_amount_in, front_amount_out, back_amount_in, back_amount_out,
        COUNT(DISTINCT victim_tx) AS victim_count,
        COUNT(DISTINCT victim_address) AS unique_victims,
        ARRAY_AGG(DISTINCT victim_tx) AS victim_txs,
        ARRAY_AGG(DISTINCT victim_address) AS victim_addresses,
        SUM(victim_amount_in) AS total_victim_amount_in,
        (back_amount_out - front_amount_in) AS bot_profit_token_in,
        (back_amount_out > front_amount_in) AS is_profitable,
        n_front_legs, n_back_legs, split_leg,
        front_tx_list, back_tx_list
    FROM victims
    GROUP BY ALL
    HAVING COUNT(DISTINCT victim_tx) >= {victim_count}
    """


# ---------------------------------------------------------------------------
# Per-chunk profiling instrumentation
# ---------------------------------------------------------------------------

def chunk_stats(con, swaps_table: str, lo: int, hi: int) -> dict:
    """Cheap pre-run stats for a chunk: swap count."""
    try:
        n_swaps = con.execute(f"""
            SELECT COUNT(*) FROM {swaps_table}
            WHERE block >= {lo} AND block <= {hi}
        """).fetchone()[0]
    except Exception:
        n_swaps = -1

    return {"n_swaps": n_swaps}


# ---------------------------------------------------------------------------
# Single-chunk detection
# ---------------------------------------------------------------------------

def detect_one_window(con, swaps_table: str, start_block: int, end_block: int,
                     output_table: str,
                     amount_match_lo: float = 0.99,
                     amount_match_hi: float = 1.01,
                     max_blocks_apart: int = 1,
                     victim_count: int = 1,
                     profile_dir: Optional[str] = None) -> int:
    # THREE-TIER chunk-boundary geometry (one-role victim correctness):
    #   raw swap scan:       [owned_start - 2*MBA, owned_end + 2*MBA]
    #   leg-context fronts:  [owned_start -   MBA, owned_end +   MBA] -> leg_txs
    #   emitted/owned fronts:[owned_start,         owned_end]
    # A victim near a chunk edge can be a LEG of a candidate owned by the
    # neighbouring chunk; qualifying that candidate needs run history before
    # its front and a back up to MBA after it, hence the 2*MBA raw scan.
    # Emission uses owned fronts only, so no chunk gaps or double-emits.
    scan_start = max(0, start_block - 2 * max_blocks_apart)
    extended_end = end_block + 2 * max_blocks_apart
    leg_front_lo = max(0, start_block - max_blocks_apart)
    leg_front_hi = end_block + max_blocks_apart
    sql = _build_detect_sql_runs(swaps_table, scan_start, extended_end,
                                 max_blocks_apart, amount_match_lo, amount_match_hi,
                                 victim_count,
                                 front_end=end_block, front_start=start_block,
                                 leg_front_lo=leg_front_lo, leg_front_hi=leg_front_hi)

    if profile_dir:
        os.makedirs(profile_dir, exist_ok=True)
        try:
            con.execute("PRAGMA enable_profiling='json'")
            con.execute(f"PRAGMA profile_output='{profile_dir}/chunk_{start_block}_{end_block}.json'")
        except Exception:
            pass

    n_before = con.execute(f"SELECT COUNT(*) FROM {output_table}").fetchone()[0]
    con.execute(f"INSERT OR IGNORE INTO {output_table} {sql}")
    n_after = con.execute(f"SELECT COUNT(*) FROM {output_table}").fetchone()[0]

    if profile_dir:
        try:
            con.execute("PRAGMA disable_profiling")
        except Exception:
            pass

    return n_after - n_before


def label_bundle_tight(con, output_table: str, swaps_table: str) -> int:
    """Relabel same-block sandwiches as tight when every transaction between
    front_tx and back_tx is a leg or victim of a sandwich with the same
    (front_tx, back_tx)."""
    return con.execute(f"""
        UPDATE {output_table} AS t SET sandwich_type = 'tight'
        FROM (
            WITH members AS (
                SELECT DISTINCT front_tx, back_tx, front_block, tx
                FROM {output_table},
                     UNNEST(list_concat(victim_txs, COALESCE(front_tx_list, [front_tx]),
                                        COALESCE(back_tx_list, [back_tx]))) AS u(tx)
                WHERE sandwich_type = 'within_block_wide'
            ),
            pos AS (
                SELECT DISTINCT m.front_tx, m.back_tx, m.tx, s.tx_index
                FROM members m
                JOIN {swaps_table} s ON s.block = m.front_block AND s.tx_hash = m.tx
            ),
            span AS (
                SELECT front_tx, back_tx,
                       ANY_VALUE(tx_index) FILTER (WHERE tx = front_tx) AS front_idx,
                       ANY_VALUE(tx_index) FILTER (WHERE tx = back_tx) AS back_idx
                FROM pos GROUP BY front_tx, back_tx
            )
            SELECT front_tx, back_tx
            FROM pos JOIN span USING (front_tx, back_tx)
            WHERE tx_index > front_idx AND tx_index < back_idx
            GROUP BY front_tx, back_tx, front_idx, back_idx
            HAVING COUNT(DISTINCT tx_index) = back_idx - front_idx - 1
        ) b
        WHERE t.front_tx = b.front_tx AND t.back_tx = b.back_tx
    """).fetchone()[0]


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------

def run_chunked(db_path: str, output_table: str, chunk_blocks: int,
                start_block: Optional[int] = None,
                end_block: Optional[int] = None,
                memory_limit_gb: float = 64.0,
                threads: int = 8,
                temp_dir: Optional[str] = None,
                target_swaps_per_chunk: Optional[int] = None,
                profile_dir: Optional[str] = None,
                **detect_kwargs):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", output_table):
        raise ValueError("the output table must be a simple SQL identifier")
    runs_table = ("detection_runs" if output_table.lower() == "sandwiches"
                  else f"detection_runs_for_{output_table.lower()}")
    con = duckdb.connect(db_path, config={"TimeZone": "UTC"})

    con.execute(f"SET memory_limit='{memory_limit_gb}GB'")
    con.execute(f"SET threads={threads}")
    con.execute("SET preserve_insertion_order=false")

    db_stem = os.path.splitext(os.path.basename(db_path))[0]  # e.g. "swaps_base"
    if temp_dir is None:
        temp_dir = os.path.join(os.path.dirname(os.path.abspath(db_path)),
                                f"duckdb_tmp_{db_stem}")
    os.makedirs(temp_dir, exist_ok=True)
    con.execute(f"SET temp_directory='{temp_dir}'")
    print(f"  memory_limit={memory_limit_gb}GB, threads={threads}, temp_dir={temp_dir}", flush=True)

    init_runs_table(con, runs_table)
    if not has_table(con, output_table) and con.execute(
        f"SELECT EXISTS (SELECT 1 FROM {runs_table})"
    ).fetchone()[0]:
        raise RuntimeError(f"{runs_table} has coverage but {output_table} is missing")

    cols = {r[0] for r in con.execute("DESCRIBE swaps").fetchall()}
    if "tx_index" not in cols:
        con.close()
        raise SystemExit("swaps has no tx_index column; ingest it with ingest/fetch_swaps.py")
    swaps_table = "swaps"

    # Init output table
    init_output(con, output_table, swaps_table=swaps_table)
    ensure_dedup_index(con, output_table)

    # Resolve range
    actual_lo, actual_hi = con.execute(f"SELECT MIN(block), MAX(block) FROM {swaps_table}").fetchone()
    sb = start_block if start_block is not None else actual_lo
    eb = end_block   if end_block   is not None else actual_hi
    print(f"\nDetection plan: blocks {sb:,} → {eb:,}", flush=True)
    print(f"  swaps table: {swaps_table}", flush=True)
    print(f"  output table: {output_table}", flush=True)

    # Build chunk list
    if target_swaps_per_chunk is not None:
        print(f"  adaptive chunking: ~{target_swaps_per_chunk:,} swaps/chunk", flush=True)
        chunks = adaptive_chunks(con, swaps_table, sb, eb, target_swaps_per_chunk)
    else:
        chunks = []
        b = sb
        while b <= eb:
            chunks.append((b, min(b + chunk_blocks - 1, eb)))
            b += chunk_blocks

    print(f"  total chunks: {len(chunks)}", flush=True)

    n_skipped = 0
    n_done = 0
    queue = deque(chunks)
    while queue:
        lo, hi = queue.popleft()
        label = f"blocks_{lo}_to_{hi}"

        if is_covered(con, lo, hi, runs_table):
            n_skipped += 1
            continue

        # Optional pre-chunk profiling stats
        if profile_dir:
            stats = chunk_stats(con, swaps_table, lo, hi)
            print(f"  [queue={len(queue)}] {label}: {stats['n_swaps']:,} swaps", flush=True)

        t0 = time.time()
        con.execute("BEGIN TRANSACTION")
        try:
            n_added = detect_one_window(
                con, swaps_table, lo, hi, output_table,
                profile_dir=profile_dir,
                **detect_kwargs,
            )
            elapsed = time.time() - t0
            con.execute(
                f"INSERT INTO {runs_table}(label, start_block, end_block, n_added, duration_s)"
                " VALUES (?, ?, ?, ?, ?)",
                [label, lo, hi, n_added, elapsed],
            )
            con.execute("COMMIT")
        except duckdb.OutOfMemoryException:
            con.execute("ROLLBACK")
            span = hi - lo + 1
            if span <= 1000:
                print(f"  [chunk {lo}-{hi}]: OOM at {span} blocks — skipping slice", flush=True)
                continue
            mid = (lo + hi) // 2
            queue.appendleft((mid + 1, hi))
            queue.appendleft((lo, mid))
            print(f"  [chunk {lo}-{hi}]: OOM, bisecting to {span//2} blocks each", flush=True)
            continue
        except Exception as e:
            con.execute("ROLLBACK")
            print(f"  [chunk {lo}-{hi}]: ERROR {type(e).__name__}: {e}", flush=True)
            continue

        n_done += 1
        rem = len(queue)
        print(f"  [done={n_done}, queue={rem}] {label}: +{n_added:,} sandwiches in {elapsed:.1f}s", flush=True)

    n_bundle = label_bundle_tight(con, output_table, swaps_table)
    print(f"  bundle tight: {n_bundle:,} within-block sandwiches relabelled", flush=True)

    total = con.execute(f"SELECT COUNT(*) FROM {output_table}").fetchone()[0]
    print(f"\n=== Detection complete ===", flush=True)
    print(f"  chunks done this run: {n_done}", flush=True)
    print(f"  chunks skipped (already covered): {n_skipped}", flush=True)
    print(f"  total sandwiches in '{output_table}': {total:,}", flush=True)

    print(f"\n  by type:", flush=True)
    for r in con.execute(f"""
        SELECT sandwich_type, COUNT(*) AS n, COUNT(DISTINCT bot) AS bots
        FROM {output_table} GROUP BY sandwich_type ORDER BY n DESC
    """).fetchall():
        pct = 100 * r[1] / total if total else 0
        print(f"    {r[0]:22s} {r[1]:>10,}  ({pct:5.1f}%)  by {r[2]:>4} bots", flush=True)

    # Coverage gate. OOM slices (<=1000 blocks) and generic per-chunk
    # exceptions above `continue` WITHOUT recording a detection_runs row, then the loop
    # exits normally — leaving a silent gap. Verify detection_runs fully covers the
    # requested [sb, eb] and raise (non-zero exit) listing any gaps, so downstream never
    # runs on partial detection.
    gaps = _coverage_gaps(con, sb, eb, runs_table)
    if gaps:
        n_missing = sum(g[1] - g[0] + 1 for g in gaps)
        print(f"\n  !!! COVERAGE GAP: {len(gaps)} uncovered range(s), "
              f"{n_missing:,} blocks total (skipped OOM/errored chunks):", flush=True)
        for g in gaps[:20]:
            print(f"      {g[0]:,} .. {g[1]:,}  ({g[1]-g[0]+1:,} blocks)", flush=True)
        con.close()
        raise SystemExit(
            f"detection INCOMPLETE: {n_missing:,} blocks uncovered in [{sb:,},{eb:,}]. "
            "Re-run detection (smaller --chunk-blocks / higher --memory-limit-gb) until "
            "coverage is complete BEFORE running any downstream step.")
    print(f"  coverage gate: OK — {runs_table} fully covers [{sb:,}, {eb:,}]", flush=True)

    # One-role gate (runs only AFTER coverage passes). A victim tx must never
    # also be a sandwich leg (front/back). This is the global postcondition of the leg_txs
    # guard; a nonzero count means the guard failed or another run's rows violate it. Reports a
    # count + example hashes before aborting so downstream never runs on a violating table.
    orole = con.execute(f"""
        WITH legs AS (
            SELECT DISTINCT UNNEST(front_tx_list) AS tx FROM {output_table}
            UNION SELECT DISTINCT UNNEST(back_tx_list) AS tx FROM {output_table}
        ),
        vtx AS (SELECT DISTINCT UNNEST(victim_txs) AS tx FROM {output_table}),
        v AS (SELECT vtx.tx FROM vtx JOIN legs USING (tx))
        SELECT (SELECT COUNT(*) FROM v),
               (SELECT ARRAY_AGG(tx) FROM (SELECT tx FROM v ORDER BY tx LIMIT 5))
    """).fetchone()
    if orole[0]:
        print(f"\n  !!! ONE-ROLE VIOLATION: {orole[0]:,} victim txs are ALSO sandwich legs "
              f"in {output_table}:", flush=True)
        for ex in (orole[1] or []):
            print(f"      e.g. {ex}", flush=True)
        con.close()
        raise SystemExit(
            f"detection produced {orole[0]:,} one-role violations (victim tx == leg tx). "
            "Rebuild the table; the check covers every row in it.")
    print(f"  one-role gate: OK — no victim tx is also a leg in {output_table}", flush=True)

    con.close()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", required=True, help="Path to swaps DuckDB")
    parser.add_argument("--output-table", default="sandwiches")
    parser.add_argument("--chunk-blocks", type=int, default=2_000_000,
                        help="Fixed blocks per chunk (default 2M; ignored if --target-swaps-per-chunk set)")
    parser.add_argument("--target-swaps-per-chunk", type=int, default=None,
                        help="Adaptive chunking: aim for this many swaps per chunk "
                             "(builds _block_swap_counts table on first run)")
    parser.add_argument("--start-block", type=int)
    parser.add_argument("--end-block", type=int)
    parser.add_argument("--max-blocks-apart", type=int, default=5)
    parser.add_argument("--amount-match-lo", type=float, default=0.99)
    parser.add_argument("--amount-match-hi", type=float, default=1.01)
    parser.add_argument("--victim-count", type=int, default=1)
    parser.add_argument("--memory-limit-gb", type=float, default=64.0)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--temp-dir", default=None,
                        help="DuckDB spill dir (default: <db_dir>/duckdb_tmp_<stem>)")
    parser.add_argument("--profile-dir", default=None,
                        help="Write per-chunk JSON profiles here (enables pre-chunk swap counts)")
    args = parser.parse_args()

    if not os.path.exists(args.db):
        raise SystemExit(f"DB not found: {args.db}")

    print(f"DB: {args.db}", flush=True)
    print(f"Heuristics:", flush=True)
    print(f"  max_blocks_apart={args.max_blocks_apart}", flush=True)
    print(f"  amount_match=[{args.amount_match_lo}, {args.amount_match_hi}]", flush=True)
    print(f"  victim_count={args.victim_count}", flush=True)

    run_chunked(
        db_path=args.db,
        output_table=args.output_table,
        chunk_blocks=args.chunk_blocks,
        start_block=args.start_block,
        end_block=args.end_block,
        memory_limit_gb=args.memory_limit_gb,
        threads=args.threads,
        temp_dir=args.temp_dir,
        target_swaps_per_chunk=args.target_swaps_per_chunk,
        profile_dir=args.profile_dir,
        amount_match_lo=args.amount_match_lo,
        amount_match_hi=args.amount_match_hi,
        max_blocks_apart=args.max_blocks_apart,
        victim_count=args.victim_count,
    )


if __name__ == "__main__":
    main()
