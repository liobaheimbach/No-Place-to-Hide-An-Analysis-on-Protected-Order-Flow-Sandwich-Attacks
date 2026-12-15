#!/usr/bin/env python3
"""Detect same-account and transfer-linked Solana sandwiches.

The detector pairs opposing swaps over the configured leader window, then
identifies material victims between the front and first back transactions.
Swaps are ordered by slot, transaction index and swap index. A front belongs
to one output chunk, while adjacent slots supply the pairing and role context.
"""
import argparse
from contextlib import ExitStack
import hashlib
import math
import multiprocessing
import multiprocessing.connection
import json
import os
from pathlib import Path
import re
import shutil
import signal
import tempfile
import threading
import time

import duckdb


DEFAULT_RUNS_TABLE = "detection_runs_solana"

WSOL_MINT = "So11111111111111111111111111111111111111112"
# Input limits for candidate materialization.
_FAST_SHARD_LIMIT = 1_000_000
_FAST_SWAP_LIMIT = 1_350_000
_FAST_TOTAL_SWAP_LIMIT = 6_000_000
_FAST_TRANSFER_LIMIT = 350_000
_FAST_TOTAL_TRANSFER_LIMIT = 650_000
_FAST_TOTAL_TRANSFER_LINK_LIMIT = 750_000


EXCLUDED_PROGRAMS = frozenset({"meteora_pools"})


def exclusion_sql(col: str = "program") -> str:
    """SQL predicate that drops the programs in EXCLUDED_PROGRAMS."""
    names = ", ".join(repr(p) for p in sorted(EXCLUDED_PROGRAMS))
    return f"{col} NOT IN ({names})"


# Explicit columns leave downstream enrichment fields untouched.
_OUTPUT_COLUMNS = [
    "front_tx", "back_tx", "front_slot", "back_slot", "slots_apart", "txs_apart",
    "bot_front", "bot_back", "pool", "front_program", "front_token_in",
    "front_token_out", "sandwich_type", "width_score", "front_amount_in",
    "front_amount_out", "back_amount_in", "back_amount_out", "victim_count",
    "unique_victims", "victim_txs", "victim_addresses", "total_victim_amount_in",
    "bot_profit_token_in", "is_evasive", "linking_transfer_amount",
    "n_front_legs", "n_back_legs", "is_profitable", "leaders_apart",
    "front_txs", "back_txs", "back_fill_ratio",
]


def init_output_table(con, output_table):
    con.execute(f"DROP TABLE IF EXISTS {output_table}")
    con.execute(f"""
        CREATE TABLE {output_table} (
            front_tx VARCHAR, back_tx VARCHAR,
            front_slot UBIGINT, back_slot UBIGINT,
            slots_apart BIGINT, txs_apart BIGINT,
            bot_front VARCHAR, bot_back VARCHAR,
            pool VARCHAR, front_program VARCHAR,
            front_token_in VARCHAR, front_token_out VARCHAR,
            sandwich_type VARCHAR, width_score BIGINT,
            front_amount_in DOUBLE, front_amount_out DOUBLE,
            back_amount_in DOUBLE, back_amount_out DOUBLE,
            victim_count BIGINT, unique_victims BIGINT,
            victim_txs VARCHAR[], victim_addresses VARCHAR[],
            total_victim_amount_in DOUBLE,
            bot_profit_token_in DOUBLE,
            is_evasive BOOLEAN,
            linking_transfer_amount DOUBLE,  -- NULL for vanilla
            n_front_legs BIGINT,
            n_back_legs BIGINT,
            is_profitable BOOLEAN,  -- net-positive after round-trip; attempts kept regardless
            leaders_apart BIGINT,   -- back.leader_seq - front.leader_seq (0 = same leader run)
            front_txs VARCHAR[],    -- ALL front-leg tx sigs (multi-leg fronts included)
            back_txs VARCHAR[],     -- ALL back-leg tx sigs
            back_fill_ratio DOUBLE  -- back_amount_in / front_amount_out; 1.0 = full round-trip
        )
    """)


def init_runs_table(con, runs_table=DEFAULT_RUNS_TABLE):
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {runs_table} (
            slot_lo  UBIGINT,
            slot_hi  UBIGINT,
            n_vanilla UBIGINT,
            n_evasive UBIGINT,
            run_at   TIMESTAMP DEFAULT now(),
            PRIMARY KEY (slot_lo, slot_hi)
        )
    """)


class _FastPlanFallback(Exception):
    pass


class _TotalTransferCountExceeded(_FastPlanFallback):
    pass


def _pool_batches(con, expected_rows, count_transfers=False):
    """Partition whole pools into disjoint, bounded ranges in pool order."""
    groups_sql = """
        SELECT pool, count(*), 0 FROM _ok_swaps
        GROUP BY pool ORDER BY pool NULLS FIRST
    """
    if count_transfers:
        # A transfer matching several pools contributes to each pool's bound.
        # Within a shard the source semijoin emits it once.
        groups_sql = """
            WITH swap_counts AS (
                SELECT pool, count(*) AS swaps FROM _ok_swaps GROUP BY pool
            ), transfer_counts AS (
                SELECT k.pool, sum(t.n_transfers) AS transfers
                FROM (SELECT DISTINCT pool, tx_sig, token_out, trader FROM _ok_swaps) k
                JOIN _guarded_transfer_keys t
                  ON k.tx_sig = t.tx_sig AND k.token_out = t.mint AND k.trader = t.sender_owner
                GROUP BY k.pool
            )
            SELECT s.pool, s.swaps, coalesce(t.transfers, 0)
            FROM swap_counts s LEFT JOIN transfer_counts t ON s.pool IS NOT DISTINCT FROM t.pool
            ORDER BY s.pool NULLS FIRST
        """
    groups = con.execute(groups_sql)
    batches = []
    lower, used_swaps, used_transfers = None, 0, 0
    total_swaps, total_transfers = 0, 0
    while rows := groups.fetchmany(4096):
        for pool, swaps, transfers in rows:
            if swaps > _FAST_SHARD_LIMIT:
                raise _FastPlanFallback(f"a single pool has {swaps:,} swaps, above the {_FAST_SHARD_LIMIT:,} shard limit")
            if transfers > _FAST_TRANSFER_LIMIT:
                raise _FastPlanFallback(f"a single pool has {transfers:,} linked transfers, above the {_FAST_TRANSFER_LIMIT:,} shard limit")
            if used_swaps + swaps > _FAST_SHARD_LIMIT or used_transfers + transfers > _FAST_TRANSFER_LIMIT:
                batches.append((lower, pool, used_swaps, used_transfers))
                lower, used_swaps, used_transfers = pool, 0, 0
            used_swaps += swaps
            used_transfers += transfers
            total_swaps += swaps
            total_transfers += transfers
            if total_transfers > _FAST_TOTAL_TRANSFER_LINK_LIMIT:
                raise _FastPlanFallback(f"pool-linked transfer work exceeds the {_FAST_TOTAL_TRANSFER_LINK_LIMIT:,} total fast-plan limit")
    if total_swaps != expected_rows:
        raise _FastPlanFallback("pool batches do not cover the full swap slice")
    return [*batches, (lower, None, used_swaps, used_transfers)]


def _transfer_pool_batches(con, transfer_sql, swap_rows):
    # Count each source row once globally and retain only its matching key.
    # At limit + 1 the result can only be used to reject the fast path.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _guarded_transfer_keys AS
        SELECT tx_sig, mint, sender_owner, count(*) AS n_transfers
        FROM ({transfer_sql} LIMIT {_FAST_TOTAL_TRANSFER_LIMIT + 1})
        GROUP BY tx_sig, mint, sender_owner
    """)
    try:
        transfers = con.execute("SELECT coalesce(sum(n_transfers), 0) FROM _guarded_transfer_keys").fetchone()[0]
        if transfers > _FAST_TOTAL_TRANSFER_LIMIT:
            raise _TotalTransferCountExceeded(f"at least {transfers:,} linked transfers exceed the {_FAST_TOTAL_TRANSFER_LIMIT:,} total fast-plan limit")
        return _pool_batches(con, swap_rows, count_transfers=True)
    finally:
        con.execute("DROP TABLE _guarded_transfer_keys")


def _materialize_pool_batched_candidates(con, candidate_sql, swap_rows, scoped_transfers=None):
    create = "CREATE OR REPLACE TEMP TABLE _guarded_asof_pairs AS "
    if swap_rows <= _FAST_SWAP_LIMIT and scoped_transfers is None:
        con.execute(create + candidate_sql)
        return

    # Both candidate branches relate fronts, backs and vanilla leg aggregates
    # within one pool. Each shard retains the full slot and leader context.
    # Global classification runs only on the collected rows.
    source = "ok_swaps AS (SELECT * FROM _ok_swaps)"
    if candidate_sql.count(source) != 2:
        raise _FastPlanFallback("cannot identify both candidate swap inputs")
    transfer_scope = "AND s.trader = t.sender_owner"
    if scoped_transfers is not None and scoped_transfers.count(transfer_scope) != 1:
        raise _FastPlanFallback("cannot scope transfers to the candidate pools")
    batches = (_pool_batches(con, swap_rows) if scoped_transfers is None
               else _transfer_pool_batches(con, scoped_transfers, swap_rows))
    for lower, upper, expected_swaps, max_transfers in batches:
        terms, params = [], []
        if lower is not None:
            terms.append("pool >= ?")
            params.append(lower)
        if upper is not None:
            terms.append("(pool < ? OR pool IS NULL)" if lower is None else "pool < ?")
            params.append(upper)
        where = " AND ".join(terms) or "TRUE"
        actual = con.execute(f"SELECT count(*) FROM _ok_swaps WHERE {where}", params).fetchone()[0]
        if actual != expected_swaps or actual > _FAST_SHARD_LIMIT:
            con.execute("DROP TABLE IF EXISTS _guarded_asof_pairs")
            raise _FastPlanFallback("a pool shard failed its swap count check")
        if scoped_transfers is not None:
            shard_transfers = scoped_transfers.replace(transfer_scope, f"{transfer_scope} AND ({where.replace('pool', 's.pool')})")
            con.execute(f"""CREATE OR REPLACE TEMP TABLE _ok_transfers AS
                {shard_transfers} LIMIT {_FAST_TRANSFER_LIMIT + 1}""", params)
            transfers = con.execute("SELECT count(*) FROM _ok_transfers").fetchone()[0]
            if transfers > _FAST_TRANSFER_LIMIT or transfers > max_transfers:
                con.execute("DROP TABLE IF EXISTS _guarded_asof_pairs")
                raise _FastPlanFallback("a pool shard failed its linked-transfer count check")
        shard_sql = candidate_sql.replace(source, f"ok_swaps AS (SELECT * FROM _ok_swaps WHERE {where})")
        con.execute(create + shard_sql, params * 2)
        # Appending each complete candidate result is a bag union.
        create = "INSERT INTO _guarded_asof_pairs "


def detect_chunk_guarded(con, slot_lo, slot_hi, output_table, **kwargs):
    """Use the fast ASOF plan on bounded inputs."""
    setting = con.execute("SELECT current_setting('asof_loop_join_threshold')").fetchone()[0]
    if setting == 0:
        raise ValueError("Start guarded detection with the stock ASOF setting")
    try:
        con.execute("SET asof_loop_join_threshold=0")
        return detect_chunk(con, slot_lo, slot_hi, output_table, _guard_fast_asof=True, **kwargs)
    except _FastPlanFallback as exc:
        print(f"stock ASOF for {slot_lo}-{slot_hi}: {exc}. "
              f"Rebuilding chunk inputs with asof_loop_join_threshold={setting}.", flush=True)
    finally:
        con.execute(f"SET asof_loop_join_threshold={setting}")
    return detect_chunk(con, slot_lo, slot_hi, output_table, **kwargs)


def detect_chunk(con, slot_lo, slot_hi, output_table, max_leaders_apart=2,
                 amount_match_lo=0.99, amount_match_hi=1.01, victim_count=1,
                 transfer_match_lo=0.95,
                 transfer_match_hi=1.05, slot_margin=32,
                 victim_floor=0.01, require_victim_harm=True,
                 min_front_wsol=0.01, *, _guard_fast_asof=False):
    """Append the vanilla and transfer-linked detections for the owned slots."""
    # The materialization window contains the entire leg context and look-ahead.
    lo_with_lookback = slot_lo - 4 * slot_margin
    hi_with_lookahead = slot_hi + 4 * slot_margin
    # Context fronts can supply attack legs without being emitted by this chunk.
    leg_lo = slot_lo - 3 * slot_margin
    leg_hi = slot_hi + 3 * slot_margin

    # Number consecutive runs in the slot leader schedule.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _leader_seq_map AS
        WITH lr AS (
            SELECT slot, leader,
                CASE WHEN leader IS DISTINCT FROM
                          LAG(leader) OVER (ORDER BY slot)
                     THEN 1 ELSE 0 END AS new_run
            FROM slot_leaders
            WHERE slot BETWEEN {lo_with_lookback} AND {hi_with_lookahead}
        )
        SELECT slot, SUM(new_run) OVER (ORDER BY slot) AS leader_seq FROM lr
    """)

    # Use the nearest preceding observed leader within the materialized range.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _ok_swaps AS
        SELECT s.*, m.leader_seq
        FROM (
            SELECT slot, tx_index, swap_index, tx_sig, trader, pool, program,
                   token_in, token_out, amount_in, amount_out
            FROM swaps WHERE NOT failed
            AND slot BETWEEN {lo_with_lookback} AND {hi_with_lookahead}
            AND token_in != token_out
        ) s
        ASOF LEFT JOIN _leader_seq_map m ON s.slot >= m.slot
    """)
    if _guard_fast_asof:
        swap_rows = con.execute("SELECT count(*) FROM _ok_swaps").fetchone()[0]
        if swap_rows > _FAST_TOTAL_SWAP_LIMIT:
            raise _FastPlanFallback(f"{swap_rows:,} usable swaps exceed the {_FAST_TOTAL_SWAP_LIMIT:,} total fast-plan limit")
    # The order key must identify one swap, including across pools.
    if con.execute("""
        SELECT EXISTS (
            SELECT 1 FROM _ok_swaps
            WHERE NOT (tx_index BETWEEN 0 AND 999999 AND swap_index BETWEEN 0 AND 999)
               OR slot IS NULL OR tx_index IS NULL OR swap_index IS NULL
            UNION ALL
            SELECT 1 FROM _ok_swaps
            GROUP BY slot, tx_index, swap_index HAVING count(*) > 1
        )
    """).fetchone()[0]:
        raise ValueError("nonunique or out-of-range swap positions")
    if _guard_fast_asof and con.execute("""
        SELECT EXISTS (
            SELECT 1 FROM _ok_swaps
            WHERE amount_in < 0 OR amount_out < 0
               OR NOT isfinite(amount_in) OR NOT isfinite(amount_out)
        )
    """).fetchone()[0]:
        raise _FastPlanFallback("negative or nonfinite swap amounts")
    # Keep transfers that can link a front swap to a different back wallet.
    transfer_sql = f"""SELECT t.* FROM token_transfers t
        WHERE t.slot BETWEEN {lo_with_lookback} AND {hi_with_lookahead}
        AND t.sender_owner IS NOT NULL AND t.sender_owner != ''
        AND t.recipient_owner IS NOT NULL AND t.recipient_owner != ''
        AND t.sender_owner != t.recipient_owner
        AND EXISTS (
            SELECT 1 FROM _ok_swaps s
            WHERE s.tx_sig = t.tx_sig
              AND s.token_out = t.mint
              AND s.trader = t.sender_owner
        )
    """
    transfer_limit = f"LIMIT {_FAST_TRANSFER_LIMIT + 1}" if _guard_fast_asof else ""
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _ok_transfers AS
        {transfer_sql}{transfer_limit}""")
    scoped_transfers = None
    if _guard_fast_asof:
        transfer_rows = con.execute("SELECT count(*) FROM _ok_transfers").fetchone()[0]
        if transfer_rows > _FAST_TRANSFER_LIMIT:
            con.execute("DROP TABLE _ok_transfers")
            scoped_transfers = transfer_sql

    # Two tight brackets may meet inside one same-direction run. Preserve a
    # combined exit when it fits the opening position, and a combined opening
    # when the immediate exit fills it.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _position_splits AS
        WITH active AS (
            SELECT DISTINCT trader, pool FROM (
                SELECT trader, pool, slot FROM _ok_swaps
                GROUP BY trader, pool, slot HAVING count(*) >= 4
            )
        ), tape AS (
            SELECT s.*, slot::BIGINT * 1000000000 + tx_index::BIGINT * 1000 + swap_index AS ord,
                   count(*) OVER (PARTITION BY pool, trader, slot, tx_index,
                       least(token_in, token_out), greatest(token_in, token_out)) AS tx_swaps
            FROM _ok_swaps s SEMI JOIN active USING (trader, pool)
        ), neighbors AS (
            SELECT t AS a, lag(t) OVER w AS previous, lead(t) OVER w AS c,
                   lead(t, 2) OVER w AS d, lead(t, 3) OVER w AS b, lead(t, 4) OVER w AS following
            FROM tape t
            WINDOW w AS (PARTITION BY trader, pool, least(token_in, token_out),
                         greatest(token_in, token_out) ORDER BY ord)
        ), proposals AS (
            SELECT a.ord AS first_open, c.ord AS first_close, d.ord AS second_open, b.ord AS second_close
            FROM neighbors
            WHERE a.slot = b.slot AND c.tx_index = a.tx_index + 2
              AND d.tx_index > c.tx_index AND b.tx_index = d.tx_index + 2
              AND a.token_in = c.token_out AND c.token_in = d.token_in AND d.token_in = b.token_out
              AND a.tx_swaps = 1 AND c.tx_swaps = 1 AND d.tx_swaps = 1 AND b.tx_swaps = 1
              AND (previous.ord IS NULL OR previous.token_in <> a.token_in
                   OR previous.leader_seq < a.leader_seq - {max_leaders_apart})
              AND (following.ord IS NULL OR following.token_in <> b.token_in
                   OR following.leader_seq > d.leader_seq + {max_leaders_apart})
              AND least(a.amount_in, a.amount_out, c.amount_in, c.amount_out,
                        d.amount_in, d.amount_out, b.amount_in, b.amount_out) > 0
              AND c.amount_in BETWEEN a.amount_out * {amount_match_lo} AND a.amount_out * {amount_match_hi}
              AND b.amount_in BETWEEN d.amount_out * {amount_match_lo} AND d.amount_out * {amount_match_hi}
              AND c.amount_in + d.amount_in > a.amount_out * {amount_match_hi}
              AND b.amount_in < (c.amount_out + d.amount_out) * 0.99
              AND (a.token_in <> '{WSOL_MINT}' OR a.amount_in >= {min_front_wsol})
              AND (d.token_in <> '{WSOL_MINT}' OR d.amount_in >= {min_front_wsol})
              AND {victim_count} = 1
              AND EXISTS (SELECT 1 FROM _ok_swaps v WHERE v.slot = a.slot AND v.tx_index = a.tx_index + 1
                  AND v.pool = a.pool AND v.trader <> a.trader AND v.token_in = a.token_in AND v.token_out = a.token_out
                  AND v.amount_in >= a.amount_in * {victim_floor}
                  AND ({not require_victim_harm} OR v.amount_in * a.amount_out > v.amount_out * a.amount_in))
              AND EXISTS (SELECT 1 FROM _ok_swaps v WHERE v.slot = d.slot AND v.tx_index = d.tx_index + 1
                  AND v.pool = d.pool AND v.trader <> d.trader AND v.token_in = d.token_in AND v.token_out = d.token_out
                  AND v.amount_in >= d.amount_in * {victim_floor}
                  AND ({not require_victim_harm} OR v.amount_in * d.amount_out > v.amount_out * d.amount_in))
        ), roles AS (
            SELECT unnest([first_open, second_open]) AS ord, true AS opening FROM proposals
            UNION ALL
            SELECT unnest([first_close, second_close]), false FROM proposals
        ), conflicts AS (
            SELECT ord FROM roles GROUP BY ord HAVING count(DISTINCT opening) > 1
        )
        SELECT p.* FROM proposals p ANTI JOIN conflicts x
            ON x.ord IN (p.first_open, p.first_close, p.second_open, p.second_close)
    """)

    # Shared CTE prefix used by both branches.
    common_prefix = """
    WITH
    ok_swaps AS (SELECT * FROM _ok_swaps),
    ok_transfers AS (SELECT * FROM _ok_transfers),
    """

    # Same-wallet legs may contain multiple swaps before the next front.
    # A joined mint pair identifies its two directions when neither mint contains the separator.
    single_window = _guard_fast_asof and not con.execute("""
        SELECT EXISTS (SELECT 1 FROM _ok_swaps WHERE contains(token_in, '|') OR contains(token_out, '|'))
    """).fetchone()[0]
    if single_window:
        anchor_flags = """
    flagged2 AS (
        SELECT d.*, lag(dir_sign) OVER previous AS prev_dir,
               lag(leader_seq) OVER previous AS prev_run
        FROM dir_swaps d
        WINDOW previous AS (PARTITION BY bot, pool, pair_key ORDER BY ord_key)
    ),"""
        anchor_condition = f"prev_dir IS NULL OR prev_dir <> dir_sign OR prev_run < leader_seq - {max_leaders_apart}"
    else:
        anchor_flags = """
    flagged AS (
        SELECT d.*,
            LAG(ord_key) OVER (
                PARTITION BY bot, pool, token_in, token_out ORDER BY ord_key
            ) AS prev_same_ord,
            LAG(leader_seq) OVER (
                PARTITION BY bot, pool, token_in, token_out ORDER BY ord_key
            ) AS prev_same_leader_seq,
            -- Track each direction separately to compare it to the current row.
            MAX(CASE WHEN dir_sign = 0 THEN ord_key END) OVER (
                PARTITION BY bot, pool, pair_key ORDER BY ord_key
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ) AS max_ord_sign0,
            MAX(CASE WHEN dir_sign = 1 THEN ord_key END) OVER (
                PARTITION BY bot, pool, pair_key ORDER BY ord_key
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ) AS max_ord_sign1
        FROM dir_swaps d
    ),
    flagged2 AS (
        SELECT *,
            CASE WHEN dir_sign = 0 THEN max_ord_sign1 ELSE max_ord_sign0 END
                AS last_opp_before
        FROM flagged
    ),"""
        anchor_condition = f"""
              prev_same_ord IS NULL
              OR prev_same_leader_seq < leader_seq - {max_leaders_apart}
              OR (last_opp_before IS NOT NULL AND last_opp_before > prev_same_ord)"""
    vanilla_sql = common_prefix + f"""
    bot_candidates AS (
        SELECT trader, pool FROM ok_swaps
        GROUP BY trader, pool HAVING COUNT(*) >= 2
    ),
    -- All swaps by bot_candidates, with global ordering key.
    bot_swaps AS (
        SELECT
            CAST(s.slot AS BIGINT)      AS slot,
            CAST(s.tx_index AS BIGINT)  AS tx_index,
            CAST(s.swap_index AS BIGINT) AS swap_index,
            s.tx_sig, s.trader AS bot, s.pool, s.program,
            s.token_in, s.token_out, s.amount_in, s.amount_out,
            s.leader_seq,
            -- Pack slot, transaction index and swap index in their sort order.
            CAST(s.slot AS BIGINT) * 1000000000 +
            CAST(s.tx_index AS BIGINT) * 1000 +
            CAST(s.swap_index AS BIGINT) AS ord_key
        FROM bot_candidates bc
        JOIN ok_swaps s ON s.trader = bc.trader AND s.pool = bc.pool
    ),
    -- A front starts at the first buy after an opposite swap or leader-window gap.
    dir_swaps AS (
        SELECT bs.*,
            CASE WHEN token_in < token_out
                 THEN token_in || '|' || token_out
                 ELSE token_out || '|' || token_in END AS pair_key,
            CASE WHEN token_in < token_out THEN 0 ELSE 1 END AS dir_sign
        FROM bot_swaps bs
    ),
    {anchor_flags}
    anchor_fronts AS (
        SELECT slot, tx_index, swap_index, tx_sig, bot, pool, program,
               token_in, token_out, amount_in, amount_out, ord_key, leader_seq
        FROM flagged2
        WHERE slot BETWEEN {leg_lo} AND {leg_hi}
          AND amount_out > 0
          AND ord_key NOT IN (SELECT first_close FROM _position_splits)
          AND (ord_key IN (SELECT second_open FROM _position_splits) OR
              {anchor_condition}
          )
    ),
    -- The nearest opposing swap is the only candidate for the start of the back.
    back_starts AS (
        SELECT
            af.ord_key AS front_ord_key,
            af.slot AS front_slot, af.tx_index AS front_txidx,
            af.swap_index AS front_swix, af.tx_sig AS front_tx,
            af.bot, af.pool, af.program AS front_program,
            af.token_in AS front_token_in, af.token_out AS front_token_out,
            af.leader_seq AS front_leader_seq,
            CASE WHEN b.leader_seq <= af.leader_seq + {max_leaders_apart}
                 THEN b.ord_key END AS back_start_ord_key
        FROM anchor_fronts af
        ASOF LEFT JOIN bot_swaps b
          ON b.bot = af.bot AND b.pool = af.pool
          AND b.token_in  = af.token_out
          AND b.token_out = af.token_in
          AND b.ord_key   > af.ord_key
    ),
    -- Sum front legs strictly before the first eligible exit.
    front_aggs AS (
        SELECT
            bs.front_ord_key, bs.front_slot, bs.front_txidx, bs.front_swix,
            bs.front_tx, bs.bot, bs.pool, bs.front_program,
            bs.front_token_in, bs.front_token_out, bs.back_start_ord_key,
            bs.front_leader_seq,
            SUM(CAST(f.amount_in AS DOUBLE) ORDER BY f.ord_key ASC) AS front_amount_in_total,
            SUM(CAST(f.amount_out AS DOUBLE) ORDER BY f.ord_key ASC) AS front_amount_out_total,
            COUNT(*) AS n_front_legs,
            LIST_SORT(ARRAY_AGG(DISTINCT f.tx_sig), 'ASC', 'NULLS LAST') AS front_txs
        FROM back_starts bs
        JOIN bot_swaps f
          ON f.bot = bs.bot AND f.pool = bs.pool
          AND f.token_in  = bs.front_token_in
          AND f.token_out = bs.front_token_out
          AND f.ord_key  >= bs.front_ord_key
          AND f.leader_seq <= bs.front_leader_seq + {max_leaders_apart}
          AND bs.back_start_ord_key IS NOT NULL AND f.ord_key < bs.back_start_ord_key
        GROUP BY bs.front_ord_key, bs.front_slot, bs.front_txidx, bs.front_swix,
                 bs.front_tx, bs.bot, bs.pool, bs.front_program,
                 bs.front_token_in, bs.front_token_out, bs.back_start_ord_key,
                 bs.front_leader_seq
    ),
    -- The next buy after the first sell ends this back leg.
    next_sandwich AS (
        SELECT
            fa.front_ord_key,
            CASE WHEN fa.back_start_ord_key IS NOT NULL
                 THEN nb.ord_key END AS next_sandwich_ord_key
        FROM front_aggs fa
        ASOF LEFT JOIN bot_swaps nb
          ON nb.bot = fa.bot AND nb.pool = fa.pool
          AND nb.token_in  = fa.front_token_in
          AND nb.token_out = fa.front_token_out
          AND nb.ord_key   > fa.back_start_ord_key
    ),
    -- Aggregated back leg: all opposite-direction sells in
    -- (back_start_ord_key .. next_sandwich_ord_key) within
    -- max_leaders_apart leaders of the front.
    split_cutoffs AS (
        SELECT first_open, first_close, min(second_open) AS cutoff
        FROM _position_splits
        GROUP BY first_open, first_close
    ),
    back_aggs AS (
        SELECT
            fa.front_ord_key,
            SUM(CAST(b.amount_in AS DOUBLE) ORDER BY b.ord_key ASC) AS back_amount_in_total,
            SUM(CAST(b.amount_out AS DOUBLE) ORDER BY b.ord_key ASC) AS back_amount_out_total,
            COUNT(*)          AS n_back_legs,
            MAX(b.slot)       AS back_slot,
            ARG_MAX(b.tx_index, b.ord_key)   AS back_txidx,
            ARG_MAX(b.swap_index, b.ord_key) AS back_swix,
            ARG_MAX(b.tx_sig, b.ord_key)     AS back_tx,
            ARG_MAX(b.leader_seq, b.ord_key) AS back_leader_seq,
            LIST_SORT(ARRAY_AGG(DISTINCT b.tx_sig), 'ASC', 'NULLS LAST') AS back_txs,
            -- The first back transaction closes the victim window.
            ARG_MIN(b.slot, b.ord_key)     AS first_back_slot,
            ARG_MIN(b.tx_index, b.ord_key) AS first_back_txidx
        FROM front_aggs fa
        JOIN next_sandwich ns ON ns.front_ord_key = fa.front_ord_key
        LEFT JOIN split_cutoffs sc ON sc.first_open = fa.front_ord_key
                                  AND sc.first_close = fa.back_start_ord_key
        JOIN bot_swaps b
          ON  b.bot = fa.bot AND b.pool = fa.pool
          AND b.token_in  = fa.front_token_out
          AND b.token_out = fa.front_token_in
          AND b.ord_key   >= fa.back_start_ord_key
          AND (sc.cutoff IS NULL OR b.ord_key < sc.cutoff)
          AND (ns.next_sandwich_ord_key IS NULL
               OR b.ord_key < ns.next_sandwich_ord_key)
          AND b.leader_seq <= fa.front_leader_seq + {max_leaders_apart}
        GROUP BY fa.front_ord_key
    ),
    front_back AS (
        SELECT
            fa.front_slot, fa.front_txidx, fa.front_swix, fa.front_tx,
            fa.bot AS bot_front, fa.bot AS bot_back,
            fa.pool, fa.front_program,
            fa.front_token_in, fa.front_token_out,
            fa.front_amount_in_total  AS front_amount_in,
            fa.front_amount_out_total AS front_amount_out,
            ba.back_slot, ba.back_txidx, ba.back_swix, ba.back_tx,
            ba.back_amount_in_total  AS back_amount_in,
            ba.back_amount_out_total AS back_amount_out,
            CAST(ba.back_slot - fa.front_slot AS BIGINT) * 1000000
                + (ba.back_txidx - fa.front_txidx) AS width_score,
            FALSE AS is_evasive,
            CAST(NULL AS DOUBLE) AS linking_transfer_amount,
            fa.n_front_legs, ba.n_back_legs,
            CAST(ba.back_leader_seq - fa.front_leader_seq AS BIGINT) AS leaders_apart,
            fa.front_txs, ba.back_txs,
            ba.back_amount_in_total / fa.front_amount_out_total AS back_fill_ratio,
            ba.first_back_slot, ba.first_back_txidx,
            -- Profit compares the original input with proceeds inside the pairing window.
            (ba.back_amount_out_total > fa.front_amount_in_total) AS is_profitable
        FROM front_aggs fa
        JOIN back_aggs ba ON ba.front_ord_key = fa.front_ord_key
        WHERE ba.back_amount_in_total <= fa.front_amount_out_total * {amount_match_hi}
          AND ba.back_amount_in_total >= fa.front_amount_out_total * {amount_match_lo}
          AND (fa.front_token_in != '{WSOL_MINT}' OR fa.front_amount_in_total >= {min_front_wsol})
    )
    SELECT * FROM front_back
    """

    # Transfer-linked legs join a front swap to a back swap by a second wallet.
    evasive_sql = common_prefix + f"""
    front_back AS (
        SELECT
            f.slot AS front_slot, CAST(f.tx_index AS BIGINT) AS front_txidx,
            CAST(f.swap_index AS BIGINT) AS front_swix, f.tx_sig AS front_tx,
            f.trader AS bot_front, b.trader AS bot_back,
            f.pool, f.program AS front_program,
            f.token_in AS front_token_in, f.token_out AS front_token_out,
            f.amount_in AS front_amount_in, f.amount_out AS front_amount_out,
            b.slot AS back_slot, CAST(b.tx_index AS BIGINT) AS back_txidx,
            CAST(b.swap_index AS BIGINT) AS back_swix, b.tx_sig AS back_tx,
            b.amount_in AS back_amount_in, b.amount_out AS back_amount_out,
            CAST(b.slot - f.slot AS BIGINT) * 1000000
                + (CAST(b.tx_index AS BIGINT) - CAST(f.tx_index AS BIGINT)) AS width_score,
            TRUE AS is_evasive,
            t.amount AS linking_transfer_amount,
            CAST(1 AS BIGINT) AS n_front_legs,
            CAST(1 AS BIGINT) AS n_back_legs,
            CAST(b.leader_seq - f.leader_seq AS BIGINT) AS leaders_apart,
            [f.tx_sig] AS front_txs,
            [b.tx_sig] AS back_txs,
            b.amount_in / f.amount_out AS back_fill_ratio,
            b.slot AS first_back_slot, CAST(b.tx_index AS BIGINT) AS first_back_txidx,
            (b.amount_out > f.amount_in) AS is_profitable
        FROM ok_swaps f
        JOIN ok_transfers t
          ON  t.tx_sig = f.tx_sig
          AND t.mint   = f.token_out
          AND t.sender_owner    = f.trader
          AND t.recipient_owner != f.trader
          AND t.amount >= f.amount_out * {transfer_match_lo}
          AND t.amount <= f.amount_out * {transfer_match_hi}
        JOIN ok_swaps b
          ON  b.pool      = f.pool
          AND b.token_in  = f.token_out
          AND b.token_out = f.token_in
          AND b.trader    = t.recipient_owner       -- B = transfer recipient
          AND ( b.slot > f.slot
             OR (b.slot = f.slot AND b.tx_index > f.tx_index)
             OR (b.slot = f.slot AND b.tx_index = f.tx_index AND b.swap_index > f.swap_index) )
          AND b.leader_seq <= f.leader_seq + {max_leaders_apart}
          AND f.tx_sig != b.tx_sig
          AND f.amount_out > 0
          AND b.amount_in  <= f.amount_out * {amount_match_hi}
          AND b.amount_in  >= f.amount_out * {amount_match_lo}
        WHERE f.slot BETWEEN {leg_lo} AND {leg_hi}
          -- Economic-materiality floor (same as vanilla branch).
          AND (f.token_in != '{WSOL_MINT}' OR f.amount_in >= {min_front_wsol})
    )
    SELECT * FROM front_back
    """

    victim_harm_filter = ""
    if require_victim_harm:
        victim_harm_filter = (
            "AND v.amount_in * c.front_amount_out > v.amount_out * c.front_amount_in"
        )

    # Combined pipeline: UNION ALL, then for each (front_tx, front_swix) pick
    # the closest back leg (smallest width_score). Use chain positions and
    # candidate fields to settle ties across both branches and all pools.
    candidate_sql = f"""
        ({vanilla_sql})
        UNION ALL
        ({evasive_sql})
    """
    if _guard_fast_asof:
        try:
            _materialize_pool_batched_candidates(con, candidate_sql, swap_rows, scoped_transfers)
        except _TotalTransferCountExceeded:
            # This guard fires during batch planning, before any candidates are written.
            # Each surviving transfer must match a possible front and a recipient sale.
            front_match = "AND s.trader = t.sender_owner"
            if scoped_transfers is None or scoped_transfers.count(front_match) != 1:
                raise
            restricted = scoped_transfers.replace(front_match, f"""
                {front_match}
                AND s.slot BETWEEN {leg_lo} AND {leg_hi}
                AND s.amount_out > 0
                AND (s.token_in != '{WSOL_MINT}' OR s.amount_in >= {min_front_wsol})
                AND t.amount >= s.amount_out * {transfer_match_lo}
                AND t.amount <= s.amount_out * {transfer_match_hi}""")
            restricted += """
                AND EXISTS (SELECT 1 FROM _ok_swaps b
                            WHERE b.trader = t.recipient_owner AND b.token_in = t.mint)
            """
            _materialize_pool_batched_candidates(con, candidate_sql, swap_rows, restricted)
        candidate_sql = "SELECT * FROM _guarded_asof_pairs"

    victim_source = "classified_valid c"
    slot_key = ""
    if _guard_fast_asof:
        expanded_rows, longest = con.execute("""
            SELECT coalesce(sum(span), 0), coalesce(max(span), 0)
            FROM (SELECT greatest(0, first_back_slot::BIGINT - front_slot::BIGINT + 1) AS span
                  FROM _guarded_asof_pairs)
        """).fetchone()
        if expanded_rows <= 3_025_000 and longest <= 128:
            victim_source = """(
                SELECT c.*, unnest(range(c.front_slot::BIGINT, c.first_back_slot::BIGINT + 1)) AS eligible_slot
                FROM classified_valid c
            ) c"""
            slot_key = "v.slot = c.eligible_slot AND "

    classified_sql = f"""
    WITH all_pairs AS (
        {candidate_sql}
    ),
    front_back_pairs AS (
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY front_tx, front_swix
                ORDER BY width_score ASC NULLS LAST,
                         back_slot ASC, back_txidx ASC, back_swix ASC,
                         ROW(back_tx, front_slot, front_txidx, pool, bot_front, bot_back,
                             front_program, front_token_in, front_token_out,
                             first_back_slot, first_back_txidx, is_evasive,
                             linking_transfer_amount, n_front_legs, n_back_legs, leaders_apart,
                             front_amount_in, front_amount_out, back_amount_in, back_amount_out,
                             front_txs, back_txs, back_fill_ratio, is_profitable) ASC
            ) AS rn
            FROM all_pairs
        ) WHERE rn = 1
    ),
    classified AS (
        SELECT *,
            back_slot - front_slot AS slots_apart,
            -- Cross-slot transaction distance needs a separate block census.
            CASE WHEN back_slot = front_slot
                 THEN back_txidx - front_txidx END AS txs_apart
        FROM front_back_pairs
    ),
    -- Collect attack legs before deciding which candidates have victims.
    leg_txs AS (
        SELECT DISTINCT tx FROM (
            SELECT UNNEST(front_txs) AS tx FROM classified
            UNION ALL SELECT UNNEST(back_txs) AS tx FROM classified
        )
    ),
    protected_openings AS (
        SELECT s.tx_sig, s.trader, s.pool FROM _ok_swaps s
        JOIN (SELECT first_open AS ord FROM _position_splits UNION SELECT second_open FROM _position_splits) p
          ON s.slot::BIGINT * 1000000000 + s.tx_index::BIGINT * 1000 + s.swap_index = p.ord
    ),
    claims AS (
        SELECT front_tx, front_swix, front_slot, front_txidx, first_back_slot, first_back_txidx,
               front_token_in, front_token_out, bot_front, bot_back, pool, unnest(back_txs) AS exit_tx
        FROM classified
    ),
    disputed AS (
        SELECT c.* FROM claims c JOIN protected_openings p
          ON p.tx_sig = c.exit_tx AND p.trader = c.bot_back AND p.pool = c.pool
    ),
    unwitnessed AS (
        SELECT c.front_tx, c.front_swix, c.exit_tx FROM disputed c
        WHERE NOT EXISTS (
            SELECT 1 FROM _ok_swaps v WHERE v.pool = c.pool
              AND v.token_in = c.front_token_in AND v.token_out = c.front_token_out
              AND v.trader NOT IN (c.bot_front, c.bot_back)
              AND (v.slot, v.tx_index) > (c.front_slot, c.front_txidx)
              AND (v.slot, v.tx_index) < (c.first_back_slot, c.first_back_txidx)
        )
    ),
    back_claims AS (
        SELECT c.* FROM claims c ANTI JOIN unwitnessed u USING (front_tx, front_swix, exit_tx)
    ),
    front_legs AS (
        SELECT front_tx, front_swix, bot_front, pool, front_slot, front_txidx,
               unnest(front_txs) AS leg_tx
        FROM classified
    ),
    excluded_fronts AS (
        SELECT DISTINCT f.front_tx, f.front_swix
        FROM front_legs f SEMI JOIN back_claims b
          ON b.exit_tx = f.leg_tx AND b.bot_back = f.bot_front AND b.pool = f.pool
          AND (b.front_slot, b.front_txidx) < (f.front_slot, f.front_txidx)
    ),
    classified_valid AS (
        SELECT c.* FROM classified c ANTI JOIN excluded_fronts e
          ON c.front_tx IS NOT DISTINCT FROM e.front_tx
          AND c.front_swix IS NOT DISTINCT FROM e.front_swix
    )
    """
    combined_sql = f"""
    {classified_sql},
    victims AS (
        SELECT
            c.front_tx, c.front_swix, c.back_tx, c.front_slot, c.back_slot,
            c.front_txidx, c.back_txidx, c.bot_front, c.bot_back,
            c.pool, c.front_program,
            c.front_token_in, c.front_token_out,
            c.slots_apart, c.txs_apart, c.width_score,
            c.front_amount_in, c.front_amount_out, c.back_amount_in, c.back_amount_out,
            c.is_evasive, c.linking_transfer_amount,
            c.n_front_legs, c.n_back_legs, c.is_profitable,
            c.leaders_apart, c.front_txs, c.back_txs, c.back_fill_ratio,
            v.tx_sig AS victim_tx, v.trader AS victim_address,
            v.slot AS victim_slot, v.tx_index AS victim_txidx, v.swap_index AS victim_swix,
            v.amount_in AS victim_amount_in
        FROM {victim_source}
        JOIN _ok_swaps v
          ON {slot_key}v.pool = c.pool
          AND v.token_in  = c.front_token_in
          AND v.token_out = c.front_token_out
          AND v.trader NOT IN (c.bot_front, c.bot_back)
          -- MATERIAL: victim is at least victim_floor of the front size.
          AND v.amount_in >= c.front_amount_in * {victim_floor}
          -- A harmed victim pays more input per output token than the front.
          {victim_harm_filter}
          -- Compare transaction positions between the front and first back.
          AND (v.slot > c.front_slot
               OR (v.slot = c.front_slot AND v.tx_index > c.front_txidx))
          AND (v.slot < c.first_back_slot
               OR (v.slot = c.first_back_slot AND v.tx_index < c.first_back_txidx))
        -- A transaction used as an attack leg cannot be a victim.
        ANTI JOIN leg_txs lt ON lt.tx = v.tx_sig
    )
    -- The selected candidate is constant for each front swap.
    SELECT
        ANY_VALUE(front_tx) AS front_tx, ANY_VALUE(back_tx) AS back_tx,
        ANY_VALUE(front_slot) AS front_slot, ANY_VALUE(back_slot) AS back_slot,
        ANY_VALUE(slots_apart) AS slots_apart, ANY_VALUE(txs_apart) AS txs_apart,
        ANY_VALUE(bot_front) AS bot_front, ANY_VALUE(bot_back) AS bot_back,
        ANY_VALUE(pool) AS pool, ANY_VALUE(front_program) AS front_program,
        ANY_VALUE(front_token_in) AS front_token_in, ANY_VALUE(front_token_out) AS front_token_out,
        -- Adjacent legs; label_bundle_tight extends tight to whole bundles.
        CASE WHEN ANY_VALUE(slots_apart) > 0 THEN 'cross_slot_wide'
             WHEN ANY_VALUE(txs_apart) = 2 THEN 'tight'
             ELSE 'within_slot_wide' END AS sandwich_type,
        ANY_VALUE(width_score) AS width_score,
        ANY_VALUE(front_amount_in) AS front_amount_in, ANY_VALUE(front_amount_out) AS front_amount_out,
        ANY_VALUE(back_amount_in) AS back_amount_in, ANY_VALUE(back_amount_out) AS back_amount_out,
        COUNT(DISTINCT victim_tx) AS victim_count,
        COUNT(DISTINCT victim_address) AS unique_victims,
        LIST_SORT(ARRAY_AGG(DISTINCT victim_tx), 'ASC', 'NULLS LAST') AS victim_txs,
        LIST_SORT(ARRAY_AGG(DISTINCT victim_address), 'ASC', 'NULLS LAST') AS victim_addresses,
        SUM(CAST(victim_amount_in AS DOUBLE)
            ORDER BY victim_slot ASC, victim_txidx ASC, victim_swix ASC) AS total_victim_amount_in,
        ANY_VALUE(back_amount_out - front_amount_in) AS bot_profit_token_in,
        ANY_VALUE(is_evasive) AS is_evasive,
        ANY_VALUE(linking_transfer_amount) AS linking_transfer_amount,
        ANY_VALUE(n_front_legs) AS n_front_legs, ANY_VALUE(n_back_legs) AS n_back_legs,
        ANY_VALUE(is_profitable) AS is_profitable,
        ANY_VALUE(leaders_apart) AS leaders_apart,
        ANY_VALUE(front_txs) AS front_txs, ANY_VALUE(back_txs) AS back_txs,
        ANY_VALUE(back_fill_ratio) AS back_fill_ratio
    FROM victims
    WHERE front_slot BETWEEN {slot_lo} AND {slot_hi}
    GROUP BY front_tx, front_swix
    HAVING COUNT(DISTINCT victim_tx) >= {victim_count}
    """

    n_before = con.execute(f"SELECT COUNT(*) FROM {output_table}").fetchone()[0]
    n_evasive_before = con.execute(f"SELECT COUNT(*) FROM {output_table} WHERE is_evasive").fetchone()[0]
    ins_cols = ", ".join(_OUTPUT_COLUMNS)
    con.execute(f"INSERT INTO {output_table} ({ins_cols}) {combined_sql}")
    n_after = con.execute(f"SELECT COUNT(*) FROM {output_table}").fetchone()[0]
    n_evasive_after = con.execute(f"SELECT COUNT(*) FROM {output_table} WHERE is_evasive").fetchone()[0]
    if _guard_fast_asof:
        con.execute("DROP TABLE _guarded_asof_pairs")
    con.execute("DROP TABLE IF EXISTS _position_splits")
    con.execute("DROP TABLE IF EXISTS _ok_swaps")
    con.execute("DROP TABLE IF EXISTS _ok_transfers")
    con.execute("DROP TABLE IF EXISTS _leader_seq_map")
    n_added = n_after - n_before
    n_evasive_added = n_evasive_after - n_evasive_before
    n_vanilla_added = n_added - n_evasive_added
    return n_vanilla_added, n_evasive_added


def label_bundle_tight(con, output_table, slot_lo, slot_hi, chunk_slots=1_000_000):
    """Relabel same-slot sandwiches as tight when every transaction between
    front_tx and back_tx is a leg or victim of a sandwich with the same
    (front_tx, back_tx)."""
    n = 0
    for lo in range(slot_lo, slot_hi + 1, chunk_slots):
        hi = min(lo + chunk_slots - 1, slot_hi)
        n += con.execute(f"""
            UPDATE {output_table} AS t SET sandwich_type = 'tight'
            FROM (
                WITH members AS (
                    SELECT DISTINCT front_tx, back_tx, front_slot, tx
                    FROM {output_table},
                         UNNEST(list_concat(victim_txs, front_txs, back_txs)) AS u(tx)
                    WHERE front_slot BETWEEN {lo} AND {hi} AND sandwich_type = 'within_slot_wide'
                ),
                pos AS (
                    SELECT DISTINCT m.front_tx, m.back_tx, m.tx, s.tx_index
                    FROM members m
                    JOIN swaps s ON s.slot = m.front_slot AND s.tx_sig = m.tx
                    WHERE s.slot BETWEEN {lo} AND {hi}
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
              AND t.front_slot BETWEEN {lo} AND {hi}
        """).fetchone()[0]
    return n


def prepare_run(con, args, config):
    settings = f"{args.namespace}._solana_detection_settings"
    con.execute("BEGIN")
    try:
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {settings} (
                runs_table VARCHAR PRIMARY KEY,
                output_table VARCHAR UNIQUE NOT NULL,
                config VARCHAR NOT NULL
            )
        """)
        bindings = con.execute(f"""
            SELECT runs_table, output_table, config FROM {settings}
            WHERE runs_table IN (?, ?) OR output_table IN (?, ?)
        """, [args.runs_table, args.output_table, args.runs_table, args.output_table]).fetchall()
        if any(b[:2] != (args.runs_table, args.output_table) for b in bindings):
            raise ValueError("Use a separate output table and chunk ledger for each detection run.")
        if bindings and not args.redo:
            try:
                con.execute(f"SELECT slot_lo,slot_hi,n_vanilla,n_evasive FROM {args.runs_table} LIMIT 0")
            except duckdb.CatalogException:
                raise ValueError("The ledger for the saved run is missing.") from None
        init_runs_table(con, args.runs_table)
        if args.redo:
            con.execute(f"DELETE FROM {args.runs_table}")
            con.execute(f"DELETE FROM {settings} WHERE runs_table = ?", [args.runs_table])
            init_output_table(con, args.output_table)
            bindings = []

        try:
            populated = con.execute(
                f"SELECT EXISTS (SELECT 1 FROM {args.output_table})"
            ).fetchone()[0]
        except duckdb.CatalogException:
            if bindings:
                raise ValueError("The output table for the saved run is missing.") from None
            init_output_table(con, args.output_table)
            populated = False

        if bindings:
            if bindings[0][2] != config:
                raise ValueError("Detection settings differ from the saved run. Use fresh output and ledger tables or --redo.")
        else:
            has_checkpoints = con.execute(
                f"SELECT EXISTS (SELECT 1 FROM {args.runs_table})"
            ).fetchone()[0]
            if populated or has_checkpoints:
                raise ValueError("Existing rows or checkpoints have no deterministic run settings. Use fresh output and ledger tables or --redo.")
            con.execute(f"INSERT INTO {settings} VALUES (?, ?, ?)",
                        [args.runs_table, args.output_table, config])
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise


def qualify_output_tables(con, args, parser):
    catalog = con.execute("SELECT current_database()").fetchone()[0]
    args.catalog = '"' + catalog.replace('"', '""') + '"'
    tables = []
    for name in (args.output_table, args.runs_table):
        parts = name.casefold().split(".")
        if len(parts) == 3:
            named_catalog, schema, table = parts
            if named_catalog != catalog.casefold():
                parser.error("output and ledger must be in the writable database")
        elif len(parts) == 2 and parts[0] != catalog.casefold():
            schema, table = parts
        else:
            schema, table = "main", parts[-1]
        tables.append((schema, table))
    output, ledger = tables
    if output[0] != ledger[0] or output == ledger:
        parser.error("output and ledger must be different tables in the same schema")
    if "_solana_detection_settings" in (output[1], ledger[1]):
        parser.error("choose a different output or ledger table name")
    if (not args.attach_swaps_db and output[0] == "main"
            and {output[1], ledger[1]} & {"swaps", "token_transfers", "slot_leaders"}):
        parser.error("output and ledger must be separate from the source tables")
    args.namespace = f'{args.catalog}."{output[0]}"'
    args.output_table = f'{args.namespace}."{output[1]}"'
    args.runs_table = f'{args.namespace}."{ledger[1]}"'


def attach_source(con, source):
    catalog = con.execute("SELECT current_database()").fetchone()[0]
    alias = "solana_source" if catalog.casefold() != "solana_source" else "solana_input"
    quoted = source.replace("'", "''")
    con.execute(f"ATTACH '{quoted}' AS {alias} (READ_ONLY)")
    con.execute(f"USE {alias}")


def source_identity(path):
    def identity(name):
        stat = os.stat(name)
        return [name, stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns]
    source = identity(path)
    try:
        wal = identity(path + ".wal")
    except FileNotFoundError:
        wal = None
    return source, wal


def chunk_worker(pipe, source, snapshot, scratch, config, detector_args, code_digest):
    """Keep one read-only corpus connection and a private DuckDB engine per worker."""
    parent = multiprocessing.parent_process()

    def stop_with_parent():
        parent.join()
        os._exit(1)

    threading.Thread(target=stop_with_parent, daemon=True).start()
    try:
        if hashlib.sha256(Path(__file__).read_bytes()).digest() != code_digest:
            raise RuntimeError("Detector file changed since the coordinator started")
        config = dict(config, temp_directory=str(scratch / f"spill-{os.getpid()}"))
        with duckdb.connect(config=config) as con:
            attach_source(con, source)
            if source_identity(source) != snapshot:
                raise RuntimeError("Attached corpus or WAL changed")
            init_output_table(con, "memory.main.output_schema")
            con.execute("CREATE TEMP TABLE _detected_chunk AS FROM memory.main.output_schema LIMIT 0")
            stage = "temp.main._detected_chunk"
            while job := pipe.recv():
                lo, hi = job
                con.execute(f"DELETE FROM {stage}")
                con.execute("BEGIN")
                vanilla, evasive = detect_chunk_guarded(con, lo, hi, stage, **detector_args)
                filename = str(scratch / f"{lo}.parquet")
                con.execute(f"COPY {stage} TO ? (FORMAT PARQUET)", [filename])
                con.execute("COMMIT")
                pipe.send((lo, hi, vanilla, evasive))
    except (EOFError, BrokenPipeError):
        return
    except Exception as exc:
        pipe.send(str(exc))
    finally:
        pipe.close()


def scratch_prefix(database):
    path = os.fsencode(str(database))
    return ".solana-chunks-" + hashlib.sha256(path).hexdigest()[:16] + "-"


def reclaim_scratch(database, active):
    """The writer owns the DB lock before reclaiming completed or interrupted worker scratch."""
    stat = database.stat()
    identity = {"format": "solana-chunk-work", "db": str(database),
                "device": stat.st_dev, "inode": stat.st_ino}
    if active:
        (active / "owner.json").write_text(json.dumps(identity))
    for path in database.parent.glob(scratch_prefix(database) + "*"):
        if path == active or path.is_symlink() or not path.is_dir():
            continue
        marker = path / "owner.json"
        if marker.is_symlink() or not marker.is_file():
            continue
        try:
            previous = json.loads(marker.read_text())
        except (OSError, ValueError):
            continue
        if previous == identity:
            shutil.rmtree(path)


def check_parallel_resources(directory, scratch, workers, args):
    gib = 1 << 30
    free = shutil.disk_usage(directory).free / gib
    if free < args.min_free_disk_gib:
        raise RuntimeError(f"Free disk {free:.1f} GiB is below {args.min_free_disk_gib:g} GiB")
    available = next(int(line.split()[1]) / (1 << 20) for line in
                     Path("/proc/meminfo").read_text().splitlines() if line.startswith("MemAvailable:"))
    if available < args.min_available_memory_gib:
        raise RuntimeError(f"Available RAM {available:.1f} GiB is below {args.min_available_memory_gib:g} GiB")
    used = 0
    if scratch is not None:
        for entry in scratch.rglob("*"):
            try:
                used += entry.stat().st_blocks * 512
            except FileNotFoundError:
                pass
    if used > 128 * gib:
        raise RuntimeError("Parallel detection scratch exceeded 128 GiB")
    rss = {}
    for pid in [os.getpid(), *workers]:
        try:
            status = Path(f"/proc/{pid}/status").read_text().splitlines()
        except (FileNotFoundError, ProcessLookupError):
            continue
        rss[pid] = next((int(line.split()[1]) / (1 << 20) for line in status if line.startswith("VmRSS:")), 0)
    per_worker = max(1., args.memory_limit_gb * 27 / 16)
    total = max(2., args.workers * args.memory_limit_gb * 18 / 16)
    if sum(rss.values()) > total or any(rss.get(pid, 0) > per_worker for pid in workers):
        raise RuntimeError(f"Detection RSS exceeds the {total:g} GiB aggregate or {per_worker:g} GiB worker limit")


def parallel_chunks(con, args, source, snapshot, pending, detector_args, write_chunk, scratch):
    """Publish complete worker results in source-grid order through a single writer."""
    directory = Path(args.db).resolve().parent
    context = multiprocessing.get_context("spawn")
    config = {"threads": args.threads, "memory_limit": f"{args.memory_limit_gb}GB",
              "max_temp_directory_size": "24GB", "preserve_insertion_order": False,
              "TimeZone": "UTC"}
    digest = hashlib.sha256(Path(__file__).read_bytes()).digest()
    workers = []
    tasks = {}
    ready = {}
    next_job = next_commit = 0
    stopped = threading.Event()
    errors = []

    def monitor():
        while not stopped.wait(0.5):
            try:
                check_parallel_resources(directory, scratch, [p.pid for p, _ in workers], args)
            except Exception as exc:
                errors.append(exc)
                for process, _ in workers:
                    if process.is_alive():
                        process.kill()
                con.interrupt()
                return

    watcher = None
    try:
        for _ in range(min(args.workers, len(pending))):
            pipe, child = context.Pipe()
            process = context.Process(target=chunk_worker, args=(
                child, source, snapshot, scratch, config, detector_args, digest))
            process.daemon = True
            try:
                process.start()
            finally:
                child.close()
            workers.append((process, pipe))
        watcher = threading.Thread(target=monitor, daemon=True)
        watcher.start()
        while next_commit < len(pending):
            for process, pipe in workers:
                if not process.is_alive() and not pipe.poll():
                    raise RuntimeError(f"Worker {process.pid} exited with status {process.exitcode}")
                if pipe.poll():
                    try:
                        message = pipe.recv()
                    except EOFError:
                        raise RuntimeError(f"Worker {process.pid} exited with status {process.exitcode}") from None
                    if isinstance(message, str):
                        raise RuntimeError(f"Worker {process.pid}: {message}")
                    i = tasks.pop(pipe)
                    if message[:2] != pending[i]:
                        raise RuntimeError("Worker returned a different slot range")
                    ready[i] = message
                if (pipe not in tasks and next_job < len(pending)
                        and next_job < next_commit + 2 * args.workers):
                    pipe.send(pending[next_job])
                    tasks[pipe] = next_job
                    next_job += 1
            while next_commit in ready:
                lo, hi, vanilla, evasive = ready.pop(next_commit)
                output = scratch / f"{lo}.parquet"
                count = con.execute("""SELECT count(*) FILTER (WHERE NOT is_evasive),
                           count(*) FILTER (WHERE is_evasive),
                           count(*) FILTER (WHERE is_evasive IS NULL OR front_slot IS NULL
                                           OR front_slot NOT BETWEEN ? AND ?)
                        FROM read_parquet(?)""", [lo, hi, str(output)]).fetchone()
                if count != (vanilla, evasive, 0):
                    raise RuntimeError("Worker row ownership or candidate counts differ")
                write_chunk(next_commit, lo, hi, "read_parquet(?)", [str(output)], (vanilla, evasive))
                output.unlink()
                next_commit += 1
            if tasks:
                multiprocessing.connection.wait(tasks, timeout=.25)
        for _, pipe in workers:
            pipe.send(None)
        for process, _ in workers:
            process.join(10)
            if process.exitcode != 0:
                raise RuntimeError(f"Worker {process.pid} did not exit cleanly")
    finally:
        stopped.set()
        if watcher:
            watcher.join()
        for process, pipe in workers:
            pipe.close()
            if process.is_alive():
                process.kill()
            process.join()
        if errors:
            raise errors[0]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True)
    ap.add_argument("--output-table", default="sandwiches_raw")
    ap.add_argument("--chunk-slots", type=int, default=1_000_000)
    ap.add_argument("--memory-limit-gb", type=float, default=16.0)
    ap.add_argument("--threads", type=int, default=4, help="DuckDB threads per detector worker.")
    ap.add_argument("--workers", type=int, choices=(1, 2, 3),
                    help="Independent chunk workers. Defaults to three with a separate corpus and one in place.")
    ap.add_argument("--min-free-disk-gib", type=float, default=1.,
                    help="Free disk reserve for parallel detection, in GiB.")
    ap.add_argument("--min-available-memory-gib", type=float, default=1.,
                    help="Available host RAM reserve for parallel detection, in GiB.")
    ap.add_argument("--max-leaders-apart", type=int, default=2,
                    help="Maximum leader changes between the front and back legs.")
    ap.add_argument("--slot-margin", type=int, default=32,
                    help="Context in raw slots for the leader and leg lookups.")
    ap.add_argument("--amount-match-lo", type=float, default=0.99,
                    help="Minimum fraction sold back within the pairing window. Use 0.5 for staged exits.")
    ap.add_argument("--amount-match-hi", type=float, default=1.01)
    ap.add_argument("--transfer-match-lo", type=float, default=0.95)
    ap.add_argument("--transfer-match-hi", type=float, default=1.05)
    ap.add_argument("--victim-count", type=int, default=1)
    ap.add_argument("--victim-floor", type=float, default=0.01,
                    help="Minimum victim size as a fraction of the aggregated front size.")
    ap.add_argument("--no-victim-harm", action="store_true",
                    help="Include victims that did not receive a worse price than the front leg.")
    ap.add_argument("--min-front-wsol", type=float, default=0.01,
                    help="Minimum size in SOL for WSOL-paying fronts.")
    ap.add_argument("--start-slot", type=int)
    ap.add_argument("--end-slot", type=int)
    ap.add_argument("--last-front-slot", type=int,
                    help="Optional inclusive cutoff for emitted fronts within the scan window.")
    ap.add_argument("--redo", action="store_true",
                    help="Reset the selected output table and chunk ledger.")
    ap.add_argument("--runs-table", default=DEFAULT_RUNS_TABLE,
                    help="Chunk ledger paired with the output table.")
    ap.add_argument("--attach-swaps-db", default=None,
                    help="Read swaps, transfers and leaders from this separate database.")
    args = ap.parse_args()

    if args.chunk_slots < 1 or args.threads < 1 or not math.isfinite(args.memory_limit_gb) or args.memory_limit_gb <= 0:
        ap.error("chunk size, threads and memory must be positive")
    for name in (args.output_table, args.runs_table):
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){0,2}", name) is None:
            ap.error("output and ledger names must be SQL identifiers")
    source = os.path.realpath(args.attach_swaps_db) if args.attach_swaps_db else None
    if source:
        if not os.path.isfile(source):
            ap.error(f"corpus database does not exist: {source}")
        if os.path.realpath(args.db) == source or (
            os.path.exists(args.db) and os.path.samefile(args.db, source)
        ):
            ap.error("the writable database and attached corpus must be different files")
    elif not os.path.isfile(args.db):
        ap.error(f"database does not exist: {args.db}")
    args.workers = args.workers or (3 if source and Path("/proc/meminfo").is_file() else 1)
    if any(not math.isfinite(v) or v < 0 for v in (args.min_free_disk_gib, args.min_available_memory_gib)):
        ap.error("RAM and disk reserves must be finite and nonnegative")
    if args.workers > 1:
        if source is None:
            ap.error("parallel detection requires --attach-swaps-db CORPUS and a separate writable --db OUTPUT")
        if not Path("/proc/meminfo").is_file():
            ap.error("parallel resource monitoring requires Linux procfs; use --workers 1 here")
        def terminate(signum, frame):
            raise SystemExit(128 + signum)
        signal.signal(signal.SIGTERM, terminate)
    snapshot = source_identity(source) if source else None
    database = Path(args.db).resolve()
    with ExitStack() as stack:
        config = {"threads": args.threads, "memory_limit": f"{args.memory_limit_gb}GB",
                  "max_temp_directory_size": "24GB", "preserve_insertion_order": False,
                  "TimeZone": "UTC"}
        scratch = None
        if args.workers > 1:
            scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(
                prefix=scratch_prefix(database), dir=database.parent)))
            config.update(threads=min(2, args.threads), memory_limit=f"{min(2, args.memory_limit_gb)}GB",
                          temp_directory=str(scratch / "writer-spill"), max_temp_directory_size="4GB")
        con = stack.enter_context(duckdb.connect(args.db, config=config))
        reclaim_scratch(database, scratch)
        if args.workers > 1:
            check_parallel_resources(database.parent, scratch, [], args)
        qualify_output_tables(con, args, ap)
        if source:
            attach_source(con, source)
            if source_identity(source) != snapshot:
                raise RuntimeError("Input database or WAL changed during attachment")
        if args.start_slot is None or args.end_slot is None:
            first, last = con.execute("SELECT MIN(slot), MAX(slot) FROM swaps").fetchone()
            slot_lo = first if args.start_slot is None else args.start_slot
            slot_hi = last if args.end_slot is None else args.end_slot
        else:
            slot_lo, slot_hi = args.start_slot, args.end_slot
        if slot_lo is None or slot_hi is None or not 0 <= slot_lo <= slot_hi:
            ap.error("select a nonempty range of nonnegative slots")
        last_front = slot_hi if args.last_front_slot is None else args.last_front_slot
        if not slot_lo <= last_front <= slot_hi:
            ap.error("last front slot must be inside the scan window")

        detector_args = {
            "max_leaders_apart": args.max_leaders_apart,
            "slot_margin": args.slot_margin,
            "amount_match_lo": args.amount_match_lo,
            "amount_match_hi": args.amount_match_hi,
            "victim_count": args.victim_count,
            "transfer_match_lo": args.transfer_match_lo,
            "transfer_match_hi": args.transfer_match_hi,
            "victim_floor": args.victim_floor,
            "require_victim_harm": not args.no_victim_harm,
            "min_front_wsol": args.min_front_wsol,
        }
        settings = {
            "detector": "ordered-swaps-tight-boundaries",
            "source": snapshot[0] if snapshot else None,
            "scan_slots": [slot_lo, slot_hi],
            "last_front": last_front,
            "chunk_slots": args.chunk_slots,
            "detector_args": detector_args,
        }
        if snapshot and snapshot[1]:
            settings["source_wal"] = snapshot[1]
        prepare_run(con, args, json.dumps(settings, sort_keys=True))
        run_chunks(con, args, slot_lo, slot_hi, last_front, detector_args, source, snapshot, scratch)
        if source and source_identity(source) != snapshot:
            raise RuntimeError("Input database or WAL changed during detection")


def run_chunks(con, args, slot_lo, slot_hi, last_front, detector_args, source=None, snapshot=None, scratch=None):
    chunks = [(lo, min(lo + args.chunk_slots - 1, slot_hi))
              for lo in range(slot_lo, slot_hi + 1, args.chunk_slots)]
    ledger = con.execute(f"SELECT slot_lo, slot_hi, n_vanilla, n_evasive FROM {args.runs_table}").fetchall()
    counts = {(lo, hi): (vanilla, evasive) for lo, hi, vanilla, evasive in ledger}
    done = set(counts)
    if (len(ledger) != len(done) or not done.issubset(chunks)
            or any(v is None or e is None for v, e in counts.values())):
        raise ValueError("Chunk ledger differs from the saved detection grid")
    persisted = con.execute(f"""
        SELECT CASE WHEN front_slot BETWEEN ? AND ?
                    THEN ? + ((front_slot - ?) // ?) * ? END AS slot_lo,
               count(*) FILTER (WHERE NOT is_evasive), count(*) FILTER (WHERE is_evasive), count(*)
        FROM {args.output_table} GROUP BY 1
    """, [slot_lo, last_front, slot_lo, slot_lo, args.chunk_slots, args.chunk_slots]).fetchall()
    for lo, v, e, n in persisted:
        pair = None if lo is None else counts.get((lo, min(lo + args.chunk_slots - 1, slot_hi)))
        if pair is None or n != v + e or v > pair[0] or e > pair[1]:
            raise ValueError("Stored detections lack matching committed chunk counts")

    pending = [chunk for chunk in chunks if chunk not in done]
    cols = ", ".join(_OUTPUT_COLUMNS)
    stage = "temp.main._detected_chunk"
    venue_predicate = exclusion_sql("front_program")
    checkpoint = f"CHECKPOINT {args.catalog}"
    print(f"Scanning slots {slot_lo:,}–{slot_hi:,}: {len(done):,} committed, {len(pending):,} pending.", flush=True)
    started = time.monotonic()

    def write_chunk(i, lo, hi, relation, params, counts=None):
        if source and source_identity(source) != snapshot:
            raise RuntimeError("Input database or WAL changed during detection")
        con.execute("BEGIN")
        try:
            if counts is None:
                counts = detect_chunk_guarded(con, lo, hi, stage, **detector_args)
            vanilla, evasive = counts
            retained = con.execute(f"""
                INSERT INTO {args.output_table} ({cols})
                SELECT {cols} FROM {relation}
                WHERE front_slot <= ? AND {venue_predicate}
            """, [*params, last_front]).fetchone()[0]
            con.execute(f"""
                INSERT INTO {args.runs_table} (slot_lo, slot_hi, n_vanilla, n_evasive)
                VALUES (?, ?, ?, ?)
            """, [lo, hi, vanilla, evasive])
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
        if (i + 1) % 10 == 0:
            con.execute(checkpoint)
        print(f"[{i + 1:,}/{len(pending):,}] slots {lo:,}–{hi:,}: "
              f"{vanilla + evasive:,} candidates, {retained:,} retained; "
              f"elapsed {time.monotonic() - started:.1f}s", flush=True)

    if args.workers > 1 and pending:
        parallel_chunks(con, args, source, snapshot, pending, detector_args, write_chunk, scratch)
    elif pending:
        con.execute(f"CREATE TEMP TABLE _detected_chunk AS SELECT {cols} FROM {args.output_table} LIMIT 0")
        for i, (lo, hi) in enumerate(pending):
            con.execute(f"DELETE FROM {stage}")
            write_chunk(i, lo, hi, stage, [])
    relabelled = label_bundle_tight(con, args.output_table, slot_lo, last_front)
    print(f"Bundle tight: {relabelled:,} within-slot sandwiches relabelled.", flush=True)
    con.execute(checkpoint)


if __name__ == "__main__":
    main()
