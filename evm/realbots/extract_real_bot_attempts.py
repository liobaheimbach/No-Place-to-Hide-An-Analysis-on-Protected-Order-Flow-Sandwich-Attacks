"""Extract landed same-wallet round trips for a roster of bot wallets."""
import argparse
import os
import sys
import time

import duckdb


def build_attempts_sql(swaps_table: str, start_block: int, end_block: int,
                       max_blocks_apart: int = 5, amount_match_lo: float = 0.99,
                       amount_match_hi: float = 1.01,
                       front_end: int = None, front_start: int = None,
                       leg_front_lo: int = None, leg_front_hi: int = None,
                       bots_table: str = "real_bots") -> str:
    """Match round trips using neighboring fronts for leg exclusion and victim ownership."""
    if front_end is None:
        front_end = end_block
    if front_start is None:
        front_start = start_block
    if leg_front_lo is None:
        leg_front_lo = front_start
    if leg_front_hi is None:
        leg_front_hi = front_end
    return f"""
    WITH
    all_swaps AS (
        SELECT * FROM {swaps_table}
        WHERE block >= {start_block} AND block <= {end_block}
    ),
    window_swaps AS (
        SELECT * FROM all_swaps
        WHERE trader IN (SELECT bot FROM {bots_table})
    ),
    -- Exclude transactions that swap in both directions in the same pool.
    roundtrip_txs AS (
        SELECT tx_hash, pool
        FROM all_swaps
        GROUP BY tx_hash, pool
        HAVING COUNT(DISTINCT (token_in, token_out)) > 1
    ),
    bot_pool_directions AS (
        SELECT trader, pool, token_in, token_out
        FROM window_swaps
        GROUP BY trader, pool, token_in, token_out
    ),
    bot_candidates AS (
        SELECT DISTINCT a.trader, a.pool
        FROM bot_pool_directions a
        JOIN bot_pool_directions b
          ON  b.trader = a.trader AND b.pool = a.pool
          AND b.token_in = a.token_out AND b.token_out = a.token_in
    ),
    bot_swaps AS (
        SELECT
            CAST(s.block AS BIGINT)     AS block,
            CAST(s.tx_index AS BIGINT)  AS tx_index,
            CAST(s.evt_index AS BIGINT) AS evt_index,
            s.tx_hash, s.trader AS bot, s.pool, s.version,
            s.token_in, s.token_out, s.amount_in, s.amount_out,
            -- Rank swaps by block, transaction index and event index.
            ROW_NUMBER() OVER (ORDER BY s.block, s.tx_index, s.evt_index) AS ord_key
        FROM bot_candidates bc
        JOIN window_swaps s ON s.trader = bc.trader AND s.pool = bc.pool
    ),
    bot_swaps_lagged AS (
        SELECT *,
               LAG(token_in)  OVER w AS prev_token_in,
               LAG(token_out) OVER w AS prev_token_out,
               LAG(block)     OVER w AS prev_block
        FROM bot_swaps
        WINDOW w AS (PARTITION BY bot, pool ORDER BY ord_key)
    ),
    anchor_fronts AS (
        SELECT block, tx_index, evt_index, tx_hash, bot, pool, version,
               token_in, token_out, amount_in, amount_out, ord_key
        FROM bot_swaps_lagged s
        WHERE s.block BETWEEN {leg_front_lo} AND {leg_front_hi}
          AND s.amount_out > 0
          AND (
              s.prev_token_in IS NULL
           OR s.prev_block < s.block - {max_blocks_apart}
           OR (s.prev_token_in = s.token_out AND s.prev_token_out = s.token_in)
          )
    ),
    back_starts AS (
        SELECT
            af.ord_key AS front_ord_key,
            af.block AS front_block, af.tx_index AS front_txidx,
            af.evt_index AS front_evt, af.tx_hash AS front_tx,
            af.bot, af.pool, af.version AS front_version,
            af.token_in AS front_token_in, af.token_out AS front_token_out,
            MIN(b.ord_key) AS back_start_ord_key
        FROM anchor_fronts af
        LEFT JOIN bot_swaps b
          ON b.bot = af.bot AND b.pool = af.pool
          AND b.token_in  = af.token_out
          AND b.token_out = af.token_in
          AND b.ord_key   > af.ord_key
          AND b.block    <= af.block + {max_blocks_apart}
        GROUP BY af.ord_key, af.block, af.tx_index, af.evt_index, af.tx_hash,
                 af.bot, af.pool, af.version, af.token_in, af.token_out
    ),
    -- Aggregate events per transaction before combining front legs.
    front_leg_tx AS (
        SELECT
            bs.front_ord_key, bs.front_block, bs.front_txidx, bs.front_evt,
            bs.front_tx, bs.bot, bs.pool, bs.front_version,
            bs.front_token_in, bs.front_token_out, bs.back_start_ord_key,
            f.tx_hash        AS leg_tx,
            MIN(f.ord_key)   AS leg_ord_key,
            SUM(f.amount_in)  AS leg_amount_in,
            SUM(f.amount_out) AS leg_amount_out,
            COUNT(*)          AS leg_n_events
        FROM back_starts bs
        JOIN bot_swaps f
          ON f.bot = bs.bot AND f.pool = bs.pool
          AND f.token_in  = bs.front_token_in
          AND f.token_out = bs.front_token_out
          AND f.ord_key  >= bs.front_ord_key
          AND f.block    <= bs.front_block + {max_blocks_apart}
          AND (bs.back_start_ord_key IS NULL OR f.ord_key < bs.back_start_ord_key)
        GROUP BY bs.front_ord_key, bs.front_block, bs.front_txidx, bs.front_evt,
                 bs.front_tx, bs.bot, bs.pool, bs.front_version,
                 bs.front_token_in, bs.front_token_out, bs.back_start_ord_key, f.tx_hash
    ),
    front_aggs AS (
        SELECT
            front_ord_key, front_block, front_txidx, front_evt,
            front_tx, bot, pool, front_version,
            front_token_in, front_token_out, back_start_ord_key,
            SUM(leg_amount_in)  AS front_amount_in_total,
            SUM(leg_amount_out) AS front_amount_out_total,
            COUNT(*)            AS n_front_legs,
            SUM(leg_n_events)   AS front_n_events,
            LIST(leg_tx ORDER BY leg_ord_key) AS front_tx_list
        FROM front_leg_tx
        GROUP BY front_ord_key, front_block, front_txidx, front_evt,
                 front_tx, bot, pool, front_version,
                 front_token_in, front_token_out, back_start_ord_key
    ),
    next_sandwich AS (
        SELECT
            fa.front_ord_key,
            MIN(nb.ord_key) AS next_sandwich_ord_key
        FROM front_aggs fa
        LEFT JOIN bot_swaps nb
          ON nb.bot = fa.bot AND nb.pool = fa.pool
          AND nb.token_in  = fa.front_token_in
          AND nb.token_out = fa.front_token_out
          AND fa.back_start_ord_key IS NOT NULL
          AND nb.ord_key   > fa.back_start_ord_key
        GROUP BY fa.front_ord_key
    ),
    back_leg_tx AS (
        SELECT
            fa.front_ord_key,
            b.tx_hash        AS leg_tx,
            MIN(b.ord_key)   AS leg_ord_key,
            ARG_MIN(b.block,     b.ord_key) AS leg_block,
            ARG_MIN(b.tx_index,  b.ord_key) AS leg_txidx,
            ARG_MIN(b.evt_index, b.ord_key) AS leg_evt,
            SUM(b.amount_in)  AS leg_amount_in,
            SUM(b.amount_out) AS leg_amount_out,
            COUNT(*)          AS leg_n_events
        FROM front_aggs fa
        JOIN next_sandwich ns ON ns.front_ord_key = fa.front_ord_key
        JOIN bot_swaps b
          ON  b.bot = fa.bot AND b.pool = fa.pool
          AND b.token_in  = fa.front_token_out
          AND b.token_out = fa.front_token_in
          AND b.ord_key   >= fa.back_start_ord_key
          AND (ns.next_sandwich_ord_key IS NULL
               OR b.ord_key < ns.next_sandwich_ord_key)
          AND b.block      <= fa.front_block + {max_blocks_apart}
        GROUP BY fa.front_ord_key, b.tx_hash
    ),
    back_aggs AS (
        SELECT
            front_ord_key,
            SUM(leg_amount_in)  AS back_amount_in_total,
            SUM(leg_amount_out) AS back_amount_out_total,
            COUNT(*)            AS n_back_legs,
            SUM(leg_n_events)   AS back_n_events,
            MAX(leg_block)      AS back_block,
            MAX(leg_ord_key)    AS back_end_ord_key,
            ARG_MAX(leg_txidx, leg_ord_key)  AS back_txidx,
            ARG_MAX(leg_evt,   leg_ord_key)  AS back_evt,
            ARG_MAX(leg_tx,    leg_ord_key)  AS back_tx,
            LIST(leg_tx ORDER BY leg_ord_key) AS back_tx_list
        FROM back_leg_tx
        GROUP BY front_ord_key
    ),
    candidate AS (
        SELECT
            fa.front_block, fa.front_txidx, fa.front_evt, fa.front_tx,
            fa.front_ord_key, ba.back_end_ord_key,
            fa.bot, fa.pool, fa.front_version,
            fa.front_token_in, fa.front_token_out,
            fa.front_amount_in_total  AS front_amount_in,
            fa.front_amount_out_total AS front_amount_out,
            ba.back_block, ba.back_txidx, ba.back_evt, ba.back_tx,
            ba.back_amount_in_total  AS back_amount_in,
            ba.back_amount_out_total AS back_amount_out,
            fa.n_front_legs,
            fa.front_tx_list,
            list_filter(ba.back_tx_list, x -> NOT list_contains(fa.front_tx_list, x)) AS back_tx_list,
            len(list_filter(ba.back_tx_list, x -> NOT list_contains(fa.front_tx_list, x))) AS n_back_legs,
            (fa.front_n_events > fa.n_front_legs
             OR ba.back_n_events > len(list_filter(ba.back_tx_list, x -> NOT list_contains(fa.front_tx_list, x)))
            ) AS split_leg,
            (ba.back_amount_out_total - fa.front_amount_in_total) AS bot_profit_token_in,
            (ba.back_amount_out_total >  fa.front_amount_in_total) AS profitable
        FROM front_aggs fa
        JOIN back_aggs ba ON ba.front_ord_key = fa.front_ord_key
        WHERE ba.back_amount_in_total  <= fa.front_amount_out_total * {amount_match_hi}
          AND ba.back_amount_in_total  >= fa.front_amount_out_total * {amount_match_lo}
          AND (ba.back_block > fa.front_block
               OR (ba.back_block = fa.front_block AND ba.back_txidx > fa.front_txidx))
          AND NOT EXISTS (
              SELECT 1 FROM roundtrip_txs rt
              WHERE rt.pool = fa.pool
                AND (list_contains(fa.front_tx_list, rt.tx_hash)
                     OR list_contains(ba.back_tx_list, rt.tx_hash))
          )
    ),
    classified AS (
        SELECT *,
            CASE
                WHEN back_block > front_block        THEN 'cross_block_wide'
                WHEN (back_txidx - front_txidx) = 2  THEN 'tight'
                ELSE                                      'within_block_wide'
            END AS sandwich_type,
            back_block - front_block AS blocks_apart,
            CASE WHEN back_block = front_block
                 THEN back_txidx - front_txidx END AS txs_apart
        FROM candidate
        WHERE n_back_legs > 0
    ),
    -- Exclude all candidate legs in the neighboring windows from victim matching.
    leg_txs AS (
        SELECT DISTINCT UNNEST(front_tx_list) AS tx FROM classified
        UNION
        SELECT DISTINCT UNNEST(back_tx_list)  AS tx FROM classified
    ),
    -- Assign each victim to its tightest bracketing pair for that bot and pool.
    all_memberships AS (
        SELECT
            c.front_tx, c.back_tx, c.pool, c.bot,
            c.front_ord_key, c.back_end_ord_key,
            v.tx_hash AS mtx, v.trader AS mtrader,
            v.amount_in AS m_amount_in, v.amount_out AS m_amount_out
        FROM classified c
        JOIN all_swaps v
          ON  v.pool=c.pool AND v.trader != c.bot
          AND v.token_in=c.front_token_in AND v.token_out=c.front_token_out
          AND NOT EXISTS (SELECT 1 FROM leg_txs lt WHERE lt.tx = v.tx_hash)
          AND (
              (v.block=c.front_block AND v.block=c.back_block
               AND v.tx_index>c.front_txidx AND v.tx_index<c.back_txidx)
           OR (c.back_block>c.front_block AND v.block=c.front_block AND v.tx_index>c.front_txidx)
           OR (c.back_block>c.front_block AND v.block>c.front_block AND v.block<c.back_block)
           OR (c.back_block>c.front_block AND v.block=c.back_block  AND v.tx_index<c.back_txidx)
          )
    ),
    victim_owner AS (
        SELECT mtx, pool, bot,
               ARG_MIN(front_tx, (back_end_ord_key - front_ord_key, front_tx, back_tx)) AS owner_front,
               ARG_MIN(back_tx,  (back_end_ord_key - front_ord_key, front_tx, back_tx)) AS owner_back
        FROM all_memberships
        GROUP BY mtx, pool, bot
    ),
    owned_victim_memberships AS (
        SELECT m.front_tx, m.back_tx, m.pool,
               m.mtx AS victim_tx, m.mtrader AS victim_address,
               m.m_amount_in AS victim_amount_in, m.m_amount_out AS victim_amount_out
        FROM all_memberships m
        JOIN victim_owner vo
          ON  vo.mtx = m.mtx AND vo.pool = m.pool AND vo.bot = m.bot
          AND vo.owner_front = m.front_tx AND vo.owner_back = m.back_tx
    ),
    owned AS (
        SELECT * FROM classified
        WHERE front_block BETWEEN {front_start} AND {front_end}
    ),
    -- Include attempts with zero qualifying intervening transactions.
    victims AS (
        SELECT
            c.*,
            ov.victim_tx, ov.victim_address,
            ov.victim_amount_in, ov.victim_amount_out
        FROM owned c
        LEFT JOIN owned_victim_memberships ov
          ON ov.front_tx = c.front_tx AND ov.back_tx = c.back_tx AND ov.pool = c.pool
    )
    SELECT
        front_tx, back_tx, front_block, back_block, blocks_apart, txs_apart,
        bot, pool, sandwich_type, front_version,
        front_token_in, front_token_out,
        front_amount_in, front_amount_out, back_amount_in, back_amount_out,
        COUNT(DISTINCT victim_tx) AS victim_count,
        COUNT(DISTINCT victim_address) AS unique_victims,
        ARRAY_AGG(DISTINCT victim_tx) FILTER (WHERE victim_tx IS NOT NULL) AS victim_txs,
        ARRAY_AGG(DISTINCT victim_address) FILTER (WHERE victim_address IS NOT NULL) AS victim_addresses,
        SUM(victim_amount_in) AS total_victim_amount_in,
        bot_profit_token_in,
        profitable,
        n_front_legs, n_back_legs, split_leg,
        front_tx_list, back_tx_list
    FROM victims
    GROUP BY ALL
    """


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True)
    ap.add_argument("--output-table", default="real_bot_attempts")
    ap.add_argument("--bots-table", default="real_bots",
                    help="Table with a `bot` column giving the trader universe")
    ap.add_argument("--chunk-blocks", type=int, default=10_000)
    ap.add_argument("--start-block", type=int)
    ap.add_argument("--end-block", type=int)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--memory-limit-gb", type=float, default=16.0)
    ap.add_argument("--max-blocks-apart", type=int, default=5,
                    help="Max blocks between front and back legs (must match run_detection.py)")
    ap.add_argument("--amount-match-lo", type=float, default=0.99,
                    help="lower bound of back/front amount match (must match run_detection.py)")
    ap.add_argument("--amount-match-hi", type=float, default=1.01,
                    help="upper bound of back/front amount match (must match run_detection.py)")
    args = ap.parse_args()

    if not os.path.exists(args.db):
        sys.exit(f"DB not found: {args.db}")

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    con.execute(f"SET memory_limit='{args.memory_limit_gb}GB'")
    con.execute(f"SET threads={args.threads}")

    try:
        n_real = con.execute(f"SELECT COUNT(*) FROM {args.bots_table}").fetchone()[0]
    except Exception:
        sys.exit(f"{args.bots_table} table missing — run build_real_bots.py first.")
    print(f"  {args.bots_table} in DB: {n_real}")
    if n_real == 0:
        sys.exit(f"{args.bots_table} is empty — nothing to extract.")

    lo, hi = con.execute("SELECT MIN(block), MAX(block) FROM swaps").fetchone()
    sb = args.start_block if args.start_block is not None else lo
    eb = args.end_block   if args.end_block   is not None else hi

    print(f"  scanning blocks {sb:,} → {eb:,}")
    print(f"  chunk size: {args.chunk_blocks:,}")

    con.execute(f"DROP TABLE IF EXISTS {args.output_table}")
    schema_sql = build_attempts_sql("swaps", -1, -1, bots_table=args.bots_table)
    con.execute(f"CREATE TABLE {args.output_table} AS {schema_sql}")

    chunks = []
    b = sb
    while b <= eb:
        chunks.append((b, min(b + args.chunk_blocks - 1, eb)))
        b += args.chunk_blocks
    print(f"  total chunks: {len(chunks)}")

    t0 = time.time()
    total = 0
    for i, (clo, chi) in enumerate(chunks, 1):
        t = time.time()
        # Allow neighboring fronts to claim victims across output boundaries.
        mba = args.max_blocks_apart
        scan_lo = max(0, clo - 2 * mba)
        leg_lo = max(0, clo - mba)
        sql = build_attempts_sql("swaps", scan_lo, chi + 2 * mba,
                                  max_blocks_apart=mba,
                                  amount_match_lo=args.amount_match_lo,
                                  amount_match_hi=args.amount_match_hi,
                                  front_start=clo, front_end=chi,
                                  leg_front_lo=leg_lo, leg_front_hi=chi + mba,
                                  bots_table=args.bots_table)
        n_before = con.execute(f"SELECT COUNT(*) FROM {args.output_table}").fetchone()[0]
        con.execute(f"INSERT INTO {args.output_table} {sql}")
        n_after = con.execute(f"SELECT COUNT(*) FROM {args.output_table}").fetchone()[0]
        n_added = n_after - n_before
        total += n_added
        dt = time.time() - t
        elapsed = time.time() - t0
        eta = elapsed * len(chunks) / i - elapsed
        print(f"  [{i}/{len(chunks)}] {clo:,}-{chi:,}: +{n_added:,} in {dt:.1f}s "
              f"(total {total:,} eta {eta:.0f}s)", flush=True)

    print(f"\nDone: {total:,} candidate attempts in {time.time()-t0:.1f}s")
    print(f"  table: {args.output_table}")

    r = con.execute(f"""
        SELECT COUNT(*) total,
               SUM(profitable::INT) profitable,
               SUM((NOT profitable)::INT) unprofitable,
               SUM(CASE WHEN victim_count = 0 THEN 1 ELSE 0 END) no_victim
        FROM {args.output_table}
    """).fetchone()
    if r[0]:
        print(f"  total={r[0]:,}  profitable={r[1]:,} ({r[1]*100/r[0]:.1f}%)  "
              f"unprofitable={r[2]:,} ({r[2]*100/r[0]:.1f}%)  no_victim={r[3]:,} "
              f"({r[3]*100/r[0]:.1f}%)")
    else:
        print("  total=0")


if __name__ == "__main__":
    main()
