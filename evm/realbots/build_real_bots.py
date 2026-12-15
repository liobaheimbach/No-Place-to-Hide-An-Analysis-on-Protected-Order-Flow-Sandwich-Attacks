"""Build bot_stats and real_bots tables for a chain's swaps DB.

real_bots filter, all six chains: profit_rate >= 0.6 AND sw_count >= 100
AND sandwich_density >= 0.25.
Profit is a detection FLAG, not a gate, so the PROFIT gate is a rate (a bot
must MOSTLY succeed, not merely accumulate wins at scale) while DENSITY
counts all sandwich legs over all swap rows (a failed sandwich is
sandwiching activity too).
This excludes opportunistic traders and keeps persistent sandwich bots.

Auto-detects the sandwich table format:
  - EVM detector  -> `sandwiches`     with column `bot`
  - Solana        -> `sandwiches`      with columns `bot_front` and `bot_back`
For Solana we treat each sandwich row as one observation per side and union
front+back bot identifiers when computing per-bot stats.

Use --sandwich-table to run against a different table/view (e.g. sandwiches_only_private).
Output tables are named bot_stats[_suffix] and real_bots[_suffix] where suffix is
derived from the sandwich table name (empty for the default tables).

--private-share-floor F (Ethereum) also requires that at least a share F of each
bot's sandwiches in `sandwiches` have only private victims, read from
sandwich_victim_vis. It defaults to 0.66 for sandwiches_only_private and is off
otherwise.

Usage:
    python build_real_bots.py --db swaps_tron.duckdb
    python build_real_bots.py --db swaps_solana.duckdb
    python build_real_bots.py --db swaps_ethereum.duckdb --sandwich-table sandwiches_only_private
"""
import argparse
import duckdb
import sys
import os
from pathlib import Path
from tempfile import TemporaryDirectory


def detect_schema(con: duckdb.DuckDBPyConnection, sandwich_table: str = None):
    """Return (sandwich_table, kind) where kind is 'evm' or 'solana'."""
    if sandwich_table:
        # Detect kind from columns
        cols = {r[0] for r in con.execute(f"DESCRIBE {sandwich_table}").fetchall()}
        if "bot_front" in cols:
            return sandwich_table, "solana"
        return sandwich_table, "evm"
    tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    if "sandwiches" not in tables:
        sys.exit("No `sandwiches` table found.")
    # Solana rows carry bot_front/bot_back (front and back can be different
    # wallets in an evasive attack); EVM rows carry a single `bot`.
    cols = {r[0] for r in con.execute("DESCRIBE sandwiches").fetchall()}
    return "sandwiches", "solana" if "bot_front" in cols else "evm"


def _table_suffix(sandwich_table: str) -> str:
    """'' for default 'sandwiches', else '_<name>' e.g. '_only_private'."""
    if sandwich_table == "sandwiches":
        return ""
    # strip leading 'sandwiches' prefix if present
    name = sandwich_table
    if name.startswith("sandwiches"):
        name = name[len("sandwiches"):]
    return f"_{name.lstrip('_')}"


def build_evm(con, sandwich_table: str):
    suffix = _table_suffix(sandwich_table)
    print(f"  schema: EVM ({sandwich_table}.bot)")
    print(f"  building bot_stats{suffix} ...")
    con.execute(f"""
        CREATE OR REPLACE TABLE bot_stats{suffix} AS
        WITH swap_counts AS (
            SELECT trader AS bot, COUNT(*) AS total_swaps
            FROM swaps GROUP BY trader
        ),
        sandwich_legs AS (
            SELECT bot, front_tx AS sw_tx FROM {sandwich_table}
            UNION
            SELECT bot, back_tx  AS sw_tx FROM {sandwich_table}
        ),
        sandwich_tx_per_bot AS (
            SELECT bot, COUNT(DISTINCT sw_tx) AS sandwich_txs
            FROM sandwich_legs GROUP BY bot
        ),
        -- PROFITABLE-subset legs, for the diagnostic columns prof_sandwich_txs
        -- and prof_sandwich_density. The real_bots filter below uses the
        -- density over all sandwiches (sandwich_density).
        prof_legs AS (
            SELECT bot, front_tx AS sw_tx FROM {sandwich_table} WHERE bot_profit_token_in > 0
            UNION
            SELECT bot, back_tx  AS sw_tx FROM {sandwich_table} WHERE bot_profit_token_in > 0
        ),
        prof_tx_per_bot AS (
            SELECT bot, COUNT(DISTINCT sw_tx) AS prof_sandwich_txs
            FROM prof_legs GROUP BY bot
        ),
        sandwich_outcomes AS (
            SELECT bot,
                COUNT(*) AS sw_count,
                SUM(CASE WHEN bot_profit_token_in > 0 THEN 1 ELSE 0 END) AS profitable
            FROM {sandwich_table} GROUP BY bot
        )
        SELECT
            o.bot,
            o.sw_count,
            o.profitable,
            o.profitable * 1.0 / o.sw_count AS profit_rate,
            sc.total_swaps,
            stx.sandwich_txs,
            stx.sandwich_txs * 1.0 / sc.total_swaps AS sandwich_density,
            COALESCE(ptx.prof_sandwich_txs, 0) AS prof_sandwich_txs,
            COALESCE(ptx.prof_sandwich_txs, 0) * 1.0 / sc.total_swaps AS prof_sandwich_density
        FROM sandwich_outcomes o
        JOIN swap_counts sc          ON sc.bot  = o.bot
        JOIN sandwich_tx_per_bot stx ON stx.bot = o.bot
        LEFT JOIN prof_tx_per_bot ptx ON ptx.bot = o.bot
    """)


def _partition_solana_legs(con, legs_sql, scratch):
    """Count distinct transactions within buckets of complete wallet histories."""
    with TemporaryDirectory(prefix="leg_partitions.", dir=scratch) as directory:
        # Every appearance of one wallet belongs to one bucket, including
        # appearances on opposite legs. This COPY does not deduplicate.
        con.execute(f"""
            COPY (
                SELECT bot, sw_tx, hash(bot) % 64 AS bucket
                FROM ({legs_sql}) l WHERE bot IS NOT NULL
            ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
        """, [directory])
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE _solana_tx_counts AS
            SELECT bot, 0::BIGINT AS sandwich_txs FROM ({legs_sql}) l LIMIT 0
        """)
        partitions = sorted(Path(directory).glob("bucket=*"))
        print(f"  counting Solana legs in {len(partitions)} wallet buckets", flush=True)
        for partition in partitions:
            con.execute("""
                INSERT INTO _solana_tx_counts
                SELECT bot, COUNT(DISTINCT sw_tx)
                FROM read_parquet(?) GROUP BY bot
            """, [str(partition / "*.parquet")])


def build_solana(con, sandwich_table: str, *, leg_scratch):
    """Solana sandwiches use bot_front and bot_back (often equal for vanilla,
    different for evasive). We treat each sandwich as ONE attack and credit
    it to bot_front (the buyer). The back-only counterparty doesn't get
    credited as a separate sandwich operator because that role is passive."""
    suffix = _table_suffix(sandwich_table)
    print(f"  schema: Solana ({sandwich_table}.bot_front)")
    print(f"  building bot_stats{suffix} ...")
    # The leg tx lists (front_txs/back_txs) credit ALL txs of a multi-leg
    # sandwich to the density numerator.
    # Each leg is credited to the address that actually SIGNED it: front legs to
    # bot_front, back legs to bot_back (they differ for two-address bots, where
    # the back leg is sent by a second account). Crediting back legs to
    # bot_front would put another address's transactions in the numerator while
    # the denominator (trader_swap_counts) counts only bot_front's own swaps --
    # the ratio would then not be a density and could exceed 1.
    cols = {r[0] for r in con.execute(f"DESCRIBE {sandwich_table}").fetchall()}
    missing = [c for c in ("front_txs", "back_txs") if c not in cols]
    if missing:
        raise SystemExit(f"{sandwich_table} lacks the leg list column(s) {', '.join(missing)}")
    legs_sql = f"""
            SELECT bot_front AS bot, UNNEST(front_txs) AS sw_tx FROM {sandwich_table}
            UNION ALL
            SELECT bot_back  AS bot, UNNEST(back_txs)  AS sw_tx FROM {sandwich_table}
        """
    # COUNT(DISTINCT sw_tx) per wallet bucket eliminates duplicate (bot, tx)
    # rows without a global UNION DISTINCT.
    _partition_solana_legs(con, legs_sql, leg_scratch)
    tx_counts = "SELECT bot, sandwich_txs FROM _solana_tx_counts"
    try:
        con.execute(f"""
        CREATE OR REPLACE TABLE bot_stats{suffix} AS
        WITH swap_counts AS (
            SELECT bot, total_swaps FROM trader_swap_counts
        ),
        sandwich_tx_per_bot AS ({tx_counts}),
        sandwich_outcomes AS (
            SELECT bot_front AS bot,
                COUNT(*) AS sw_count,
                -- is_profitable compares the round trip within the pairing window.
                -- Rows kept by eventual_fill (apply_fill_gate.py) can sell back later,
                -- so their flag can be false.
                SUM(is_profitable::INT) AS profitable,
                COUNT(DISTINCT pool) AS n_pools
            FROM {sandwich_table} GROUP BY bot_front
        )
        SELECT
            o.bot,
            o.sw_count,
            o.profitable,
            o.profitable * 1.0 / o.sw_count AS profit_rate,
            o.n_pools,
            sc.total_swaps,
            stx.sandwich_txs,
            stx.sandwich_txs * 1.0 / sc.total_swaps AS sandwich_density
        FROM sandwich_outcomes o
        JOIN swap_counts sc          ON sc.bot  = o.bot
        JOIN sandwich_tx_per_bot stx ON stx.bot = o.bot
        """)
    finally:
        con.execute("DROP TABLE IF EXISTS temp.main._solana_tx_counts")


def build(con: duckdb.DuckDBPyConnection, sandwich_table: str, *, solana_leg_scratch,
          private_share_floor: float):
    sandwich_table, kind = detect_schema(con, sandwich_table)
    suffix = _table_suffix(sandwich_table)
    if kind == "evm":
        build_evm(con, sandwich_table)
        sw_bot_col = "bot"
    else:
        build_solana(con, sandwich_table, leg_scratch=solana_leg_scratch)
        sw_bot_col = "bot_front"

    n_bots = con.execute(f"SELECT COUNT(*) FROM bot_stats{suffix}").fetchone()[0]
    print(f"  bot_stats{suffix}: {n_bots:,} traders with >=1 sandwich")

    if kind == "evm":
        # RATE gate on profit, COUNT gate on volume, DENSITY on all sandwiches.
        # profit_rate>=0.6: the entity must MOSTLY succeed (an absolute count
        # of profitable sandwiches would let scale buy membership).
        # sw_count>=100: a rate alone is meaningless at small n (2-of-2
        # profitable is a 100% rate).
        # sandwich_density counts ALL sandwich legs, not just profitable ones:
        # a failed sandwich is sandwiching too. The denominator is the
        # trader's swap rows.
        print(f"  building real_bots{suffix} (sw>=100, rate>=0.6, density>=0.25) ...")
        con.execute(f"""
            CREATE OR REPLACE TABLE real_bots{suffix} AS
            SELECT *
            FROM bot_stats{suffix}
            WHERE profit_rate >= 0.6
              AND sw_count >= 100
              AND sandwich_density >= 0.25
        """)
    else:
        # Solana selection uses identical thresholds, applied to the full corpus.
        print(f"  building real_bots{suffix} (sw>=100, rate>=0.6, density>=0.25) ...")
        con.execute(f"""
            CREATE OR REPLACE TABLE real_bots{suffix} AS
            SELECT *
            FROM bot_stats{suffix}
            WHERE profit_rate >= 0.6
              AND sandwich_density >= 0.25
              AND sw_count >= 100
        """)
    n_real = con.execute(f"SELECT COUNT(*) FROM real_bots{suffix}").fetchone()[0]
    print(f"  real_bots{suffix}: {n_real:,}")

    # Private-share floor (ETH private set only). Most sandwiches of a "private
    # real bot" must have only private victims. private-share = (this bot's
    # private-only sandwiches) / (its TOTAL sandwiches). Requires sandwich_victim_vis
    # (built by build_sandwich_victim_vis.py).
    PRIV_SHARE_FLOOR = 0.66
    floor = private_share_floor
    if floor is None and suffix == "_only_private":
        floor = PRIV_SHARE_FLOOR
        print(f"  note: private-share floor {floor} applied by default for {sandwich_table}")
    if floor is not None:
        have = {r[0] for r in con.execute(
            "SELECT table_name FROM information_schema.tables").fetchall()}
        if "sandwich_victim_vis" not in have:
            sys.exit("the private-share floor needs sandwich_victim_vis "
                     "(visibility/build_sandwich_victim_vis.py)")
        con.execute(f"""
            CREATE OR REPLACE TABLE real_bots{suffix} AS
            WITH per_sw AS (
                SELECT sw_id,
                       bool_or(victim_vis='private') AS hp,
                       bool_or(victim_vis='public')  AS hpub,
                       bool_or(victim_vis='unknown') AS hu
                FROM sandwich_victim_vis GROUP BY sw_id
            ),
            share AS (
                SELECT s.bot,
                       COUNT(*) AS n_all,
                       SUM(CASE WHEN p.hp AND NOT p.hpub AND NOT p.hu THEN 1 ELSE 0 END) AS n_priv
                FROM sandwiches s JOIN per_sw p ON p.sw_id = s.rowid
                GROUP BY s.bot
            )
            SELECT rb.*
            FROM real_bots{suffix} rb
            JOIN share sh ON sh.bot = rb.bot
            WHERE sh.n_priv * 1.0 / sh.n_all >= {floor}
        """)
        n_real = con.execute(f"SELECT COUNT(*) FROM real_bots{suffix}").fetchone()[0]
        print(f"  real_bots{suffix} after private-share>={floor:.0%} floor: {n_real:,}")

    if n_real > 0:
        r = con.execute(f"""
            SELECT
              SUM(sw_count) AS sw_total,
              SUM(profitable) AS prof_total,
              AVG(profit_rate) AS avg_rate,
              AVG(sandwich_density) AS avg_density,
              MAX(sw_count) AS max_sw
            FROM real_bots{suffix}
        """).fetchone()
        sandwich_total = con.execute(f"SELECT COUNT(*) FROM {sandwich_table}").fetchone()[0]
        sandwich_by_real = con.execute(f"""
            SELECT COUNT(*) FROM {sandwich_table}
            WHERE {sw_bot_col} IN (SELECT bot FROM real_bots{suffix})
        """).fetchone()[0]
        print(f"  real_bots{suffix} aggregate: sw={r[0]:,}  profitable={r[1]:,}  "
              f"avg_rate={r[2]:.1%}  avg_density={r[3]:.1%}  max_sw_per_bot={r[4]:,}")
        print(f"  coverage: {sandwich_by_real:,} of {sandwich_total:,} sandwiches "
              f"({sandwich_by_real*100/sandwich_total:.1f}%) attributed to real_bots{suffix}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--sandwich-table", default=None,
                    help="Sandwich table/view to use (default: auto-detected)")
    ap.add_argument("--temp-dir", type=Path, help="Directory for DuckDB spill and Solana leg partitions")
    ap.add_argument("--private-share-floor", type=float, default=None,
                    help="minimum share of a bot's sandwiches with only private victims "
                         "(default: 0.66 for sandwiches_only_private, otherwise off)")
    args = ap.parse_args()

    if not os.path.exists(args.db):
        sys.exit(f"DB not found: {args.db}")

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    scratch = (args.temp_dir or Path(args.db).resolve().parent / "duckdb_tmp_realbots").resolve()
    scratch.mkdir(parents=True, exist_ok=True)
    con.execute("SET memory_limit='48GB'")
    con.execute("SET temp_directory = ?", [str(scratch)])
    con.execute("PRAGMA threads=8")
    print(f"DB: {args.db}")
    build(con, sandwich_table=args.sandwich_table, solana_leg_scratch=scratch,
          private_share_floor=args.private_share_floor)


if __name__ == "__main__":
    main()
