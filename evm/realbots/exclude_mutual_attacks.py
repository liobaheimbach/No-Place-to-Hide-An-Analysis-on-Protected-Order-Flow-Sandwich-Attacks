#!/usr/bin/env python3
"""Drop mutual attacks between retained bots, then apply the bot thresholds
(count, profit rate, density and, with --visibility, private share) again.

For retained bots A and V, n(A, V) counts A's detected sandwiches with a victim
that belongs to V. An attack by a retained bot is dropped when it has at least
one victim, every victim belongs to a retained bot, and for each such bot V

    100 * min(n(A, V), n(V, A)) >= 33 * max(n(A, V), n(V, A)).

The retained bots are then tested once more against the thresholds, with their
statistics recomputed without the dropped attacks. Removing attacks cannot lift
a bot that failed the thresholds over them, so only retained bots are tested.

Layouts:
  wallet  Solana. The bot is bot_front, victims are victim_addresses, front_txs
          are credited to bot_front and back_txs to bot_back. --bots is the
          real_bots table written by build_real_bots.py.
  entity  EVM chains, on the tables of ../entities/build_bot_entities.py.
          --bots is bot_entities and --members is bot_entity_sandwiches, which
          maps each sandwich, keyed by (front_tx, back_tx, pool), to its
          entity_id. A victim transaction belongs to an entity when its signer
          or receiver (--senders) is the entity's identity_address or a member
          sender; a victim without a --senders row belongs to no bot. An entity
          with member senders is credited the legs they sign, a contract entity
          every leg. With --visibility (Ethereum: tx_visibility), a sandwich's
          victims are labelled as in build_bot_entities.py --private (a victim
          missing from the table is unknown). Count, profit rate and density
          then use sandwiches with a private victim, and the sandwiches whose
          victims are all private must make up --min-private-share of all
          attributed sandwiches. On Ethereum, --bots is therefore
          bot_entities_private and --members stays bot_entity_sandwiches, the
          membership over all attributed sandwiches (bot_entity_sandwiches_private
          holds only those with a private victim).

The database is opened read-only. Writes to --out-dir:
  excluded_attacks.parquet  dropped attacks, identified by their key columns
  real_bots.parquet         re-tested bots that pass, with their statistics
                            (all_sw_count and strict_sw_count only with --visibility)
  manifest.json             parameters and counts

Examples:
  python exclude_mutual_attacks.py --db swaps_solana.duckdb --layout wallet --out-dir mutual_attacks
  python exclude_mutual_attacks.py --db swaps_tron.duckdb --layout entity --out-dir mutual_attacks
  python exclude_mutual_attacks.py --db swaps_ethereum.duckdb --layout entity \\
      --bots bot_entities_private --members bot_entity_sandwiches \\
      --visibility tx_visibility --out-dir mutual_attacks
"""
import argparse
import json
import sys
from pathlib import Path

import duckdb

STATS = ("sw_count", "profitable", "sandwich_txs", "all_sw_count", "strict_sw_count")


def run(con, sql):
    return con.execute(sql).fetchone()


def wallet_inputs(con, a):
    sw = f"src.{a.sandwiches}"
    cols = {r[0] for r in con.execute(f"DESCRIBE {sw}").fetchall()}
    missing = [c for c in ("front_txs", "back_txs", "front_slot") if c not in cols]
    if missing:
        sys.exit(f"ABORT: {sw} lacks the column(s) {', '.join(missing)} of the Solana detector")
    con.execute(f"""CREATE TEMP TABLE bots AS
        SELECT bot, total_swaps, sw_count, profitable, sandwich_txs,
               NULL::BIGINT AS all_sw_count, NULL::BIGINT AS strict_sw_count
        FROM src.{a.bots}""")
    con.execute("CREATE TEMP TABLE addr AS SELECT bot, bot AS address FROM bots")
    con.execute(f"""CREATE TEMP TABLE att AS
        SELECT rowid AS aid, bot_front AS bot, is_profitable AS profitable,
               TRUE AS in_scope, NULL::BOOLEAN AS strict
        FROM {sw} WHERE bot_front IN (SELECT bot FROM bots)""")
    con.execute(f"""CREATE TEMP TABLE vic AS
        SELECT aid, i AS vid, v[i] AS address
        FROM (SELECT rowid AS aid, victim_addresses AS v FROM {sw}
              WHERE bot_front IN (SELECT bot FROM bots)), range(1, coalesce(len(v), 0) + 1) r(i)""")

    def credited(dropped):
        return f"""SELECT DISTINCT unnest([bot_front, bot_back]) AS bot
                   FROM (SELECT rowid AS aid, bot_front, bot_back FROM {sw})
                   WHERE aid IN (SELECT aid FROM {dropped})"""

    def legs(aff):
        return f"""
            SELECT bot, aid, unnest(t) AS tx FROM (
                SELECT bot_front AS bot, rowid AS aid, front_txs AS t FROM {sw}
                WHERE bot_front IN (SELECT bot FROM {aff})
                UNION ALL
                SELECT bot_back, rowid, back_txs FROM {sw}
                WHERE bot_back IN (SELECT bot FROM {aff}))"""

    key = "front_tx, back_tx, pool, bot_front, front_slot"
    key_cols = ", ".join(f"s.{c}" for c in key.split(", "))

    def keys(dropped):
        # rowid is read and joined within this one read-only session.
        return f"""SELECT d.aid AS sw_rowid, a.bot, a.in_scope, {key_cols}
                   FROM {dropped} d JOIN att a USING (aid)
                   JOIN (SELECT rowid AS rid, {key} FROM {sw}) s ON s.rid = d.aid
                   ORDER BY d.aid"""

    return credited, legs, keys


def entity_inputs(con, a):
    sw = f"src.{a.sandwiches}"
    private = a.visibility is not None
    bot_cols = {r[0] for r in con.execute(f"DESCRIBE src.{a.bots}").fetchall()}
    if not private and (a.bots.endswith("_private")
                        or {"all_sw_count", "strict_private_sw_count"} & bot_cols):
        sys.exit(f"ABORT: {a.bots} is a private-scope table; pass --visibility tx_visibility")
    shares = ("all_sw_count, strict_private_sw_count" if private
              else "NULL::BIGINT, NULL::BIGINT")
    con.execute(f"""CREATE TEMP TABLE ent AS
        SELECT entity_id AS bot, identity_address, member_senders AS members
        FROM src.{a.bots}""")
    con.execute("""CREATE TEMP TABLE bots (bot VARCHAR, total_swaps BIGINT, sw_count BIGINT,
        profitable BIGINT, sandwich_txs BIGINT, all_sw_count BIGINT, strict_sw_count BIGINT)""")
    con.execute(f"""INSERT INTO bots
        SELECT entity_id, total_entity_swaps, sw_count, profitable, sandwich_txs, {shares}
        FROM src.{a.bots}""")
    con.execute("""CREATE TEMP TABLE addr AS SELECT DISTINCT bot, address FROM (
        SELECT bot, unnest(list_concat(members, [identity_address])) AS address FROM ent)
        WHERE address IS NOT NULL""")
    # Sandwiches attributed to a retained bot. They are joined on the table's
    # unique key (front_tx, back_tx, pool); aid is an id local to this run.
    con.execute(f"""CREATE TEMP TABLE sw AS
        SELECT dense_rank() OVER (ORDER BY s.front_tx, s.back_tx, s.pool) AS aid,
               m.entity_id AS bot, s.front_tx, s.back_tx, s.pool, s.bot_profit_token_in,
               s.victim_txs, s.front_tx_list, s.back_tx_list
        FROM src.{a.members} m
        JOIN {sw} s ON s.front_tx = m.front_tx AND s.back_tx = m.back_tx AND s.pool = m.pool
        WHERE m.entity_id IN (SELECT bot FROM bots)""")
    if private:
        # Per-sandwich victim visibility, as in build_bot_entities.py --private.
        con.execute(f"""CREATE TEMP TABLE vis AS
            SELECT aid, bool_or(v = 'private') AS has_private, bool_or(v = 'public') AS has_public,
                   bool_or(v = 'unknown') AS has_unknown
            FROM (SELECT x.aid, coalesce(t.visibility, 'unknown') AS v
                  FROM (SELECT aid, unnest(victim_txs) AS tx FROM sw) x
                  LEFT JOIN src.{a.visibility} t ON t.tx_hash = x.tx)
            GROUP BY aid""")
    vis = "JOIN vis v USING (aid)" if private else ""
    in_scope, strict = (("v.has_private", "v.has_private AND NOT v.has_public AND NOT v.has_unknown")
                        if private else ("TRUE", "NULL::BOOLEAN"))
    con.execute(f"""CREATE TEMP TABLE att AS
        SELECT s.aid, s.bot, s.bot_profit_token_in > 0 AS profitable,
               {in_scope} AS in_scope, {strict} AS strict
        FROM sw s
        {vis}""")
    n_members = run(con, f"""SELECT COUNT(*) FROM src.{a.members}
                             WHERE entity_id IN (SELECT bot FROM bots)""")[0]
    if run(con, "SELECT COUNT(*) FROM att")[0] != n_members:
        sys.exit("ABORT: attributed sandwiches do not join one-to-one")
    # Every retained bot's attributed sandwiches must match its stored counts;
    # this catches a --members table that holds only part of the membership.
    total = "all_sw_count" if private else "sw_count"
    bad = run(con, f"""SELECT COUNT(*) FROM bots b
        LEFT JOIN (SELECT bot, COUNT(*) AS n, COUNT(*) FILTER (WHERE in_scope) AS k
                   FROM att GROUP BY bot) c USING (bot)
        WHERE coalesce(c.n, 0) IS DISTINCT FROM b.{total}
           OR coalesce(c.k, 0) IS DISTINCT FROM b.sw_count""")[0]
    if bad:
        sys.exit(f"ABORT: {a.members} does not hold every attributed sandwich of "
                 f"{bad} bots in {a.bots}")
    con.execute("""CREATE TEMP TABLE vtx AS
        SELECT aid, i AS vid, t[i] AS tx
        FROM (SELECT aid, victim_txs AS t FROM sw), range(1, coalesce(len(t), 0) + 1) r(i)""")
    con.execute(f"""CREATE TEMP TABLE vic AS
        SELECT aid, vid, unnest([g.from_addr, g.to_addr]) AS address
        FROM vtx x LEFT JOIN src.{a.senders} g ON g.victim_tx = x.tx""")

    def credited(dropped):
        return f"SELECT DISTINCT bot FROM att WHERE aid IN (SELECT aid FROM {dropped})"

    def legs(aff):
        return f"""
            SELECT l.bot, l.aid, l.tx FROM (
                SELECT a.bot, a.aid,
                       unnest(list_concat(s.front_tx_list, s.back_tx_list)) AS tx
                FROM att a JOIN sw s USING (aid)
                WHERE a.in_scope AND a.bot IN (SELECT bot FROM {aff})) l
            JOIN ent e ON e.bot = l.bot
            LEFT JOIN src.{a.senders} g ON g.victim_tx = l.tx
            WHERE len(e.members) = 0 OR list_contains(e.members, g.from_addr)"""

    def keys(dropped):
        return f"""SELECT a.bot, a.in_scope, s.front_tx, s.back_tx, s.pool
                   FROM {dropped} d JOIN att a USING (aid) JOIN sw s USING (aid)
                   ORDER BY s.front_tx, s.back_tx, s.pool"""

    return credited, legs, keys


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--db", required=True)
    ap.add_argument("--layout", required=True, choices=("wallet", "entity"))
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--sandwiches", default="sandwiches", help="detected sandwiches")
    ap.add_argument("--bots", help="retained bots (default: real_bots; entity: bot_entities, "
                    "Ethereum: bot_entities_private)")
    ap.add_argument("--members", default="bot_entity_sandwiches",
                    help="entity layout: (entity_id, front_tx, back_tx, pool) of every "
                    "attributed sandwich")
    ap.add_argument("--senders", default="victim_to_addresses")
    ap.add_argument("--visibility", help="entity layout, Ethereum: tx_visibility(tx_hash, visibility)")
    ap.add_argument("--min-sandwiches", type=int, default=100)
    ap.add_argument("--min-profit-rate", type=float, default=0.6)
    ap.add_argument("--min-density", type=float, default=0.25)
    ap.add_argument("--min-private-share", type=float, default=0.66)
    ap.add_argument("--min-ratio-pct", type=int, default=33)
    ap.add_argument("--work-db", default=":memory:")
    ap.add_argument("--temp-dir", default="duckdb_tmp")
    ap.add_argument("--memory-limit", default="32GB")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--force", action="store_true", help="overwrite existing outputs")
    a = ap.parse_args()
    entity = a.layout == "entity"
    a.bots = a.bots or ("bot_entities" if entity else "real_bots")
    if a.visibility and not entity:
        sys.exit("--visibility applies to the entity layout")

    out = Path(a.out_dir)
    names = ("excluded_attacks.parquet", "real_bots.parquet", "manifest.json")
    if any((out / n).exists() for n in names) and not a.force:
        sys.exit(f"outputs exist in {out}; pass --force")
    out.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(a.work_db, config={"TimeZone": "UTC"})
    con.execute("SET temp_directory = ?", [a.temp_dir])
    con.execute(f"SET memory_limit = '{a.memory_limit}'")
    con.execute(f"SET threads = {a.threads}")
    con.execute("SET preserve_insertion_order = false")
    db = a.db.replace("'", "''")
    con.execute(f"ATTACH '{db}' AS src (READ_ONLY)")
    credited, legs, keys = (entity_inputs if entity else wallet_inputs)(con, a)

    gate = (f"sw_count >= {a.min_sandwiches}"
            f" AND profitable * 1.0 / sw_count >= {a.min_profit_rate}"
            f" AND sandwich_txs * 1.0 / total_swaps >= {a.min_density}")
    if a.visibility:
        gate += f" AND strict_sw_count * 1.0 / all_sw_count >= {a.min_private_share}"
    counts, checks = {}, {}
    counts["bots_before"] = run(con, "SELECT COUNT(*) FROM bots")[0]
    counts["population_before"] = run(con, "SELECT COUNT(*) FROM att WHERE in_scope")[0]
    if run(con, f"SELECT COUNT(*) FROM bots WHERE NOT coalesce({gate}, FALSE)")[0]:
        sys.exit(f"ABORT: some rows of {a.bots} fail the thresholds on their own statistics")
    checks["stored_bots_pass_thresholds"] = True

    # Pair counts, candidates (every victim belongs to a retained bot), ratio test.
    con.execute("""CREATE TEMP TABLE vb AS
        SELECT DISTINCT v.aid, v.vid, m.bot AS victim_bot
        FROM vic v JOIN addr m ON m.address = v.address""")
    con.execute("""CREATE TEMP TABLE pc AS
        SELECT a.bot AS x, vb.victim_bot AS y, COUNT(DISTINCT a.aid) AS n
        FROM att a JOIN vb USING (aid) GROUP BY ALL""")
    con.execute("""CREATE TEMP TABLE cand AS
        SELECT aid FROM (SELECT aid, COUNT(DISTINCT vid) AS k FROM vic GROUP BY aid)
        JOIN (SELECT aid, COUNT(DISTINCT vid) AS k FROM vb GROUP BY aid) USING (aid, k)""")
    con.execute(f"""CREATE TEMP TABLE dropped AS
        SELECT c.aid FROM cand c
        JOIN att a USING (aid)
        JOIN (SELECT DISTINCT aid, victim_bot FROM vb) p USING (aid)
        JOIN pc f ON f.x = a.bot AND f.y = p.victim_bot
        LEFT JOIN pc r ON r.x = p.victim_bot AND r.y = a.bot
        GROUP BY c.aid
        HAVING bool_and(100 * least(f.n, coalesce(r.n, 0))
                        >= {a.min_ratio_pct} * greatest(f.n, coalesce(r.n, 0)))""")
    counts["victims_in_retained_bots"] = run(con, "SELECT COUNT(*) FROM (SELECT DISTINCT aid, vid FROM vb)")[0]
    counts["candidates"] = run(con, "SELECT COUNT(*) FROM cand")[0]
    counts["dropped"] = run(con, "SELECT COUNT(*) FROM dropped")[0]
    counts["dropped_in_population"] = run(
        con, "SELECT COUNT(*) FROM att WHERE in_scope AND aid IN (SELECT aid FROM dropped)")[0]

    # Recompute the statistics of the retained bots touched by a dropped attack.
    con.execute(f"""CREATE TEMP TABLE aff AS
        SELECT bot FROM ({credited('dropped')}) WHERE bot IN (SELECT bot FROM bots)""")
    con.execute(f"CREATE TEMP TABLE legs AS {legs('aff')}")
    counts["bots_affected"] = run(con, "SELECT COUNT(*) FROM aff")[0]

    def stats(keep):
        return f"""
            SELECT b.bot, b.total_swaps,
                   coalesce(n.sw_count, 0) AS sw_count, coalesce(n.profitable, 0) AS profitable,
                   coalesce(l.sandwich_txs, 0) AS sandwich_txs,
                   n.all_sw_count, n.strict_sw_count
            FROM bots b
            LEFT JOIN (SELECT bot, COUNT(*) FILTER (WHERE in_scope) AS sw_count,
                              COUNT(*) FILTER (WHERE in_scope AND profitable) AS profitable,
                              COUNT(*) AS all_sw_count,
                              COUNT(*) FILTER (WHERE strict) AS strict_sw_count
                       FROM att WHERE {keep} GROUP BY bot) n USING (bot)
            LEFT JOIN (SELECT bot, COUNT(DISTINCT tx) AS sandwich_txs
                       FROM legs WHERE {keep} GROUP BY bot) l USING (bot)
            WHERE b.bot IN (SELECT bot FROM aff)"""

    con.execute(f"CREATE TEMP TABLE rec_all AS {stats('TRUE')}")
    shown = STATS if a.visibility else STATS[:3]
    diff = " OR ".join(f"r.{c} IS DISTINCT FROM b.{c}" for c in shown)
    bad = run(con, f"SELECT COUNT(*) FROM rec_all r JOIN bots b USING (bot) WHERE {diff}")[0]
    if bad:
        sys.exit(f"ABORT: recomputed statistics differ from {a.bots} for {bad} bots")
    checks["recomputed_statistics_match_stored"] = True

    keep = "aid NOT IN (SELECT aid FROM dropped)"
    con.execute(f"""CREATE TEMP TABLE retested AS
        SELECT * FROM bots WHERE bot NOT IN (SELECT bot FROM aff)
        UNION ALL BY NAME {stats(keep)}""")
    con.execute(f"CREATE TEMP TABLE kept AS SELECT * FROM retested WHERE coalesce({gate}, FALSE)")
    counts["bots_after"] = run(con, "SELECT COUNT(*) FROM kept")[0]
    counts["bots_dropped"] = counts["bots_before"] - counts["bots_after"]
    counts["population_after"] = run(con, f"""SELECT COUNT(*) FROM att
        WHERE in_scope AND {keep} AND bot IN (SELECT bot FROM kept)""")[0]

    con.execute(f"COPY ({keys('dropped')}) TO '{out / names[0]}' (FORMAT PARQUET)")
    shares = ", all_sw_count, strict_sw_count" if a.visibility else ""
    con.execute(f"""COPY (
        SELECT bot, sw_count, profitable, profitable * 1.0 / sw_count AS profit_rate,
               sandwich_txs, total_swaps, sandwich_txs * 1.0 / total_swaps AS density{shares}
        FROM kept ORDER BY bot) TO '{out / names[1]}' (FORMAT PARQUET)""")
    manifest = {
        "db": Path(a.db).name, "layout": a.layout,
        "tables": {k: getattr(a, k) for k in ("sandwiches", "bots", "members", "senders", "visibility")
                   if entity or k in ("sandwiches", "bots")},
        "rule": {"min_ratio_pct": a.min_ratio_pct, "thresholds": gate},
        "counts": counts, "checks": checks,
    }
    (out / names[2]).write_text(json.dumps(manifest, indent=1) + "\n")
    for k, v in counts.items():
        print(f"{k}: {v:,}")


if __name__ == "__main__":
    main()
