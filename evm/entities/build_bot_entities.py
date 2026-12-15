#!/usr/bin/env python3
"""Attribute EVM sandwiches to bots and keep the persistent ones.

Detection names the attacker by the address indexed in the swap event. This
script resolves every leg and victim to the account that signed it and builds
three kinds of bot:

  single_sender          one account signs every leg of a sandwich and is not
                         one of its victims
  recurring_sender_pair  front and back are signed by two accounts that call
                         the same address, in every sandwich of the pair
  execution_contract     the address indexed in the swap events receives the
                         front and back transaction in every profitable
                         sandwich bearing that address; only such sandwiches
                         count

A candidate needs --min-sandwiches sandwiches and a profit rate of at least
--min-profit-rate. Density is distinct attributed leg transactions over the
swap rows (swap events) in the swaps table whose transaction the accounts
signed (sender, pair) or whose trader is the contract (contract), and must
reach --min-density. Sandwiches of any candidate contract are taken from
senders and pairs. A sender or pair keeps its remainder as a bot only if the
remainder clears every floor. A retained pair whose sandwiches all call one
address is labelled by that address; its membership and density stay
pair-based. select stops if two retained pairs would take the same address
label, or a pair's label is already a retained contract.

On Ethereum, select --private writes bot_entities and bot_entity_sandwiches
without a profit-rate floor; the floors of the protected-flow scope apply to
bot_entities_private.

--private (Ethereum) tests the profit rate on protected flow alone: the
selection above runs without a rate floor, then each bot keeps its sandwiches
with at least one private victim, all floors apply to those, and at least
--min-private-share of all the bot's sandwiches must have only private
victims.

Steps:
  clean   relabel victims by transaction sender and remove self-victims;
          rewrites the sandwich table in place, run once after detection
  select  write bot_entities and bot_entity_sandwiches, and with --private
          also bot_entities_private and bot_entity_sandwiches_private

bot_entity_sandwiches* identify each sandwich by (front_tx, back_tx, pool), the
unique key of the sandwich table. Their source_sw_id column is the table's
rowid during the select run and does not survive changes to the table; join on
the key columns instead.

Inputs: the sandwich and swap tables, victim_to_addresses covering every leg
and victim (ingest/fetch_victim_to_addresses.py), the
swap sender map from fetch_swap_senders.py, which must cover every swap
transaction (select stops otherwise), and on Ethereum tx_visibility.
"""
import argparse

import duckdb


def clean(con, sw, swaps):
    missing = con.execute(f"""
        SELECT COUNT(*) FROM (SELECT DISTINCT UNNEST(victim_txs) tx FROM {sw}) v
        ANTI JOIN victim_to_addresses a ON a.victim_tx=v.tx""").fetchone()[0]
    if missing:
        raise SystemExit(f"{missing:,} victim transactions lack a sender")
    con.execute(f"""
        CREATE TEMP TABLE kept AS
        SELECT s.front_tx,s.back_tx,s.pool,
               COUNT(DISTINCT v.tx) victim_count,
               COUNT(DISTINCT a.from_addr) unique_victims,
               ARRAY_AGG(DISTINCT v.tx ORDER BY v.tx) victim_txs,
               ARRAY_AGG(DISTINCT a.from_addr ORDER BY a.from_addr) victim_addresses,
               SUM(w.amount_in) total_victim_amount_in
        FROM {sw} s, UNNEST(s.victim_txs) v(tx)
        JOIN victim_to_addresses a ON a.victim_tx=v.tx
        JOIN {swaps} w ON w.tx_hash=v.tx AND w.pool=s.pool
         AND w.token_in=s.front_token_in AND w.token_out=s.front_token_out
         AND w.trader!=s.bot
        WHERE a.from_addr!=s.bot
        GROUP BY s.front_tx,s.back_tx,s.pool""")
    before = con.execute(f"SELECT COUNT(*) FROM {sw}").fetchone()[0]
    con.execute("BEGIN")
    con.execute(f"""
        UPDATE {sw} s SET victim_count=k.victim_count,unique_victims=k.unique_victims,
          victim_txs=k.victim_txs,victim_addresses=k.victim_addresses,
          total_victim_amount_in=k.total_victim_amount_in
        FROM kept k
        WHERE s.front_tx=k.front_tx AND s.back_tx=k.back_tx AND s.pool=k.pool""")
    con.execute(f"""
        DELETE FROM {sw} s WHERE NOT EXISTS (SELECT 1 FROM kept k
          WHERE s.front_tx=k.front_tx AND s.back_tx=k.back_tx AND s.pool=k.pool)""")
    con.execute("COMMIT")
    after = con.execute(f"SELECT COUNT(*) FROM {sw}").fetchone()[0]
    print(f"{sw}: {before:,} -> {after:,} sandwiches")


# Count, profit rate and member-signed leg transactions of a membership table.
STATS = """
    WITH c AS (SELECT m.entity_id,ANY_VALUE(m.entity_type) entity_type,
                      COUNT(*) sw_count,COUNT(*) FILTER (WHERE s.win) profitable
               FROM {src} m JOIN sw s USING(sw_id) GROUP BY 1),
         t AS (SELECT m.entity_id,COUNT(DISTINCT l.tx) sandwich_txs
               FROM {src} m JOIN leg l USING(sw_id)
               JOIN members p ON p.entity_id=m.entity_id AND p.sender=l.sender
               GROUP BY 1)
    SELECT c.*,c.profitable*1.0/c.sw_count profit_rate,
           COALESCE(t.sandwich_txs,0) sandwich_txs
    FROM c LEFT JOIN t USING(entity_id)"""


def select(con, a):
    n, dens = a.min_sandwiches, a.min_density
    rate = 0.0 if a.private else a.min_profit_rate
    unmapped = con.execute(f"""
        SELECT COUNT(*) FROM (SELECT DISTINCT tx_hash FROM {a.swaps}) w
        ANTI JOIN {a.senders} x USING(tx_hash)""").fetchone()[0]
    if unmapped:
        raise SystemExit(f"{unmapped:,} swap transactions have no row in {a.senders}; "
                         "rerun entities/fetch_swap_senders.py until it completes")
    con.execute(f"""
        CREATE TEMP TABLE sw AS
        SELECT s.rowid sw_id,s.front_tx,s.back_tx,s.pool,s.bot,
               s.bot_profit_token_in>0 win,s.victim_txs,
               {{'w':s.width_score,'b':s.blocks_apart,'t':ABS(s.txs_apart),
                 'f':s.front_tx,'k':s.back_tx,'r':s.rowid}} tightness,
               LIST_CONCAT(s.front_tx_list,s.back_tx_list) legs,
               f.from_addr front_from,f.to_addr front_to,b.from_addr back_from,
               COALESCE(f.to_addr=b.to_addr,FALSE) same_to
        FROM {a.sandwiches} s
        LEFT JOIN victim_to_addresses f ON f.victim_tx=s.front_tx
        LEFT JOIN victim_to_addresses b ON b.victim_tx=s.back_tx""")
    for name, col in (("leg", "legs"), ("vic", "victim_txs")):
        con.execute(f"""
            CREATE TEMP TABLE {name} AS
            SELECT s.sw_id,u.tx,x.from_addr sender
            FROM sw s, UNNEST(s.{col}) u(tx)
            LEFT JOIN victim_to_addresses x ON x.victim_tx=u.tx""")

    # Single senders. When sandwiches of one sender share a victim on a pool,
    # only the tightest one is kept.
    con.execute("""
        CREATE TEMP TABLE single AS
        WITH l AS (SELECT sw_id,COUNT(*) FILTER (WHERE sender IS NULL) miss,
                          COUNT(DISTINCT sender) n,MIN(sender) sender
                   FROM leg GROUP BY 1),
             v AS (SELECT sw_id,BOOL_OR(sender IS NULL) miss FROM vic GROUP BY 1)
        SELECT l.sw_id,l.sender FROM l JOIN v USING(sw_id)
        WHERE l.miss=0 AND l.n=1 AND NOT v.miss AND NOT EXISTS (
          SELECT 1 FROM vic x WHERE x.sw_id=l.sw_id AND x.sender=l.sender)""")
    con.execute("""
        DELETE FROM single WHERE sw_id IN (
          WITH m AS (SELECT k.sw_id,k.sender,s.pool,v.tx,s.tightness
                     FROM single k JOIN sw s USING(sw_id) JOIN vic v USING(sw_id))
          SELECT hi.sw_id FROM m hi JOIN m lo
            ON lo.sender=hi.sender AND lo.pool=hi.pool AND lo.tx=hi.tx
          WHERE lo.tightness<hi.tightness)""")

    # Candidate senders and pairs.
    con.execute("""
        CREATE TEMP TABLE pair_sw AS
        SELECT sw_id,'pair:'||LEAST(front_from,back_from)||':'
               ||GREATEST(front_from,back_from) entity_id,
               [front_from,back_from] senders,front_to,same_to
        FROM sw WHERE front_from!=back_from""")
    con.execute("""
        CREATE TEMP TABLE member_sw AS
        SELECT 'single:'||sender entity_id,'single_sender' entity_type,sw_id FROM single
        UNION ALL
        SELECT entity_id,'recurring_sender_pair',sw_id FROM pair_sw WHERE entity_id IN (
          SELECT entity_id FROM pair_sw GROUP BY 1 HAVING BOOL_AND(same_to))""")
    con.execute("""
        CREATE TEMP TABLE members AS
        SELECT DISTINCT 'single:'||sender entity_id,sender FROM single
        UNION ALL
        SELECT DISTINCT entity_id,UNNEST(senders) FROM pair_sw""")
    con.execute(f"""
        CREATE TEMP TABLE sender_cand AS SELECT * FROM ({STATS.format(src='member_sw')})
        WHERE sw_count>=? AND profit_rate>=?""", [n, rate])

    # Candidate contracts; only linked sandwiches belong to a contract.
    con.execute("""
        CREATE TEMP TABLE contract_sw AS
        WITH r AS (SELECT sw_id,bot,win,same_to AND front_to=bot linked FROM sw)
        SELECT 'contract:'||bot entity_id,'execution_contract' entity_type,bot,sw_id
        FROM r WHERE linked AND bot IN (
          SELECT bot FROM r GROUP BY bot
          HAVING COUNT(*) FILTER (WHERE win AND NOT linked)=0
             AND COUNT(*) FILTER (WHERE linked)>=?
             AND COUNT(*) FILTER (WHERE linked AND win)*1.0
                 /COUNT(*) FILTER (WHERE linked)>=?)""", [n, rate])
    con.execute("""
        CREATE TEMP TABLE contract_cand AS
        SELECT c.entity_id,c.bot identity_address,COUNT(DISTINCT u.tx) sandwich_txs
        FROM contract_sw c JOIN sw s USING(sw_id), UNNEST(s.legs) u(tx)
        GROUP BY c.entity_id,c.bot""")

    # Density denominators: swap rows whose transaction a member signed, swap rows
    # whose trader is the contract.
    con.execute(f"""
        CREATE TEMP TABLE denom AS
        WITH ms AS (SELECT m.* FROM members m SEMI JOIN sender_cand USING(entity_id)),
             signed AS (SELECT x.from_addr sender,COUNT(*) swaps
                        FROM {a.swaps} w
                        JOIN (SELECT DISTINCT tx_hash,from_addr FROM {a.senders}) x
                          USING(tx_hash)
                        WHERE x.from_addr IN (SELECT sender FROM ms) GROUP BY 1),
             made AS (SELECT trader,COUNT(*) swaps FROM {a.swaps}
                      WHERE trader IN (SELECT identity_address FROM contract_cand)
                      GROUP BY 1)
        SELECT ms.entity_id,SUM(signed.swaps) total_entity_swaps
        FROM ms JOIN signed USING(sender) GROUP BY 1
        UNION ALL
        SELECT entity_id,swaps FROM contract_cand c JOIN made ON trader=identity_address""")
    lacking = con.execute("""
        SELECT LIST(entity_id) FROM (SELECT entity_id FROM sender_cand UNION ALL
                                     SELECT entity_id FROM contract_cand)
        ANTI JOIN denom USING(entity_id)""").fetchone()[0]
    if lacking:
        raise SystemExit(f"no swaps in the sender map for candidates {lacking}")

    # Contracts that pass density, and the rest of senders and pairs that do.
    con.execute("""
        CREATE TEMP TABLE final_sw AS
        SELECT entity_id,entity_type,sw_id FROM contract_sw WHERE entity_id IN (
          SELECT entity_id FROM contract_cand JOIN denom USING(entity_id)
          WHERE sandwich_txs*1.0/total_entity_swaps>=?)
        UNION ALL
        SELECT entity_id,entity_type,sw_id FROM member_sw WHERE entity_id IN (
          SELECT entity_id FROM sender_cand JOIN denom USING(entity_id)
          WHERE sandwich_txs*1.0/total_entity_swaps>=?)
          AND sw_id NOT IN (SELECT sw_id FROM contract_sw)""", [dens, dens])
    con.execute(f"""
        CREATE TEMP TABLE final AS
        SELECT f.* REPLACE (COALESCE(c.sandwich_txs,f.sandwich_txs) AS sandwich_txs),
               c.identity_address,COALESCE(m.senders,[]) member_senders,
               d.total_entity_swaps,
               COALESCE(c.sandwich_txs,f.sandwich_txs)*1.0/d.total_entity_swaps
                 entity_density,
               f.entity_id source_entity_id
        FROM ({STATS.format(src='final_sw')}) f JOIN denom d USING(entity_id)
        LEFT JOIN contract_cand c USING(entity_id)
        LEFT JOIN (SELECT entity_id,LIST(sender ORDER BY sender) senders
                   FROM members GROUP BY 1) m USING(entity_id)""")
    con.execute("DELETE FROM final WHERE NOT (sw_count>=? AND profit_rate>=? "
                "AND entity_density>=?)", [n, rate, dens])
    con.execute("DELETE FROM final_sw WHERE entity_id NOT IN (SELECT entity_id FROM final)")
    # A retained pair whose sandwiches all call one address takes that address
    # as its label. Two pairs with one address, or a pair whose label is already
    # a retained contract, would give one entity_id to two bots.
    con.execute("""
        CREATE TEMP TABLE relabel AS
        SELECT entity_id src,MIN(front_to) addr FROM pair_sw
        WHERE entity_id IN (SELECT entity_id FROM final)
        GROUP BY 1 HAVING COUNT(DISTINCT front_to)=1""")
    clash = con.execute("""
        SELECT addr,LIST(src ORDER BY src) FROM relabel GROUP BY addr
        HAVING COUNT(*)>1 OR 'contract:'||addr IN (SELECT entity_id FROM final)
        ORDER BY addr""").fetchall()
    if clash:
        raise SystemExit("pair entities would share an address label: " + "; ".join(
            f"contract:{addr} <- {', '.join(srcs)}" for addr, srcs in clash))
    for table in ("final", "final_sw"):
        con.execute(f"""UPDATE {table} t SET entity_id='contract:'||r.addr
                        FROM relabel r WHERE t.entity_id=r.src""")
    con.execute("UPDATE final f SET identity_address=SUBSTR(entity_id,10) "
                "WHERE identity_address IS NULL AND entity_id LIKE 'contract:%'")
    write(con, "final", "final_sw", "")
    if a.private:
        private(con, a)
        write(con, "pfinal", "pfinal_sw", "_private")


def private(con, a):
    con.execute("""
        CREATE TEMP TABLE vis AS
        SELECT sw_id,BOOL_OR(v='private') has_private,BOOL_OR(v='public') has_public,
               BOOL_OR(v='unknown') has_unknown
        FROM (SELECT x.sw_id,COALESCE(t.visibility,'unknown') v
              FROM vic x SEMI JOIN final_sw USING(sw_id)
              LEFT JOIN tx_visibility t ON t.tx_hash=x.tx) GROUP BY 1""")
    con.execute("""
        CREATE TEMP TABLE pstats AS
        WITH c AS (SELECT f.entity_id,COUNT(*) all_sw_count,
                          COUNT(*) FILTER (WHERE has_private) sw_count,
                          COUNT(*) FILTER (WHERE has_private AND s.win) profitable,
                          COUNT(*) FILTER (WHERE has_private AND NOT has_public
                                           AND NOT has_unknown) strict_private_sw_count
                   FROM final_sw f JOIN sw s USING(sw_id) JOIN vis USING(sw_id)
                   GROUP BY 1),
             t AS (SELECT f.entity_id,COUNT(DISTINCT l.tx) sandwich_txs
                   FROM final_sw f JOIN vis USING(sw_id) JOIN leg l USING(sw_id)
                   JOIN final e USING(entity_id)
                   WHERE has_private AND (e.entity_type='execution_contract'
                                          OR list_contains(e.member_senders,l.sender))
                   GROUP BY 1)
        SELECT * FROM c JOIN t USING(entity_id)""")
    con.execute("""
        CREATE TEMP TABLE pfinal AS
        SELECT e.* REPLACE (p.sw_count AS sw_count,p.profitable AS profitable,
                 p.profitable*1.0/p.sw_count AS profit_rate,
                 p.sandwich_txs AS sandwich_txs,
                 p.sandwich_txs*1.0/e.total_entity_swaps AS entity_density),
               p.all_sw_count,p.strict_private_sw_count,
               p.strict_private_sw_count*1.0/p.all_sw_count private_share
        FROM final e JOIN pstats p USING(entity_id)""")
    con.execute("""
        DELETE FROM pfinal WHERE NOT (sw_count>=? AND profit_rate>=?
                                      AND entity_density>=? AND private_share>=?)""",
                [a.min_sandwiches, a.min_profit_rate, a.min_density, a.min_private_share])
    con.execute("""
        CREATE TEMP TABLE pfinal_sw AS
        SELECT f.* FROM final_sw f JOIN vis USING(sw_id)
        WHERE has_private AND entity_id IN (SELECT entity_id FROM pfinal)""")


def write(con, entities, membership, suffix):
    con.execute(f"""
        CREATE OR REPLACE TABLE main.bot_entities{suffix} AS
        SELECT entity_id,entity_type,identity_address,member_senders,sw_count,
               profitable,profit_rate,sandwich_txs,total_entity_swaps,entity_density,
               {'all_sw_count,strict_private_sw_count,private_share,' if suffix else ''}
               source_entity_id
        FROM {entities} ORDER BY sw_count DESC,entity_id""")
    con.execute(f"""
        CREATE OR REPLACE TABLE main.bot_entity_sandwiches{suffix} AS
        SELECT f.entity_id,f.entity_type,f.sw_id source_sw_id,s.front_tx,s.back_tx,s.pool
        FROM {membership} f JOIN sw s USING(sw_id) ORDER BY f.sw_id""")
    print(f"bot_entities{suffix}", con.execute(f"""
        SELECT entity_type,COUNT(*),SUM(sw_count) FROM bot_entities{suffix}
        GROUP BY 1 ORDER BY 1""").fetchall())


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=["clean", "select"])
    ap.add_argument("--db", required=True, help="DuckDB file that receives the output")
    ap.add_argument("--sandwiches", default="sandwiches")
    ap.add_argument("--swaps", default="swaps", help="swaps of the study window")
    ap.add_argument("--senders", default="swap_tx_senders",
                    help="(tx_hash, from_addr) for the swap transactions")
    ap.add_argument("--min-sandwiches", type=int, default=100)
    ap.add_argument("--min-profit-rate", type=float, default=0.6)
    ap.add_argument("--min-density", type=float, default=0.25)
    ap.add_argument("--private", action="store_true", help="Ethereum protected-flow scope")
    ap.add_argument("--min-private-share", type=float, default=0.66)
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--memory-limit", default="16GB")
    ap.add_argument("--temp-directory")
    a = ap.parse_args()
    con = duckdb.connect(a.db, config={"TimeZone": "UTC"})
    con.execute(f"SET threads={a.threads}")
    con.execute(f"SET memory_limit='{a.memory_limit}'")
    if a.temp_directory:
        con.execute("SET temp_directory=?", [a.temp_directory])
    if a.step == "clean":
        clean(con, a.sandwiches, a.swaps)
    else:
        select(con, a)


if __name__ == "__main__":
    main()
