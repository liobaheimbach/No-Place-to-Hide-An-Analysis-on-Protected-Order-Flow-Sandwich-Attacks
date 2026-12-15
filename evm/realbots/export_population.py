#!/usr/bin/env python3
"""Export the paper population of one chain to CSV.

The population is the sandwiches that the membership table assigns to the
entities in `<mutual-dir>/real_bots.parquet`, joined to `sandwiches` on
(front_tx, back_tx, pool), minus the attacks in
`<mutual-dir>/excluded_attacks.parquet` (see the "Paper population" section of
evm/README.md).

Outputs, in --out-dir:
  <chain>_population_sandwiches.csv      one row per sandwich, with its entity,
                                         UTC date of the front-run block (from
                                         block_times), pool tokens and token
                                         symbols
  <chain>_population_private_victims.csv (front_tx, victim_tx, back_tx) of
                                         every victim the --visibility table
                                         labels private; written only with
                                         --visibility

The back-run analysis reads both Ethereum files; the bot clustering reads the
entity_id column of the sandwich file. The database is opened read-only.

Usage:
  python export_population.py --db swaps_base.duckdb --chain base \
      --mutual-dir mutual_attacks
  python export_population.py --db swaps_ethereum.duckdb --chain ethereum \
      --mutual-dir mutual_attacks --members bot_entity_sandwiches_private \
      --visibility tx_visibility
"""
import argparse
from pathlib import Path

import duckdb


def q(path):
    return "'" + str(path).replace("'", "''") + "'"


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--db", required=True)
    ap.add_argument("--chain", required=True, help="prefix of the output file names")
    ap.add_argument("--mutual-dir", required=True,
                    help="output directory of exclude_mutual_attacks.py")
    ap.add_argument("--out-dir", default="exports")
    ap.add_argument("--sandwiches", default="sandwiches")
    ap.add_argument("--members", default="bot_entity_sandwiches",
                    help="(entity_id, front_tx, back_tx, pool) of every attributed sandwich")
    ap.add_argument("--block-times", default="block_times",
                    help="(block, ts) with ts in Unix seconds")
    ap.add_argument("--visibility",
                    help="(tx_hash, visibility) per transaction; writes the private-victim file")
    a = ap.parse_args()

    mutual = Path(a.mutual_dir)
    bots, excluded = mutual / "real_bots.parquet", mutual / "excluded_attacks.parquet"
    for p in (bots, excluded):
        if not p.is_file():
            raise SystemExit(f"missing {p}; run exclude_mutual_attacks.py first")
    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    sw_csv = out / f"{a.chain}_population_sandwiches.csv"
    pv_csv = out / f"{a.chain}_population_private_victims.csv"

    con = duckdb.connect(a.db, read_only=True, config={"TimeZone": "UTC"})
    con.execute(f"""CREATE TEMP TABLE pop AS
        SELECT m.entity_id, s.* REPLACE (list_sort(s.victim_txs) AS victim_txs,
                                         list_sort(s.victim_addresses) AS victim_addresses)
        FROM {a.members} m
        JOIN {a.sandwiches} s USING (front_tx, back_tx, pool)
        WHERE m.entity_id IN (SELECT bot FROM read_parquet({q(bots)}))
          AND NOT EXISTS (
              SELECT 1 FROM read_parquet({q(excluded)}) x
              WHERE x.front_tx = s.front_tx AND x.back_tx = s.back_tx
                AND x.pool = s.pool)""")
    undated = con.execute(f"""SELECT COUNT(*) FROM pop
        WHERE front_block NOT IN (SELECT block FROM {a.block_times})""").fetchone()[0]
    if undated:
        raise SystemExit(f"ABORT: {undated} sandwiches have no {a.block_times} row "
                         "for their front-run block")

    con.execute(f"""COPY (
        SELECT s.front_tx, s.back_tx, s.front_block, s.back_block, s.blocks_apart,
               s.txs_apart, CAST(to_timestamp(bt.ts) AS DATE) AS date, s.entity_id, s.pool,
               s.front_version AS swap_version, s.sandwich_type, s.split_leg,
               s.n_front_legs, s.n_back_legs,
               p.token0 AS token0_addr, p.token1 AS token1_addr,
               t0.symbol AS token0_symbol, t1.symbol AS token1_symbol,
               s.front_token_in, s.front_token_out,
               s.front_amount_in, s.front_amount_out, s.back_amount_in, s.back_amount_out,
               s.bot_profit_token_in, s.victim_count, s.unique_victims,
               s.total_victim_amount_in, s.victim_txs, s.victim_addresses,
               s.front_tx_list, s.back_tx_list
        FROM pop s
        JOIN {a.block_times} bt ON bt.block = s.front_block
        LEFT JOIN pools p ON p.pool = s.pool
        LEFT JOIN tokens t0 ON t0.address = p.token0
        LEFT JOIN tokens t1 ON t1.address = p.token1
        ORDER BY s.front_block, s.front_tx, s.pool
    ) TO {q(sw_csv)} (HEADER, DELIMITER ',')""")
    written = [sw_csv]
    if a.visibility:
        con.execute(f"""COPY (
            SELECT DISTINCT v.front_tx, v.victim_tx, v.back_tx
            FROM (SELECT front_tx, back_tx, UNNEST(victim_txs) AS victim_tx FROM pop) v
            JOIN {a.visibility} tv ON tv.tx_hash = v.victim_tx
            WHERE tv.visibility = 'private'
            ORDER BY v.front_tx, v.victim_tx
        ) TO {q(pv_csv)} (HEADER, DELIMITER ',')""")
        written.append(pv_csv)
    con.close()
    print("wrote " + ", ".join(str(p) for p in written))


if __name__ == "__main__":
    main()
