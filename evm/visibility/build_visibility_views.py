#!/usr/bin/env python3
"""Create the Ethereum private/public sandwich views over `sandwich_victim_vis`.

  sandwiches_only_private   >= 1 private victim (mixed private/public qualify)
  sandwiches_only_public    >= 1 public victim and no private victim

The views key on `sandwiches.rowid`, which is positional: re-run this (and
build_sandwich_victim_vis.py before it) after anything that rewrites
`sandwiches`.

Usage:
  build_visibility_views.py --db swaps_ethereum.duckdb
"""
import argparse
import duckdb

VIEWS = {
    "sandwiches_only_private": """
        WITH p AS (SELECT sw_id, bool_or(victim_vis = 'private') hp
                   FROM sandwich_victim_vis GROUP BY 1)
        SELECT s.* FROM sandwiches s
        WHERE s.rowid = ANY(SELECT sw_id FROM p WHERE hp)""",
    "sandwiches_only_public": """
        WITH p AS (SELECT sw_id, bool_or(victim_vis = 'public') hu,
                          bool_or(victim_vis = 'private') hp
                   FROM sandwich_victim_vis GROUP BY 1)
        SELECT s.* FROM sandwiches s
        WHERE s.rowid = ANY(SELECT sw_id FROM p WHERE hu AND NOT hp)""",
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="swaps_ethereum.duckdb")
    args = ap.parse_args()

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    for name, sql in VIEWS.items():
        con.execute(f"CREATE OR REPLACE VIEW {name} AS {sql}")
        n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
        print(f"{name}: {n:,} sandwiches")
    con.close()


if __name__ == "__main__":
    main()
