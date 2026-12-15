"""Rebuild sandwich_victim_vis from the current `sandwiches` table + `tx_visibility`.

One row per (sandwich, victim_tx). sw_id = sandwiches.rowid (the key the
sandwiches_only_private/_only_public views join on). victim_vis is the victim
tx's mempool visibility from tx_visibility, or 'unknown' when the victim tx is
absent from tx_visibility.

MUST be re-run after any change to the `sandwiches` table (e.g. re-detection) or
to tx_visibility, because the views key on rowid which is positional.

Usage:
    python build_sandwich_victim_vis.py --db swaps_ethereum.duckdb
"""
import argparse
import duckdb
import sys
import os


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="swaps_ethereum.duckdb")
    ap.add_argument("--memory-limit-gb", type=float, default=32)
    ap.add_argument("--threads", type=int, default=8)
    args = ap.parse_args()
    if not os.path.exists(args.db):
        sys.exit(f"DB not found: {args.db}")

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    con.execute(f"SET memory_limit='{args.memory_limit_gb}GB'")
    con.execute(f"SET threads={args.threads}")

    for t in ("sandwiches", "tx_visibility"):
        if con.execute("SELECT COUNT(*) FROM sqlite_master WHERE name=?", [t]).fetchone()[0] == 0:
            sys.exit(f"required table missing: {t}")

    print("rebuilding sandwich_victim_vis ...", flush=True)
    con.execute("DROP TABLE IF EXISTS sandwich_victim_vis")
    con.execute("""
        CREATE TABLE sandwich_victim_vis AS
        WITH exploded AS (
            SELECT
                s.rowid AS sw_id,
                s.front_tx,
                s.back_tx,
                UNNEST(s.victim_txs) AS victim_tx
            FROM sandwiches s
        )
        SELECT
            e.sw_id,
            e.front_tx,
            e.back_tx,
            e.victim_tx,
            COALESCE(tv.visibility, 'unknown') AS victim_vis
        FROM exploded e
        LEFT JOIN tx_visibility tv ON tv.tx_hash = e.victim_tx
    """)

    n = con.execute("SELECT COUNT(*) FROM sandwich_victim_vis").fetchone()[0]
    print(f"  sandwich_victim_vis: {n:,} rows", flush=True)
    print("  victim_vis distribution:", flush=True)
    for r in con.execute("""
        SELECT victim_vis, COUNT(*) FROM sandwich_victim_vis GROUP BY 1 ORDER BY 2 DESC
    """).fetchall():
        print(f"    {r[0]:10s} {r[1]:,}", flush=True)
    con.close()


if __name__ == "__main__":
    main()
