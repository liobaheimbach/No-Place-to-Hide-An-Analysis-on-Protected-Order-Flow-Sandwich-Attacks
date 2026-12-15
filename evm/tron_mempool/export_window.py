#!/usr/bin/env python3
"""Write the observer tables of one block-timestamp window as Parquet.

blocks.parquet  blocks with timestamp in [--start, --end) UTC
txs.parquet     every row of txs.csv for those blocks
polls.parquet   the contiguous poll range from the poll before the earliest
                first sighting of those transactions to the later of their
                latest first sighting and the first poll starting at or after
                --end, so the previous-poll backend and poll gaps are defined
                for every compared transaction. host_id is replaced by a small
                integer per backend, numbered in order of first appearance in
                that range, and node_id is dropped, so no provider identifier
                is written

seen.csv is not needed by the analysis and is not exported.

Usage:
  python export_window.py --raw tron_mempool_order_72h \
      --start 2026-12-06 --end 2026-12-08 --out tron_mempool
"""
import argparse
import os

from tron_data import connect, lit, window


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--raw", required=True, help="observer --out directory (CSV)")
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=4)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    con = connect(a.raw, threads=a.threads)
    lo, hi = window(con, a.start, a.end)
    opts = "(FORMAT PARQUET, COMPRESSION ZSTD)"
    con.execute(f"""CREATE TEMP TABLE wb AS
        SELECT * FROM blocks WHERE ts >= {lo} AND ts < {hi}""")
    b0, b1 = con.execute("SELECT min(block), max(block) FROM wb").fetchone()
    con.execute(f"""CREATE TEMP TABLE wt AS
        SELECT * FROM txs WHERE block BETWEEN {b0} AND {b1}
          AND block IN (SELECT block FROM wb)""")
    p0, p1 = con.execute(f"""SELECT min(first_poll) - 1,
        greatest(max(first_poll), (SELECT min(poll) FROM polls WHERE t_start >= {hi}))
        FROM wt""").fetchone()
    con.execute(f"COPY (SELECT * FROM wb ORDER BY block) TO "
                f"{lit(os.path.join(a.out, 'blocks.parquet'))} {opts}")
    con.execute(f"COPY (SELECT * FROM wt ORDER BY block, block_pos) TO "
                f"{lit(os.path.join(a.out, 'txs.parquet'))} {opts}")
    con.execute(f"""CREATE TEMP TABLE wp AS
        SELECT * FROM polls WHERE poll BETWEEN {p0} AND {p1}""")
    con.execute("""CREATE TEMP TABLE backend AS
        SELECT host_id, CAST(row_number() OVER (ORDER BY min(poll)) AS INTEGER) AS backend
        FROM wp WHERE host_id IS NOT NULL GROUP BY host_id""")
    con.execute(f"""COPY (
        SELECT p.poll, p.t_start, p.t_end, p.status, b.backend AS host_id,
               p.list_size, p.n_new, p.error
        FROM wp p LEFT JOIN backend b USING (host_id)
        ORDER BY p.poll) TO {lit(os.path.join(a.out, 'polls.parquet'))} {opts}""")
    print(f"wrote blocks {b0}..{b1} and polls {p0}..{p1} to {a.out}")


if __name__ == "__main__":
    main()
