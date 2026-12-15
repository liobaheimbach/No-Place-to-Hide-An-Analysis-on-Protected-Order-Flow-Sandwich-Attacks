#!/usr/bin/env python3
"""Robustness: is the sub-second overtaking an effect of the provider's load balancer?
Split pairs (a seen k polls before b) by whether the poll in which b first appeared was
served by the same backend (host_id) as the poll right before it. If same-backend pairs
overtake as often, b's late first sighting is not a backend switch.

Usage:
  python robust_host.py --data tron_mempool --start 2026-12-06 --end 2026-12-08 --out out
"""
import argparse, json, os
import numpy as np

from tron_data import connect, window

ap = argparse.ArgumentParser()
ap.add_argument("--data", required=True, help="observer output or export_window.py output")
ap.add_argument("--start", required=True)
ap.add_argument("--end", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)

con = connect(a.data)
lo, hi = window(con, a.start, a.end)
con.execute("""CREATE TABLE ph AS SELECT poll, (host_id = lag(host_id) OVER (ORDER BY poll)) AS same_prev
  FROM polls""")
tx = con.execute(f"""SELECT t.block, t.block_pos, t.first_poll, coalesce(ph.same_prev, false) sp
  FROM txs t
  JOIN (SELECT block, ts FROM blocks WHERE ts >= {lo} AND ts < {hi}) b USING (block)
  JOIN ph ON ph.poll = t.first_poll
  WHERE t.first_ts IS NOT NULL AND t.first_ts < b.ts ORDER BY t.block, t.block_pos""").fetchnumpy()
K = 4; P = np.zeros((2, K + 1), np.int64); O = np.zeros((2, K + 1), np.int64)
bounds = np.flatnonzero(np.diff(tx["block"])) + 1
for s, e in zip(np.r_[0, bounds], np.r_[bounds, len(tx["block"])]):
    pos = tx["block_pos"][s:e]; poll = tx["first_poll"][s:e]; sp = tx["sp"][s:e].astype(int)
    dk = poll[None, :] - poll[:, None]
    m = (dk > 0) & (dk <= K); ov = m & (pos[None, :] < pos[:, None])
    spb = np.broadcast_to(sp[None, :], dk.shape)
    for g in (0, 1):
        P[g] += np.bincount(dk[m & (spb == g)], minlength=K + 1)
        O[g] += np.bincount(dk[ov & (spb == g)], minlength=K + 1)
res = {("same_backend" if g else "backend_switch"): {k: [int(P[g, k]), int(O[g, k]), round(O[g, k] / P[g, k], 5)] for k in range(1, K + 1)} for g in (0, 1)}
print(json.dumps(res, indent=1))
json.dump(res, open(f"{a.out}/robust_host.json", "w"), indent=1)
