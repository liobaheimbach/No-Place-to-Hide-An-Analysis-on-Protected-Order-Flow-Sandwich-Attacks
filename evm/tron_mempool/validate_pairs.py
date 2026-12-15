#!/usr/bin/env python3
"""Check the pair logic of analyze.py against the observer's own per-block scores:
on ALL txs seen before the block was fetched (the observer's set), recompute
tied pairs and the inversion share with analyze.py's pair construction, for every
block in the window, and compare with blocks (inversions, tied_pairs, n_seen).
Exits with status 1 on any mismatch.

Usage:
  python validate_pairs.py --data tron_mempool --start 2026-12-06 --end 2026-12-08
"""
import argparse, sys
import numpy as np

from tron_data import connect, window

ap = argparse.ArgumentParser()
ap.add_argument("--data", required=True, help="observer output or export_window.py output")
ap.add_argument("--start", required=True)
ap.add_argument("--end", required=True)
a = ap.parse_args()

con = connect(a.data)
lo, hi = window(con, a.start, a.end)
b = con.execute(f"""SELECT block, inversions, tied_pairs, n_seen FROM blocks
   WHERE ts >= {lo} AND ts < {hi} ORDER BY block""").fetchnumpy()
tx = con.execute(f"""SELECT t.block, t.block_pos, t.first_poll FROM txs t
   WHERE t.block BETWEEN {int(b['block'].min())} AND {int(b['block'].max())} AND t.first_poll IS NOT NULL
   ORDER BY t.block, t.block_pos""").fetchnumpy()
ref = {int(k): (i, int(t), int(n)) for k, i, t, n in zip(b["block"], b["inversions"], b["tied_pairs"], b["n_seen"])}
bounds = np.flatnonzero(np.diff(tx["block"])) + 1
bad = checked = 0
for s, e in zip(np.r_[0, bounds], np.r_[bounds, len(tx["block"])]):
    blk = int(tx["block"][s]); pos = tx["block_pos"][s:e]; poll = tx["first_poll"][s:e]
    if blk not in ref: continue
    dk = poll[None, :] - poll[:, None]
    later = dk > 0; ov = later & (pos[None, :] < pos[:, None])
    n = len(pos); tied = (n * (n - 1) // 2) - int(later.sum())      # unordered pairs with equal poll
    inv = ov.sum() / later.sum() if later.any() else None
    ri, rt, rn = ref[blk]; checked += 1
    ok = (rn == n) and (rt == tied) and (inv is None or abs(inv - ri) < 1e-12)
    if not ok:
        bad += 1
        if bad <= 5: print("MISMATCH", blk, (n, tied, inv), (rn, rt, ri))
print(f"blocks checked {checked:,}, mismatches {bad}")
sys.exit(1 if bad else 0)
