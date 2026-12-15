#!/usr/bin/env python3
"""Tron mempool arrival order vs. block order.

Window: blocks whose timestamp falls in [--start, --end) UTC.
Only block transactions first seen in the pending pool strictly before the block
timestamp are compared; arrival = first poll (0.3 s apart), so txs first seen in the same
poll are tied and not compared.

For every ordered pair (a, b) in the same block with a seen k >= 1 polls before b,
b OVERTAKES a when b sits earlier in the block. Outputs (--out):
  pairs_by_gap.csv    k, gap_s (mean first_ts difference), pairs, overtaken, share
  victim_curve.csv    x_s, share of txs overtaken by >= 1 tx first seen >= x_s later
  summary.json        window, blocks, txs, coverage, per-block stats

Usage:
  python analyze.py --data tron_mempool --start 2026-12-06 --end 2026-12-08 --out out
"""
import argparse, json, os, time
import numpy as np

from tron_data import connect, window

KMAX = 40                       # 40 polls = 12 s; larger gaps pooled into the last bin
XS = [0.3, 0.6, 1.0, 1.5, 2.0, 3.0, 6.0]

ap = argparse.ArgumentParser()
ap.add_argument("--data", required=True, help="observer output or export_window.py output")
ap.add_argument("--start", required=True)
ap.add_argument("--end", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--max-poll-gap", type=float, default=None,
                help="robustness: drop blocks whose compared txs span a poll gap longer than this (s)")
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)

con = connect(a.data)
lo, hi = window(con, a.start, a.end)
blk = con.execute(f"""SELECT block, ts, n_txs, n_seen, n_seen_before_ts, kendall_tau_b, inversions
    FROM blocks WHERE ts >= {lo} AND ts < {hi} ORDER BY block""").fetchnumpy()
b0, b1 = int(blk["block"].min()), int(blk["block"].max())
t0 = time.time()
tx = con.execute(f"""SELECT t.block, t.block_pos, t.first_poll, t.first_ts
    FROM txs t
    JOIN (SELECT block, ts FROM blocks
          WHERE block BETWEEN {b0} AND {b1} AND ts >= {lo} AND ts < {hi}) b USING (block)
    WHERE t.first_ts IS NOT NULL AND t.first_ts < b.ts
    ORDER BY t.block, t.block_pos""").fetchnumpy()
print(f"loaded {len(tx['block']):,} txs in {time.time()-t0:.0f}s", flush=True)
# Arrival differences are counted in polls. A stalled poll would label a long wait as one
# poll, so --max-poll-gap drops blocks whose arrivals span such a stall.
gap_lo = gap_hi = None
if a.max_poll_gap is not None:
    g = con.execute(f"""SELECT prev, t_start FROM (SELECT t_start, lag(t_start) OVER (ORDER BY poll) prev
        FROM polls)
        WHERE t_start - prev > {a.max_poll_gap} ORDER BY prev""").fetchnumpy()
    gap_lo, gap_hi = g["prev"], g["t_start"]
    print(f"poll gaps > {a.max_poll_gap}s: {len(gap_lo)}", flush=True)
blk_ts = dict(zip(blk["block"].tolist(), blk["ts"].tolist()))
skipped_gap = 0

pairs = np.zeros(KMAX + 1, np.int64); over = np.zeros(KMAX + 1, np.int64)
gapsum = np.zeros(KMAX + 1); gapn = np.zeros(KMAX + 1, np.int64)
n_tx = 0; overtaken_by = {x: 0 for x in XS}
blk_any1s = 0; nblk = 0
bounds = np.flatnonzero(np.diff(tx["block"])) + 1
for s, e in zip(np.r_[0, bounds], np.r_[bounds, len(tx["block"])]):
    pos = tx["block_pos"][s:e]; poll = tx["first_poll"][s:e]; ft = tx["first_ts"][s:e]
    if len(pos) < 2:
        continue
    if gap_lo is not None:
        lo_t, hi_t = ft.min(), blk_ts[int(tx["block"][s])]
        if np.any((gap_hi > lo_t) & (gap_lo < hi_t)):   # a stall overlaps [first arrival, block ts]
            skipped_gap += 1
            continue
    nblk += 1; n_tx += len(pos)
    dk = poll[None, :] - poll[:, None]            # [a, b]: polls from a's arrival to b's
    later = dk > 0
    ov = later & (pos[None, :] < pos[:, None])    # b arrived later but sits before a
    k = np.minimum(dk[later], KMAX)
    pairs += np.bincount(k, minlength=KMAX + 1)
    over += np.bincount(np.minimum(dk[ov], KMAX), minlength=KMAX + 1)
    dt = (ft[None, :] - ft[:, None])[later]
    gapsum += np.bincount(k, weights=dt, minlength=KMAX + 1); gapn += np.bincount(k, minlength=KMAX + 1)
    dto = np.where(ov, ft[None, :] - ft[:, None], -1.0)
    mx = dto.max(axis=1)                           # largest lead of any overtaker, per tx a
    for x in XS:
        overtaken_by[x] += int((mx >= x).sum())
    blk_any1s += int((mx >= 1.0).any())
print(f"blocks {nblk:,}  txs {n_tx:,}  in {time.time()-t0:.0f}s", flush=True)

with open(f"{a.out}/pairs_by_gap.csv", "w") as f:
    f.write("k,gap_s,pairs,overtaken,share\n")
    for k in range(1, KMAX + 1):
        if pairs[k]:
            f.write(f"{k},{gapsum[k]/gapn[k]:.3f},{pairs[k]},{over[k]},{over[k]/pairs[k]:.5f}\n")
with open(f"{a.out}/victim_curve.csv", "w") as f:
    f.write("x_s,txs,overtaken,share\n")
    for x in XS:
        f.write(f"{x},{n_tx},{overtaken_by[x]},{overtaken_by[x]/n_tx:.5f}\n")
tot_p = int(pairs[1:].sum()); tot_o = int(over[1:].sum())
summ = dict(window=[a.start, a.end], blocks_in_window=int(len(blk["block"])), blocks_compared=nblk,
            max_poll_gap=a.max_poll_gap, blocks_skipped_poll_gap=skipped_gap,
            block_range=[b0, b1], block_txs=int(blk["n_txs"].sum()),
            seen_any=int(blk["n_seen"].sum()), seen_before_ts=int(blk["n_seen_before_ts"].sum()),
            txs_compared=n_tx, pairs_untied=tot_p, pairs_overtaken=tot_o, share_overtaken=tot_o / tot_p,
            median_tau_b=float(np.nanmedian(blk["kendall_tau_b"].astype(float))),
            blocks_with_overtake_ge_1s=blk_any1s,
            overtaken_by_later=dict((str(x), overtaken_by[x] / n_tx) for x in XS))
json.dump(summ, open(f"{a.out}/summary.json", "w"), indent=1)
print(json.dumps(summ, indent=1))
