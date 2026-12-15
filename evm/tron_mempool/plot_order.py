#!/usr/bin/env python3
"""Figure: Tron mempool arrival gap vs. block order (from analyze.py's pairs_by_gap.csv).
(a) distribution of the arrival difference, for all compared pairs and for the pairs in
    which the later-seen transaction sits earlier in the block;
(b) share of pairs in which the later-seen transaction sits earlier, per arrival difference.
Usage: plot_order.py OUTDIR (the --out directory of analyze.py)"""
import sys, csv
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

matplotlib.rc("font", family="serif", size=6.3)
C_ALL = "#05668D"; C_OV = "#DA3E52"
out = sys.argv[1]
rows = list(csv.DictReader(open(f"{out}/pairs_by_gap.csv")))
k = np.array([int(r["k"]) for r in rows]); P = np.array([int(r["pairs"]) for r in rows]); O = np.array([int(r["overtaken"]) for r in rows])
KCUT = 10                                   # gaps of 1..10 polls (0.3..3.0 s), then pooled
lab = [f"{0.3*i:.1f}" for i in range(1, KCUT + 1)] + [">3"]
p = np.r_[P[k <= KCUT], P[k > KCUT].sum()]; o = np.r_[O[k <= KCUT], O[k > KCUT].sum()]
x = np.arange(len(p))

# Stacked panels, boxed full-width legend above each.
fig, (a1, a2) = plt.subplots(2, 1, figsize=(3.7, 2.6))
fig.subplots_adjust(top=0.91, bottom=0.14, left=0.13, right=0.985, hspace=0.62)
LEG = dict(facecolor="white", framealpha=1, loc="lower left", bbox_to_anchor=(0., 1.04, 1., .12),
           ncol=2, mode="expand", borderaxespad=0., handlelength=0.9, columnspacing=0.8,
           handletextpad=0.4, borderpad=0.35)
w = 0.4
a1.bar(x - w/2, 100 * p / p.sum(), w, color=C_ALL, linewidth=0, label="all pairs")
a1.bar(x + w/2, 100 * o / o.sum(), w, color=C_OV, linewidth=0, label="pairs with later tx placed first")
a1.set_ylabel("share of pairs (%)")
a1.legend(**LEG)
a2.plot(x, 100 * o / p, color=C_OV, marker="o", ms=2.2, lw=0.9, label="share of pairs with later tx placed first")
a2.set_yscale("log")
a2.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:g}"))
a2.set_ylabel("share of pairs (%)"); a2.set_xlabel("arrival difference (s)")
a2.legend(**dict(LEG, ncol=1))
for ax in (a1, a2):
    ax.set_xticks(x); ax.set_xticklabels(lab)
    ax.grid(alpha=0.25, lw=0.4); ax.set_axisbelow(True)
fig.savefig(f"{out}/tron_mempool_order.pdf")
fig.savefig(f"{out}/tron_mempool_order.png", dpi=300)
print("wrote", f"{out}/tron_mempool_order.pdf")
for i in range(len(p)):
    print(lab[i], p[i], o[i], f"{100*p[i]/p.sum():.2f}% of pairs", f"{100*o[i]/o.sum():.2f}% of overtakes", f"share {100*o[i]/p[i]:.3f}%")
