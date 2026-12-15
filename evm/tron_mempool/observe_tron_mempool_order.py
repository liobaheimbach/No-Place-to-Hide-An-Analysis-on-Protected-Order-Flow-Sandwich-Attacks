#!/usr/bin/env python3
"""
Observe whether TRON blocks include transactions in the order they appeared in the mempool.

java-tron has no pending-tx subscription (eth_newPendingTransactionFilter is
"method not found" on the JSON-RPC shim), so the stream is built by polling the
node's pending pool:
  POST <base>/wallet/gettransactionlistfrompending  -> {"txId": [...]}
That list is built from a HashSet (Manager.getTxListFromPending), so its order
is hash order and carries no arrival information. A txid's arrival is therefore
only the poll it first appeared in; txs first seen in the same poll are tied.

In parallel, every new block is fetched with /wallet/getblockbynum, and its tx
order is compared with the arrival order of the txs we saw first:
  - coverage    = share of block txs seen in the pending pool before the block
                  was fetched (includes txs first seen just after the block's
                  timestamp; n_seen_before_ts counts the strict subset)
  - kendall tau-b = rank correlation between arrival poll and block position,
                  ties in arrival handled (1 = same order, 0 = unrelated)
  - inversions  = share of discordant pairs among pairs not tied in arrival

An RPC endpoint may load-balance across backends whose pools differ, so every
poll is logged with the backend that served it (x-host-id / x-node-id response
headers, empty if the endpoint does not set them). This is the view of the
nodes we poll: a block producer's pool can differ from it.

Output (in --out):
  polls.csv   poll, t_start, t_end, status, host_id, node_id, list_size, n_new, error
  seen.csv    txid, first_poll, first_ts -- every txid the first time it appears,
              whether or not it is ever included, and also when first seen only
              after its block was fetched; join to txs.csv offline. A txid pending
              longer than --max-age gets a second row.
  txs.csv     txid, first_poll, first_ts, block, block_pos (first_* as known when
              the block was fetched)
  blocks.csv  block, block_id, parent_hash, ts, fetch_ts, n_txs, n_seen,
              n_seen_before_ts, coverage, kendall_tau_b, inversions, tied_pairs

Usage:
  export TRON_RPC_URL=https://<your-tron-node>
  python observe_tron_mempool_order.py --minutes 10
  python observe_tron_mempool_order.py --minutes 4320 --out tron_mempool_order_72h
"""
import argparse
import asyncio
import csv
import os
import time
from pathlib import Path

import aiohttp
import numpy as np
from scipy.stats import kendalltau

# Wallet-API root of a Tron full node (e.g. https://<node>, without /jsonrpc).
# Taken from --rpc or the TRON_RPC_URL environment variable.
RPC_ENV = "TRON_RPC_URL"


class State:
    def __init__(self):
        self.seen = {}        # txid -> (poll_no, ts), insertion-ordered by first_ts
        self.polls = 0
        self.poll_errors = 0

    def evict_seen_before(self, cutoff):
        """Drop txids first seen before cutoff so memory stays bounded on long runs.
        A txid that is pending after eviction is re-added as new, so --max-age must
        exceed any delay worth measuring."""
        while self.seen:
            txid = next(iter(self.seen))
            if self.seen[txid][1] >= cutoff:
                break
            del self.seen[txid]


async def post(session, base, path, body=None):
    async with session.post(f"{base}/wallet/{path}", json=body or {}) as r:
        return await r.json(content_type=None)


async def poll_pending(session, base, st, interval, stop_at, poll_w, seen_w):
    while time.time() < stop_at:
        t0 = time.time()
        st.polls += 1
        status, host, node, size, n_new, err = "", "", "", "", "", ""
        try:
            async with session.post(f"{base}/wallet/gettransactionlistfrompending", json={}) as r:
                status, host, node = r.status, r.headers.get("x-host-id", ""), r.headers.get("x-node-id", "")
                d = await r.json(content_type=None)
            # An empty pool omits txId; anything else without it is an error reply.
            if status != 200 or not isinstance(d, dict) or "Error" in d:
                raise ValueError(str(d)[:200])
            ids = d.get("txId", [])
            size, n_new = len(ids), 0
            for txid in ids:
                if txid not in st.seen:
                    st.seen[txid] = (st.polls, t0)
                    seen_w.writerow([txid, st.polls, t0])
                    n_new += 1
        except Exception as e:
            st.poll_errors += 1
            err = (str(e) or type(e).__name__)[:200]
        poll_w.writerow([st.polls, t0, time.time(), status, host, node, size, n_new, err])
        await asyncio.sleep(max(0.0, interval - (time.time() - t0)))


def score_block(block_txids, seen):
    """Compare block order with arrival poll for the txs seen beforehand."""
    hits = [(seen[t][0], pos) for pos, t in enumerate(block_txids) if t in seen]
    if len(hits) < 2:
        return len(hits), None, None, 0
    a = np.array([p for p, _ in hits])
    b = np.array([pos for _, pos in hits])
    iu = np.triu_indices(len(a), 1)
    da = np.sign(a[:, None] - a[None, :])[iu]
    db = np.sign(b[:, None] - b[None, :])[iu]
    untied = da != 0
    tied = int((~untied).sum())
    inv = float((da * db < 0).sum() / untied.sum()) if untied.any() else None
    tau = float(kendalltau(a, b).statistic) if untied.any() else None   # tau-b
    return len(hits), tau, inv, tied


async def follow_blocks(session, base, st, stop_at, tx_w, blk_w, warmup, max_age, files):
    head = None
    while time.time() < stop_at:
        try:
            head = (await post(session, base, "getnowblock"))["block_header"]["raw_data"]["number"]
            break
        except Exception:
            await asyncio.sleep(1)
    if head is None:
        print("no head block before the end of the run; no blocks scored", flush=True)
        return
    nxt = head + 1
    # Txs already pending before we started have an unknown arrival time; let the
    # pool be observed for a few blocks before scoring.
    score_from = nxt + warmup
    while time.time() < stop_at:
        try:
            blk = await post(session, base, "getblockbynum", {"num": nxt})
        except Exception:
            await asyncio.sleep(0.5)
            continue
        if not blk or "block_header" not in blk:
            await asyncio.sleep(0.5)
            continue
        fetch_ts = time.time()
        raw = blk["block_header"]["raw_data"]
        txids = [t["txID"] for t in blk.get("transactions", [])]
        ts = raw["timestamp"] / 1000
        for pos, t in enumerate(txids):
            s = st.seen.get(t)
            tx_w.writerow([t, *(s if s else ("", "")), nxt, pos])
        if nxt >= score_from:
            n_seen, tau, inv, tied = score_block(txids, st.seen)
            n_before = sum(1 for t in txids if t in st.seen and st.seen[t][1] < ts)
            cov = n_seen / len(txids) if txids else None
            blk_w.writerow([nxt, blk.get("blockID", ""), raw.get("parentHash", ""), ts, fetch_ts,
                            len(txids), n_seen, n_before, cov, tau, inv, tied])
            print(f"block {nxt}: {len(txids):4d} txs, seen {n_seen:4d} "
                  f"({(cov or 0):.0%}), tau_b={tau if tau is None else round(tau, 3)}, "
                  f"inversions={inv if inv is None else round(inv, 3)}  "
                  f"[polls={st.polls} err={st.poll_errors}]", flush=True)
        else:
            print(f"block {nxt}: warmup", flush=True)
        for f in files:
            f.flush()
        st.evict_seen_before(time.time() - max_age)
        nxt += 1


async def main_async(args):
    base = args.rpc or os.environ.get(RPC_ENV)
    if not base:
        raise SystemExit(f"set --rpc or {RPC_ENV} to the wallet-API root of a Tron node")
    base = base.rstrip("/")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    st = State()
    stop_at = time.time() + args.minutes * 60
    timeout = aiohttp.ClientTimeout(total=10)
    with open(out / "polls.csv", "w", newline="") as pf, \
         open(out / "seen.csv", "w", newline="") as sf, \
         open(out / "txs.csv", "w", newline="") as tf, \
         open(out / "blocks.csv", "w", newline="") as bf:
        poll_w, seen_w = csv.writer(pf), csv.writer(sf)
        tx_w, blk_w = csv.writer(tf), csv.writer(bf)
        poll_w.writerow(["poll", "t_start", "t_end", "status", "host_id", "node_id",
                         "list_size", "n_new", "error"])
        seen_w.writerow(["txid", "first_poll", "first_ts"])
        tx_w.writerow(["txid", "first_poll", "first_ts", "block", "block_pos"])
        blk_w.writerow(["block", "block_id", "parent_hash", "ts", "fetch_ts", "n_txs", "n_seen",
                        "n_seen_before_ts", "coverage", "kendall_tau_b", "inversions", "tied_pairs"])
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await asyncio.gather(
                poll_pending(session, base, st, args.interval, stop_at, poll_w, seen_w),
                follow_blocks(session, base, st, stop_at, tx_w, blk_w, args.warmup,
                              args.max_age, (pf, sf, tf, bf)),
            )


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--minutes", type=float, default=10)
    p.add_argument("--interval", type=float, default=0.3, help="Seconds between pending-pool polls")
    p.add_argument("--warmup", type=int, default=3, help="Blocks to observe before scoring")
    p.add_argument("--max-age", type=float, default=3600,
                   help="Seconds a seen txid is remembered (bounds memory on long runs)")
    p.add_argument("--out", default="tron_mempool_order")
    p.add_argument("--rpc", default=None, help=f"Wallet-API root URL (default: ${RPC_ENV})")
    asyncio.run(main_async(p.parse_args()))


if __name__ == "__main__":
    main()
