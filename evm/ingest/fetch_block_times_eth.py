#!/usr/bin/env python3
"""
Fetch the timestamp of every distinct ETH swap block via RPC
(eth_getBlockByNumber) into block_times(block UBIGINT PK, ts BIGINT).

Design: a pool of async workers fetches the blocks in batches of --batch blocks.
Each time at least FLUSH_AT rows have accumulated, they are appended to the
plain staging table block_times_raw through asyncio.to_thread, so the DuckDB
write does not block the event loop. After the loop, main() rebuilds block_times from
block_times_raw with one row per block. Idempotent: blocks already in
block_times or block_times_raw are skipped.

A batch whose fetch fails goes back to the queue, up to BATCH_ATTEMPTS attempts
per batch. When a batch fails BATCH_ATTEMPTS times, the run exits 1 after the
other batches, names the blocks without a timestamp and keeps
block_times_raw, so a rerun fetches only those blocks.

Inputs:  `swaps` table; an Ethereum JSON-RPC endpoint (EVM_RPC_ETHEREUM or --rpc).
Outputs: `block_times` table + a parquet export (--export).

Usage:
  python fetch_block_times_eth.py
  python fetch_block_times_eth.py --rpc <url> --batch 200 --concurrency 40
"""
import argparse
import asyncio
import os
import time

import aiohttp
import duckdb

DB = "swaps_ethereum.duckdb"
FLUSH_AT = 100_000        # rows per append to block_times_raw
HARD_TIMEOUT = 45         # per-batch ceiling in seconds; beyond this the batch is cancelled
BATCH_ATTEMPTS = 5        # attempts per batch before the run gives up on it


async def fetch_batch(session, rpc, blocks):
    payload = [{"jsonrpc": "2.0", "id": b, "method": "eth_getBlockByNumber",
                "params": [hex(b), False]} for b in blocks]
    for attempt in range(6):
        try:
            async with session.post(rpc, json=payload,
                                    timeout=aiohttp.ClientTimeout(total=30)) as r:
                data = await r.json(content_type=None)
            # Some providers return a SINGLE error object (not a list) when a
            # rate limit is hit. Treat a non-list response — or any batch
            # containing an error item — as a RETRYABLE rate-limit and back off;
            # signal failure on final exhaustion so the caller re-queues the
            # batch instead of accepting a false empty result.
            if not isinstance(data, list):
                raise RuntimeError(f"non-list RPC response (rate-limit?): {str(data)[:120]}")
            out = []
            n_err = 0
            for item in data:
                if not isinstance(item, dict):
                    n_err += 1
                    continue
                if item.get("error") is not None:
                    n_err += 1
                    continue
                res = item.get("result")
                if res and res.get("timestamp") is not None:
                    out.append((int(res["number"], 16), int(res["timestamp"], 16)))
            if n_err:
                # some sub-requests were rejected (rate-limited) — do NOT accept a partial
                # batch as complete; back off and retry the whole batch.
                raise RuntimeError(f"{n_err}/{len(payload)} sub-requests errored (rate-limit?)")
            return out
        except Exception:
            if attempt == 5:
                # exhausted retries: return None, never a false [], so fetch_all
                # counts the attempt as failed and re-queues the batch.
                return None
            await asyncio.sleep(2 * (attempt + 1))   # 2,4,6,8,10s backoff for rate limits
    return None


def _flush(db, rows):
    """Append rows to the PLAIN (no-PK) staging table block_times_raw — cheap O(1) appends.
    The table has no index to maintain on each flush.
    Dedup + PK happens once at the end in main()."""
    if not rows:
        return
    con = duckdb.connect(db, config={"TimeZone": "UTC"})
    con.execute("PRAGMA memory_limit='8GB'")
    con.executemany("INSERT INTO block_times_raw VALUES (?, ?)", rows)
    con.commit()
    con.close()


async def fetch_all(db, rpc, todo, batch, concurrency):
    """Persistent worker-pool over a queue. Each batch is hard-bounded by wait_for so a hung
    request is CANCELLED (not silently awaited forever) and re-queued, up to BATCH_ATTEMPTS
    attempts per batch. A stuck socket kills only its own task, the rest keep draining the
    queue. Returns (rows written, sorted blocks of the batches that failed every attempt)."""
    t0 = time.time()
    batches = [todo[i:i + batch] for i in range(0, len(todo), batch)]
    q: asyncio.Queue = asyncio.Queue()
    for i, b in enumerate(batches):
        q.put_nowait((i, b))
    attempts = [0] * len(batches)
    failed = []
    total_written = 0
    buf = []
    buf_lock = asyncio.Lock()
    done_batches = 0

    connector = aiohttp.TCPConnector(limit=concurrency + 8, force_close=True)

    async def maybe_flush(force=False):
        nonlocal total_written, buf
        async with buf_lock:
            if buf and (force or len(buf) >= FLUSH_AT):
                rows, buf = buf, []
                await asyncio.to_thread(_flush, db, rows)
                total_written += len(rows)

    async def worker(session):
        nonlocal done_batches
        while True:
            try:
                idx, chunk = q.get_nowait()
            except asyncio.QueueEmpty:
                return
            attempts[idx] += 1
            try:
                rows = await asyncio.wait_for(fetch_batch(session, rpc, chunk), HARD_TIMEOUT)
            except (asyncio.TimeoutError, Exception):
                rows = None
            if rows is None:
                if attempts[idx] < BATCH_ATTEMPTS:
                    q.put_nowait((idx, chunk))   # re-queue; another worker retries
                    await asyncio.sleep(0.5)
                else:
                    failed.extend(chunk)
                q.task_done()
                continue
            async with buf_lock:
                buf.extend(rows)
            done_batches += 1
            q.task_done()
            await maybe_flush()

    async with aiohttp.ClientSession(connector=connector) as session:
        workers = [asyncio.create_task(worker(session)) for _ in range(concurrency)]

        # progress reporter
        async def reporter():
            while any(not w.done() for w in workers):
                await asyncio.sleep(15)
                el = time.time() - t0
                done = done_batches * batch
                rate = done / el if el else 0
                print(f"  {total_written:,} written  ({done:,}/{len(todo):,}, "
                      f"{done/len(todo)*100:.1f}%, {rate:.0f}/s, eta {int((len(todo)-done)/rate) if rate else 0}s)",
                      flush=True)
        rep = asyncio.create_task(reporter())
        await asyncio.gather(*workers)
        rep.cancel()
        await maybe_flush(force=True)
    return total_written, sorted(failed)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", default=DB)
    p.add_argument("--rpc", default=None,
                   help="Ethereum JSON-RPC endpoint (default: $EVM_RPC_ETHEREUM)")
    p.add_argument("--batch", type=int, default=200)
    p.add_argument("--concurrency", type=int, default=40)
    p.add_argument("--export", default="block_times_eth.parquet")
    args = p.parse_args()
    args.rpc = args.rpc or os.environ.get("EVM_RPC_ETHEREUM")
    if not args.rpc:
        raise SystemExit("No RPC endpoint: set EVM_RPC_ETHEREUM or pass --rpc")

    # 1. set up: keep existing block_times, stage new rows into a plain (no-PK) table
    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    con.execute("PRAGMA memory_limit='12GB'")
    con.execute("CREATE TABLE IF NOT EXISTS block_times (block UBIGINT PRIMARY KEY, ts BIGINT)")
    # block_times_raw = plain staging table, RESUMABLE: keep whatever's already there.
    # Seed it once from block_times if empty; it is kept until block_times is rebuilt,
    # so a re-run after a failed fetch resumes.
    con.execute("CREATE TABLE IF NOT EXISTS block_times_raw (block UBIGINT, ts BIGINT)")
    if con.execute("SELECT COUNT(*) FROM block_times_raw").fetchone()[0] == 0:
        con.execute("INSERT INTO block_times_raw SELECT block, ts FROM block_times")
    # todo = swap blocks not already staged
    todo = [r[0] for r in con.execute("""
        SELECT s.block FROM (SELECT DISTINCT block FROM swaps) s
        WHERE s.block NOT IN (SELECT block FROM block_times_raw)
        ORDER BY s.block
    """).fetchall()]
    con.close()
    print(f"blocks to fetch: {len(todo):,}", flush=True)
    if todo:
        # 2. fetch + append to block_times_raw via fresh per-flush connections (cheap appends,
        #    no PK index cost) → fast AND live-observable (block_times_raw count grows).
        written, failed = asyncio.run(
            fetch_all(args.db, args.rpc, todo, args.batch, args.concurrency))
        print(f"appended {written:,} rows to block_times_raw", flush=True)
        if failed:
            shown = ", ".join(str(b) for b in failed[:20])
            more = f" and {len(failed) - 20:,} more" if len(failed) > 20 else ""
            raise SystemExit(
                f"RPC returned no timestamps for {len(failed):,} blocks after "
                f"{BATCH_ATTEMPTS} attempts per batch: {shown}{more}. "
                "block_times_raw keeps the fetched rows. Run again to fetch these blocks.")

    # 3. rebuild deduped block_times (PK) from staging, once
    print("deduping → block_times...", flush=True)
    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    con.execute("PRAGMA memory_limit='20GB'")
    con.execute("PRAGMA temp_directory='duckdb_tmp'")
    con.execute("DROP TABLE block_times")
    con.execute("CREATE TABLE block_times (block UBIGINT PRIMARY KEY, ts BIGINT)")
    con.execute("""INSERT INTO block_times
                   SELECT block, MIN(ts) AS ts FROM block_times_raw GROUP BY block""")
    con.execute("DROP TABLE block_times_raw")

    # 4. summary + durable export
    n = con.execute("SELECT COUNT(*) FROM block_times").fetchone()[0]
    miss = con.execute("""SELECT COUNT(*) FROM (SELECT DISTINCT block FROM swaps) s
        LEFT JOIN block_times bt ON bt.block=s.block WHERE bt.block IS NULL""").fetchone()[0]
    print(f"\nDone. block_times={n:,}  swap blocks missing={miss:,}", flush=True)
    con.execute(f"COPY (SELECT block, ts FROM block_times ORDER BY block) TO '{args.export}' (FORMAT parquet)")
    print(f"exported → {args.export}", flush=True)
    con.close()


if __name__ == "__main__":
    main()
