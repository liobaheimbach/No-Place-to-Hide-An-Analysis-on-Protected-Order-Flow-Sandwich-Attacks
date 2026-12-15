#!/usr/bin/env python3
"""
Fetch per-tx metadata for every victim and every front/back leg of the
`sandwiches` table → `victim_to_addresses` table.
Used for bot entities (signer of each leg and victim) and victim-pattern analysis
(shared router/method, funding source, address similarity, recurring victims).

Columns (one row per tx):
  victim_tx, to_addr (contract called — usually a DEX router/aggregator),
  sig4 (4-byte function selector), gas, value, block, from_addr (sender EOA).

EVM source: eth_getTransactionByHash per victim tx (to / from / input[:10] / value / gas / block).
Requests are sent as JSON-RPC *batches* (array body) for throughput.

TRON source (--chain tron): TRON is not EVM-JSON-RPC native for tx detail, so use the
NATIVE wallet HTTP API instead — POST <base>/wallet/gettransactionbyid {"value": "<txid>"}
(txid stripped of the 0x prefix). The TriggerSmartContract contract gives:
  contract_address -> to_addr, owner_address -> from_addr (both TRON "41..." hex addrs,
  converted to 0x-EVM form to match how pools/swaps store addresses), data -> sig4 / value.
There is no JSON-RPC array batching on the native API, so requests are per-tx POSTs gated
by an asyncio.Semaphore at --concurrency (default 8; higher values cause transient timeouts).
block and gas are NOT cheaply available from gettransactionbyid (it returns a timestamp,
not a block; gas is a separate call), so both are stored NULL on Tron — acceptable for the
victim-connection analysis, which keys on to_addr / sig4 / from_addr.

Idempotent: skips txs already present (anti-join done inside DuckDB). Transient
RPC errors are non-fatal — they count as errors and a re-run mops them up. The run
exits 3 while any selected transaction is not in victim_to_addresses, so it is
repeated until it exits 0.

Usage (run with -u so progress is not block-buffered when piped):
  python -u fetch_victim_to_addresses.py --chain base
  python -u fetch_victim_to_addresses.py --chain tron --concurrency 8
  python -u fetch_victim_to_addresses.py --db swaps_base.duckdb --rpc <url> --concurrency 16
Do NOT pipe through `tail` — it hides progress until the program exits.
"""
import argparse
import asyncio
import os
import sys
import time

import aiohttp
import duckdb

CHAIN_CHOICES = ["ethereum", "base", "arbitrum", "monad", "tron"]


def endpoint_for(chain: str, override=None) -> str:
    """Endpoint per chain: --rpc override, else env var. EVM chains use the
    JSON-RPC endpoint EVM_RPC_<CHAIN>; tron uses TRON_NATIVE_API (the native
    wallet HTTP API base, NOT a JSON-RPC endpoint — detail comes from
    /wallet/gettransactionbyid)."""
    var = "TRON_NATIVE_API" if chain == "tron" else f"EVM_RPC_{chain.upper()}"
    url = override or os.environ.get(var)
    if not url:
        raise SystemExit(f"No endpoint for {chain}: set {var} or pass --rpc")
    return url
# JSON-RPC batch size: # of getTransactionByHash calls per HTTP POST.
RPC_BATCH = 200
# rows to accumulate before a single set-based staging flush + commit.
DB_BATCH = 25000
# emit a heartbeat at least this often (seconds), in addition to per-chunk lines.
HEARTBEAT_SEC = 5.0


def _parse_tx(tx_hash, r):
    """Map a getTransactionByHash result -> table row, or None if missing."""
    if not r:
        return None
    inp = r.get("input") or "0x"
    return (
        tx_hash,
        (r.get("to") or "").lower() or None,
        inp[:10] if len(inp) >= 10 else inp,     # 4-byte selector
        r.get("gas"),
        r.get("value"),
        int(r["blockNumber"], 16) if r.get("blockNumber") else None,
        (r.get("from") or "").lower() or None,
    )


def _tron_addr(a):
    """TRON hex address ('41' + 40 hex) -> 0x-EVM form (lowercase) to match how
    pools/swaps store addresses on Tron. Returns None if missing/unexpected."""
    if not a:
        return None
    a = a.lower()
    if a.startswith("41") and len(a) == 42:
        return "0x" + a[2:]
    # already 0x-form or unexpected; pass through normalized
    return a if a.startswith("0x") else None


def _parse_tron_tx(tx_hash, d):
    """Map a TRON gettransactionbyid result -> table row, or None if missing/not a
    TriggerSmartContract. block and gas are NULL on Tron (see module docstring)."""
    if not d:
        return None
    contracts = ((d.get("raw_data") or {}).get("contract") or [])
    if not contracts:
        return None
    c = contracts[0]
    if c.get("type") != "TriggerSmartContract":
        return None
    val = ((c.get("parameter") or {}).get("value") or {})
    data = val.get("data") or ""
    sig4 = ("0x" + data[:8]) if len(data) >= 8 else ("0x" + data if data else None)
    call_value = val.get("call_value")
    return (
        tx_hash,
        _tron_addr(val.get("contract_address")),          # to_addr
        sig4,                                             # 4-byte selector
        None,                                             # gas: not available (NULL)
        str(call_value) if call_value is not None else None,  # value
        None,                                             # block: not available (NULL)
        _tron_addr(val.get("owner_address")),             # from_addr
    )


async def fetch_tron_one(session, base_url, tx_hash, sem):
    """One native-API POST for a single TRON tx. Returns ([row]|[], n_err).
    Transient transport/decode errors are non-fatal (counted, re-run mops up)."""
    txid = tx_hash[2:] if tx_hash.startswith("0x") else tx_hash
    async with sem:
        try:
            async with session.post(f"{base_url}/wallet/gettransactionbyid",
                                    json={"value": txid}) as resp:
                d = await resp.json()
        except Exception:
            return [], 1
    row = _parse_tron_tx(tx_hash, d)
    return ([row], 0) if row is not None else ([], 1)


async def fetch_batch(session, rpc_url, hashes, sem):
    """One HTTP POST carrying a JSON-RPC array of getTransactionByHash calls.

    Returns (rows, n_err). The request id is the index into `hashes` so results
    (which may come back out of order) can be re-associated with their tx hash.
    Falls back to counting the whole chunk as errors on transport failure.
    """
    body = [{"jsonrpc": "2.0", "id": i, "method": "eth_getTransactionByHash",
             "params": [h]} for i, h in enumerate(hashes)]
    async with sem:
        try:
            async with session.post(rpc_url, json=body) as resp:
                data = await resp.json()
        except Exception:
            return [], len(hashes)
    # A batch response is a list; handle a single-object error response too.
    if isinstance(data, dict):
        data = [data]
    rows, err = [], 0
    for item in data:
        idx = item.get("id")
        if not isinstance(idx, int) or idx < 0 or idx >= len(hashes):
            err += 1
            continue
        row = _parse_tx(hashes[idx], item.get("result"))
        if row is None:
            err += 1
        else:
            rows.append(row)
    # any ids the server dropped entirely count as errors
    err += len(hashes) - (len(rows) + err)
    return rows, err


async def main_async(args):
    # When stdout is a pipe it is block-buffered; make it line-buffered so the
    # startup/heartbeat lines appear immediately even without `python -u`.
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass

    t0 = time.time()
    is_tron = args.chain == "tron"
    rpc_url = endpoint_for(args.chain, args.rpc)
    if is_tron:
        rpc_url = rpc_url.rstrip("/")
    db_path = args.db or f"swaps_{args.chain}.duckdb"
    # On Tron the native API has no JSON-RPC array batching: each unit of work is a
    # single POST, so "rpc_batch" is 1 and concurrency = in-flight POSTs.
    rpc_batch = 1 if is_tron else (args.rpc_batch or RPC_BATCH)
    print(f"[start] chain={args.chain} "
          f"concurrency={args.concurrency} rpc_batch={rpc_batch} "
          f"api={'tron-native' if is_tron else 'eth-jsonrpc-batch'} db={db_path}", flush=True)

    con = duckdb.connect(db_path, config={"TimeZone": "UTC"})
    con.execute("""
        CREATE TABLE IF NOT EXISTS victim_to_addresses (
            victim_tx VARCHAR PRIMARY KEY,
            to_addr   VARCHAR,
            sig4      VARCHAR,
            gas       VARCHAR,
            value     VARCHAR,
            block     UBIGINT,
            from_addr VARCHAR
        )
    """)

    # Every victim and every aggregated front/back leg of the sandwiches table.
    sources = [
        "SELECT UNNEST(victim_txs) AS vt FROM sandwiches",
        "SELECT UNNEST(front_tx_list) AS vt FROM sandwiches",
        "SELECT UNNEST(back_tx_list) AS vt FROM sandwiches",
    ]

    # Resolve the to-do set entirely inside DuckDB: distinct txs across the
    # sources, minus everything already in victim_to_addresses (anti-join via
    # EXCEPT). This avoids pulling tens of millions of hashes into a Python set;
    # startup cost is O(remaining), not O(all). Materialize once into a temp table.
    print("[collect] resolving distinct victim txs minus already-done (DuckDB anti-join)...",
          flush=True)
    union_sql = " UNION ALL ".join(sources)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _todo AS
        SELECT vt FROM (SELECT DISTINCT vt FROM ({union_sql}) WHERE vt IS NOT NULL)
        EXCEPT
        SELECT victim_tx FROM victim_to_addresses
    """)
    remaining = con.execute("SELECT count(*) FROM _todo").fetchone()[0]
    done_total = con.execute("SELECT count(*) FROM victim_to_addresses").fetchone()[0]
    print(f"[collect] done so far={done_total:,}  remaining={remaining:,}  "
          f"({time.time() - t0:.1f}s)", flush=True)

    if not remaining:
        print("[done] nothing to fetch.", flush=True)
        con.close()
        return

    # Pull the to-do hashes once (tx hashes are tiny; a few hundred MB at most for
    # millions of rows — far cheaper than the RPC work, and avoids O(n^2) LIMIT/OFFSET
    # rescans of the temp table inside the loop).
    todo = [r[0] for r in con.execute("SELECT vt FROM _todo").fetchall()]
    # EVM: each chunk is RPC_BATCH hashes carried in one JSON-RPC array POST.
    # Tron: each chunk is a single tx (native API has no array batching).
    chunks = [todo[i:i + rpc_batch] for i in range(0, len(todo), rpc_batch)]

    # Fetch in waves: dispatch up to `concurrency` JSON-RPC batch POSTs at once
    # via asyncio.gather.
    #
    # DB writes: per-row INSERT OR IGNORE into the PK'd victim_to_addresses is
    # slow at scale (per-row PK-index probe). Instead, append fetched rows to an
    # unindexed staging table, then flush with ONE set-based INSERT OR IGNORE ...
    # SELECT, which DuckDB executes in bulk. Each flush commits, so progress
    # survives a crash; _todo already excludes done rows so there are no PK
    # conflicts, and OR IGNORE keeps it idempotent if there were.
    sem = asyncio.Semaphore(args.concurrency)
    connector = aiohttp.TCPConnector(limit=args.concurrency + 10)
    fetched = errors = processed = 0
    pending = []
    loop_t0 = time.time()
    last_hb = loop_t0

    con.execute("""
        CREATE OR REPLACE TEMP TABLE _stage (
            victim_tx VARCHAR, to_addr VARCHAR, sig4 VARCHAR, gas VARCHAR,
            value VARCHAR, block UBIGINT, from_addr VARCHAR)
    """)

    def flush(rows):
        if not rows:
            return
        con.execute("DELETE FROM _stage")
        con.executemany("INSERT INTO _stage VALUES (?,?,?,?,?,?,?)", rows)
        con.execute("INSERT OR IGNORE INTO victim_to_addresses SELECT * FROM _stage")
        con.commit()

    # Tron units are tiny single POSTs, so dispatch a larger wave (the Semaphore
    # caps actual in-flight POSTs at --concurrency); EVM keeps one POST per slot.
    wave_size = args.concurrency * RPC_BATCH if is_tron else args.concurrency

    async with aiohttp.ClientSession(connector=connector) as session:
        for w in range(0, len(chunks), wave_size):
            wave = chunks[w:w + wave_size]
            if is_tron:
                results = await asyncio.gather(
                    *[fetch_tron_one(session, rpc_url, c[0], sem) for c in wave])
            else:
                results = await asyncio.gather(
                    *[fetch_batch(session, rpc_url, c, sem) for c in wave])
            for rows, err in results:
                pending.extend(rows)
                errors += err
            processed += sum(len(c) for c in wave)

            if len(pending) >= DB_BATCH:
                flush(pending)
                fetched += len(pending)
                pending = []

            now = time.time()
            if now - last_hb >= HEARTBEAT_SEC or processed >= len(todo):
                last_hb = now
                elapsed = now - loop_t0
                rate = processed / elapsed if elapsed > 0 else 0
                eta = (len(todo) - processed) / rate if rate > 0 else float("inf")
                print(f"[run] {processed:,}/{len(todo):,} ({processed / len(todo) * 100:.1f}%)  "
                      f"saved={fetched + len(pending):,} err={errors:,}  "
                      f"{rate:,.0f} tx/s  eta={eta / 60:.1f}m", flush=True)

    flush(pending)
    fetched += len(pending)

    print(f"[done] saved={fetched:,} errors={errors:,} in {(time.time() - loop_t0) / 60:.1f}m",
          flush=True)
    unresolved = con.execute(f"""
        SELECT COUNT(*) FROM (
          SELECT vt FROM (SELECT DISTINCT vt FROM ({union_sql}) WHERE vt IS NOT NULL)
          EXCEPT SELECT victim_tx FROM victim_to_addresses
        )
    """).fetchone()[0]
    print(f"[coverage] unresolved={unresolved:,}", flush=True)
    if unresolved:
        con.close()
        raise SystemExit(3)
    con.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--chain", choices=CHAIN_CHOICES, default="base")
    p.add_argument("--db", default=None)
    p.add_argument("--rpc", default=None)
    p.add_argument("--concurrency", type=int, default=None,
                   help=("concurrent in-flight POSTs (EVM default 64, each carrying "
                         f"RPC_BATCH={RPC_BATCH} tx lookups; tron default 8, one tx per "
                         "POST — higher values cause transient timeouts on the native API)"))
    p.add_argument("--rpc-batch", type=int, default=None,
                   help=(f"tx lookups per JSON-RPC POST (default {RPC_BATCH}; ignored on "
                         "tron). Lower it when a provider rejects large array bodies."))
    args = p.parse_args()
    if args.concurrency is None:
        args.concurrency = 8 if args.chain == "tron" else 64
    asyncio.run(main_async(args))
