#!/usr/bin/env python3
"""Compute the eventual fill of partially sold Solana fronts.

A buy opens a position when the prior inventory is at most 1e-9. The walk
reads the non-failed swaps of each bot, pool and token direction from slot
WINDOW_LO through WINDOW_HI + TAIL, so inventory starts at zero at WINDOW_LO
and exits in the TAIL slots after WINDOW_HI count. Fronts already filled to
99% pass the gate directly.
"""
import argparse
import fcntl
import os
import shutil
import sys
import time
import threading
from contextlib import closing
from pathlib import Path

import duckdb

MAIN = Path("swaps_solana.duckdb")
WORK = Path("ef_work")

# Fronts cover July 2023 through June 2026. Exits may fall within the tail.
WINDOW_LO = 202_671_500
WINDOW_HI = 429_980_964
TAIL = 2_600_000              # ~12 days of slots past WINDOW_HI for exits
TASK_STEP = 2_500_000         # slot width of one extraction task

NB = 128                      # hash buckets over pair_id
MEMORY_LIMIT = "16GB"
THREADS = 4
UPDATE_STEP = 20_000_000      # front_slot width per UPDATE batch
MIN_FREE_GB = 150

EXTRACT_HI = WINDOW_HI + TAIL


def _dirs():
    for d in (WORK, WORK / "ext", WORK / "res", WORK / "tmp"):
        d.mkdir(parents=True, exist_ok=True)


def _free_gb() -> float:
    return shutil.disk_usage(WORK).free / 1e9


def _guard_disk():
    if _free_gb() < MIN_FREE_GB:
        raise SystemExit(f"ABORT: only {_free_gb():.0f}GB free (< {MIN_FREE_GB}GB)")


def _quoted(value):
    return "'" + str(value).replace("'", "''") + "'"


def _con_mem(tag):
    con = duckdb.connect(config={"TimeZone": "UTC"})
    (WORK / "tmp" / tag).mkdir(parents=True, exist_ok=True)
    con.execute(f"PRAGMA memory_limit='{MEMORY_LIMIT}'")
    con.execute(f"PRAGMA threads={THREADS}")
    con.execute(f"PRAGMA temp_directory={_quoted(WORK / 'tmp' / tag)}")
    con.execute("SET max_temp_directory_size='24GB'")
    con.execute("SET preserve_insertion_order=false")
    return con


MAX_STAGE_BYTES = 64 * (1 << 30)
PARTITION = """
    CASE WHEN bot_front IS NULL THEN 281474976710656::BIGINT ELSE
      (
        (COALESCE(unicode(NULLIF(substr(bot_front,1,1),'')), -1)::BIGINT + 1) * 1114113
        + COALESCE(unicode(NULLIF(substr(bot_front,2,1),'')), -1) + 1
      ) // 16 END
"""
FRONT_KEYS = "bot_front, pool, front_token_in, front_token_out, front_tx, front_slot"


def allocated_parquet_bytes(directory):
    size = 0
    for path in directory.rglob("*.parquet"):
        try:
            size += path.stat().st_blocks * 512
        except FileNotFoundError:
            continue
    return size


def stage_guard(c, directory, done, breach, peak, disk_floor):
    while not done.wait(0.5):
        size = allocated_parquet_bytes(directory)
        peak[0] = max(peak[0], size)
        available = shutil.disk_usage(directory).free
        if size > MAX_STAGE_BYTES or available < disk_floor:
            breach.append((size, available))
            c.interrupt()
            return


def build_fragments(c, stage):
    c.execute(f"""
        COPY (
          SELECT {FRONT_KEYS}, {PARTITION} AS prefix
          FROM m.sandwiches_raw
          WHERE back_fill_ratio < 0.99
            AND front_slot BETWEEN {WINDOW_LO} AND {WINDOW_HI} AND eventual_fill IS NULL
        ) TO {_quoted(stage / 'input')}
          (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (prefix))
    """)
    partitions = sorted((stage / "input").glob("prefix=*"),
                        key=lambda path: int(path.name.partition("=")[2]))
    if not partitions:
        # Preserve source column types for empty output and completed NULL-only reruns.
        empty = stage / "input" / "empty"
        empty.mkdir(parents=True, exist_ok=True)
        c.execute(f"COPY (SELECT {FRONT_KEYS} FROM m.sandwiches_raw LIMIT 0) "
                  f"TO {_quoted(empty / 'empty.parquet')} (FORMAT PARQUET)")
        partitions = [empty]
    sums = [0, 0, 0]
    for k, partition in enumerate(partitions):
        c.execute(f"""
            CREATE OR REPLACE TEMP TABLE f0 AS
            SELECT DISTINCT {FRONT_KEYS}
            FROM read_parquet({_quoted(partition / '*.parquet')}, hive_partitioning=false)
        """)
        # Every bot belongs to one contiguous range of binary string order.
        # pair_id is dense across partitions. Each partition numbers its pairs
        # after the pairs of the partitions before it.
        c.execute(f"""
            CREATE OR REPLACE TEMP TABLE pairs AS
            SELECT ROW_NUMBER() OVER (ORDER BY bot_front, pool, tok_lo, tok_hi) - 1 + {sums[1]}
                   AS pair_id, bot_front, pool, tok_lo, tok_hi
              FROM (SELECT DISTINCT bot_front, pool,
                    LEAST(front_token_in, front_token_out) AS tok_lo,
                    GREATEST(front_token_in, front_token_out) AS tok_hi
                    FROM f0)
        """)
        c.execute("""
            CREATE OR REPLACE TEMP TABLE grps AS
            SELECT p.pair_id * 2 + CASE WHEN d.front_token_in = p.tok_lo THEN 0 ELSE 1 END AS group_id,
                   p.pair_id, (d.front_token_in = p.tok_lo) AS front_in_is_lo,
                   d.bot_front, d.pool, d.front_token_in, d.front_token_out
              FROM (SELECT DISTINCT bot_front, pool, front_token_in, front_token_out FROM f0) d
              JOIN pairs p ON d.bot_front = p.bot_front AND d.pool = p.pool
                 AND LEAST(d.front_token_in, d.front_token_out) = p.tok_lo
                 AND GREATEST(d.front_token_in, d.front_token_out) = p.tok_hi
        """)
        suffix = f"{k:06}.parquet"
        c.execute(f"""
            COPY (SELECT f.*, p.pair_id, p.pair_id % {NB} AS bucket
                  FROM f0 f JOIN pairs p
                  ON f.bot_front = p.bot_front AND f.pool = p.pool
                  AND LEAST(f.front_token_in, f.front_token_out) = p.tok_lo
                  AND GREATEST(f.front_token_in, f.front_token_out) = p.tok_hi
                  ORDER BY f.front_slot)
            TO {_quoted(stage / 'fronts' / suffix)} (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        c.execute(f"COPY pairs TO {_quoted(stage / 'pairs' / suffix)} (FORMAT PARQUET, COMPRESSION ZSTD)")
        c.execute(f"COPY grps TO {_quoted(stage / 'groups' / suffix)} (FORMAT PARQUET, COMPRESSION ZSTD)")
        for i, table in enumerate(("f0", "pairs", "grps")):
            sums[i] += c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        # This shard is consumed. Uncheckpointed fragments are rebuilt on retry.
        shutil.rmtree(partition)
        if k % 20 == 0:
            print(f"phase0 shard {k+1}/{len(partitions)}. Running fronts {sums[0]:,}.", flush=True)
    for table in ("f0", "pairs", "grps"):
        c.execute(f"DROP TABLE {table}")
    return sums


def consolidate(c, stage):
    c.execute("SET parquet_metadata_cache=true")
    # The next phase probes fronts by 2.5M-slot task. Group row groups into the
    # same slot tasks without a single global wide sort under the 16GB cap.
    front_pattern = str(stage / "fronts" / "*.parquet")
    task_files = []
    for a in range(WINDOW_LO, WINDOW_HI + 1, TASK_STEP):
        b = min(a + TASK_STEP - 1, WINDOW_HI)
        out = stage / "tasks" / f"{a}.parquet"
        c.execute(f"""
            COPY (SELECT * FROM read_parquet({_quoted(front_pattern)})
                  WHERE front_slot BETWEEN {a} AND {b})
            TO {_quoted(out)} (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        task_files.append(str(out))
    shutil.rmtree(stage / "fronts")
    # Preserve task order so subsequent slot-range probes can skip row groups.
    c.execute("SET preserve_insertion_order=true")
    for name, files in (
        ("fronts", task_files),
        ("pairs", [str(p) for p in sorted((stage / "pairs").glob("*.parquet"))]),
        ("groups", [str(p) for p in sorted((stage / "groups").glob("*.parquet"))]),
    ):
        c.execute(f"""
            COPY (SELECT * FROM read_parquet([{', '.join(map(_quoted, files))}]))
            TO {_quoted(stage / (name + '.parquet'))} (FORMAT PARQUET, COMPRESSION ZSTD)
        """)


def phase0():
    marker = WORK / "phase0.done"
    if marker.is_file():
        print("phase0: already staged", flush=True)
        return
    stage = WORK / "phase0_shards"
    if stage.exists():
        shutil.rmtree(stage)
    for name in ("fronts", "pairs", "groups", "tasks"):
        (stage / name).mkdir(parents=True)
    _guard_disk()
    with duckdb.connect(str(MAIN), config={"TimeZone": "UTC"}) as writer:
        writer.execute("ALTER TABLE sandwiches_raw ADD COLUMN IF NOT EXISTS eventual_fill DOUBLE")
    with closing(_con_mem("p0")) as c:
        c.execute(f"ATTACH {_quoted(MAIN)} AS m (READ_ONLY)")
        c.execute("SET partitioned_write_max_open_files=8")
        done = threading.Event()
        breach = []
        peak = [0]
        disk_floor = MIN_FREE_GB * 10**9
        watch = threading.Thread(target=stage_guard,
                                 args=(c, stage, done, breach, peak, disk_floor),
                                 daemon=True)
        watch.start()
        try:
            counts = build_fragments(c, stage)
            c.execute("SET threads=1")
            consolidate(c, stage)
            size = allocated_parquet_bytes(stage)
            peak[0] = max(peak[0], size)
            free = shutil.disk_usage(stage).free
            if size > MAX_STAGE_BYTES or free < disk_floor:
                breach.append((size, free))
        except Exception as error:
            if breach:
                raise RuntimeError(f"Phase 0 scratch limit reached (bytes used/free={breach[0]})") from error
            raise
        finally:
            done.set()
            watch.join()
        if breach:
            raise RuntimeError(f"Phase 0 scratch limit reached (bytes used/free={breach[0]})")
    for name in ("fronts", "pairs", "groups"):
        (stage / f"{name}.parquet").replace(WORK / f"{name}.parquet")
    shutil.rmtree(stage)
    pending = marker.with_suffix(".tmp")
    pending.write_text(f"db={MAIN}\n")
    pending.replace(marker)
    print(f"phase0: fronts={counts[0]:,} pairs={counts[1]:,} groups={counts[2]:,}, "
          f"peak staged Parquet={peak[0]:,} bytes", flush=True)


_XC = None


def _extract_init():
    global _XC
    tag = f"p1_{os.getpid()}"
    _XC = _con_mem(tag)
    _XC.execute(f"ATTACH {_quoted(MAIN)} AS m (READ_ONLY)")
    _XC.execute(f"CREATE TEMP TABLE pairs AS "
                f"SELECT * FROM read_parquet({_quoted(WORK / 'pairs.parquet')})")


def _extract_task(args):
    k, a, b = args
    out = WORK / "ext" / f"task={k}"
    marker = out / "_DONE"
    _guard_disk()
    if out.exists():
        shutil.rmtree(out)                    # partial output from a crash
    t0 = time.time()
    _XC.execute(f"""
        COPY (
          SELECT p.pair_id, p.pair_id % {NB} AS bucket,
                 w.slot, w.tx_index,
                 (w.token_in = p.tok_lo) AS in_is_lo,
                 w.amount_in, w.amount_out,
                 f.front_tx
          FROM m.swaps w
          JOIN pairs p
            ON w.trader = p.bot_front AND w.pool = p.pool
           AND ((w.token_in = p.tok_lo AND w.token_out = p.tok_hi)
             OR (w.token_in = p.tok_hi AND w.token_out = p.tok_lo))
          LEFT JOIN (SELECT DISTINCT pair_id, front_tx
                     FROM read_parquet({_quoted(WORK / 'fronts.parquet')})
                     WHERE front_slot BETWEEN {a} AND {b}) f
            ON f.pair_id = p.pair_id AND f.front_tx = w.tx_sig
          WHERE NOT w.failed AND w.slot BETWEEN {a} AND {b}
        ) TO {_quoted(out)} (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
    """)
    out.mkdir(exist_ok=True)
    marker.touch()
    return (k, time.time() - t0)


def extraction_tasks():
    return [(i, a, min(a + TASK_STEP - 1, EXTRACT_HI))
            for i, a in enumerate(range(WINDOW_LO, EXTRACT_HI + 1, TASK_STEP))]


def phase1():
    tasks = extraction_tasks()
    todo = [t for t in tasks
            if not (WORK / "ext" / f"task={t[0]}" / "_DONE").exists()]
    print(f"phase1: {len(todo)}/{len(tasks)} extraction tasks to run", flush=True)
    if not todo:
        return
    t0 = time.time()
    _extract_init()
    try:
        for task in todo:
            k, dt = _extract_task(task)
            print(f"  task {k}: {dt:.0f}s  (free {_free_gb():.0f}GB)",
                  flush=True)
    finally:
        _XC.close()
    print(f"phase1 done ({time.time()-t0:.0f}s)", flush=True)


# Phase 2 walks positions independently in each hash bucket.
_BC = None


def _bucket_init():
    global _BC
    _BC = _con_mem(f"p2_{os.getpid()}")


_EMPTY_RES = """
    SELECT CAST(NULL AS VARCHAR) AS bot_front, CAST(NULL AS VARCHAR) AS pool,
           CAST(NULL AS VARCHAR) AS front_token_in,
           CAST(NULL AS VARCHAR) AS front_token_out,
           CAST(NULL AS VARCHAR) AS front_tx,
           CAST(NULL AS BIGINT)  AS front_slot,
           CAST(NULL AS DOUBLE)  AS eventual_fill
    WHERE 1 = 0
"""


def _bucket_task(bkt):
    out = WORK / "res" / f"bucket_{bkt}.parquet"
    t0 = time.time()
    pat = str(WORK / "ext" / "task=*" / f"bucket={bkt}" / "*.parquet")
    if any((WORK / "ext").glob(f"task=*/bucket={bkt}/*.parquet")):
        body = f"""
        WITH r AS (SELECT * FROM read_parquet({_quoted(pat)})),
        grp AS (SELECT * FROM read_parquet({_quoted(WORK / 'groups.parquet')})
                WHERE pair_id % {NB} = {bkt}),
        sw AS (                          -- one row per swap x direction-group
          SELECT g.group_id, r.slot, r.tx_index,
                 (r.in_is_lo = g.front_in_is_lo) AS is_buy,
                 CASE WHEN r.in_is_lo =  g.front_in_is_lo
                      THEN r.amount_out ELSE 0 END AS buy_tok,
                 CASE WHEN r.in_is_lo <> g.front_in_is_lo
                      THEN r.amount_in  ELSE 0 END AS sell_tok,
                 r.front_tx
          FROM r JOIN grp g USING (pair_id)),
        inv AS (                         -- running inventory BEFORE each row
          SELECT *, SUM(buy_tok - sell_tok) OVER (
                      PARTITION BY group_id ORDER BY slot, tx_index
                      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
                    AS inv_before
          FROM sw),
        pos AS (                         -- position id: buy from flat opens
          SELECT *, SUM(CASE WHEN is_buy AND COALESCE(inv_before, 0) <= 1e-9
                             THEN 1 ELSE 0 END) OVER (
                      PARTITION BY group_id ORDER BY slot, tx_index) AS pos_id
          FROM inv),
        pf AS (                          -- per position: opener + totals
          SELECT group_id, pos_id,
                 arg_min({{'ftx': front_tx, 'fslot': slot}},
                         CAST(slot AS BIGINT) * 1000000000 + tx_index)
                   FILTER (WHERE is_buy) AS opener,
                 SUM(buy_tok) AS tot_buy, SUM(sell_tok) AS tot_sell
          FROM pos GROUP BY group_id, pos_id)
        SELECT g.bot_front, g.pool, g.front_token_in, g.front_token_out,
               struct_extract(pf.opener, 'ftx')                AS front_tx,
               CAST(struct_extract(pf.opener, 'fslot') AS BIGINT) AS front_slot,
               LEAST(pf.tot_sell / pf.tot_buy, 1.0)            AS eventual_fill
        FROM pf JOIN grp g USING (group_id)
        WHERE struct_extract(pf.opener, 'ftx') IS NOT NULL AND pf.tot_buy > 0
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY g.bot_front, g.pool, g.front_token_in,
                         g.front_token_out, struct_extract(pf.opener, 'ftx')
            ORDER BY pf.pos_id) = 1
        """
    else:
        body = _EMPTY_RES
    tmp = out.with_suffix(".parquet.tmp")
    _BC.execute(f"COPY ({body}) TO {_quoted(tmp)} (FORMAT PARQUET, COMPRESSION ZSTD)")
    os.replace(tmp, out)                              # atomic resume marker
    return (bkt, time.time() - t0)


def phase2():
    todo = [b for b in range(NB)
            if not (WORK / "res" / f"bucket_{b}.parquet").exists()]
    print(f"phase2: {len(todo)}/{NB} buckets to walk", flush=True)
    if not todo:
        return
    t0 = time.time()
    _bucket_init()
    try:
        for bucket in todo:
            b, dt = _bucket_task(bucket)
            print(f"  bucket {b}: {dt:.0f}s", flush=True)
    finally:
        _BC.close()
    print(f"phase2 done ({time.time()-t0:.0f}s)", flush=True)


# phase 3: single-writer bulk UPDATE (batched by front_slot, checkpointed)
def phase3():
    res = str(WORK / "res" / "bucket_*.parquet")
    con = duckdb.connect(str(MAIN), config={"TimeZone": "UTC"})
    con.execute(f"PRAGMA threads={THREADS}")
    con.execute(f"PRAGMA memory_limit='{MEMORY_LIMIT}'")
    (WORK / "tmp" / "p3").mkdir(parents=True, exist_ok=True)
    con.execute(f"PRAGMA temp_directory={_quoted(WORK / 'tmp' / 'p3')}")
    con.execute("SET max_temp_directory_size='24GB'")
    con.execute("SET preserve_insertion_order=false")

    a = WINDOW_LO
    while a <= WINDOW_HI:
        b = min(a + UPDATE_STEP - 1, WINDOW_HI)
        marker = WORK / f"upd_{a}_{b}.done"
        if marker.exists():
            a = b + 1
            continue
        t0 = time.time()
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(f"""
                UPDATE sandwiches_raw t
                SET eventual_fill = s.eventual_fill
                FROM (SELECT * FROM read_parquet({_quoted(res)})
                      WHERE front_slot BETWEEN {a} AND {b}) s
                WHERE t.front_tx        = s.front_tx
                  AND t.bot_front       = s.bot_front
                  AND t.pool            = s.pool
                  AND t.front_token_in  = s.front_token_in
                  AND t.front_token_out = s.front_token_out
                  AND t.front_slot BETWEEN {a} AND {b}
                  AND t.eventual_fill IS NULL
            """)
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
        con.execute("CHECKPOINT")
        marker.touch()
        print(f"  update {a:,}-{b:,}: {time.time()-t0:.0f}s", flush=True)
        a = b + 1

    r = con.execute("""
        SELECT COUNT(*),
               COUNT(*) FILTER (WHERE back_fill_ratio >= 0.99),
               COUNT(*) FILTER (WHERE back_fill_ratio < 0.99 AND eventual_fill >= 0.99),
               COUNT(*) FILTER (WHERE back_fill_ratio < 0.99 AND eventual_fill IS NULL)
        FROM sandwiches_raw""").fetchone()
    print(f"raw={r[0]:,}  bfr>=0.99={r[1]:,}  bfr<0.99,eventual_fill>=0.99={r[2]:,}  "
          f"staged_no_fill_info={r[3]:,}", flush=True)
    con.close()


def main():
    global MAIN, WORK
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(MAIN),
                    help="Solana DuckDB holding swaps and sandwiches_raw "
                         "(default: %(default)s)")
    ap.add_argument("--work-dir", default=str(WORK),
                    help="scratch directory for the staged parquet "
                         "(default: %(default)s)")
    args = ap.parse_args()
    MAIN, WORK = Path(args.db).resolve(), Path(args.work_dir).resolve()
    if not MAIN.is_file():
        ap.error(f"database does not exist: {MAIN}")

    _dirs()
    with (WORK / ".enrichment.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            ap.error(f"another enrichment process is using {WORK}")
        run_phases()


def run_phases():
    _guard_disk()
    # A resumed run reuses the staging only for the database it was built for.
    marker = WORK / "phase0.done"
    if marker.exists():
        staged_db = marker.read_text().strip().partition("=")[2]
        if staged_db != str(MAIN):
            sys.exit(f"ABORT: staging was built for {staged_db}. "
                     "Pass a different --work-dir for this database.")

    t0 = time.time()
    phase0()
    phase1()
    phase2()
    phase3()
    print(f"TOTAL {time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
