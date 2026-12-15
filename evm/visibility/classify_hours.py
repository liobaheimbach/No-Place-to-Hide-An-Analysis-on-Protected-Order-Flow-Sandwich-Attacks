#!/usr/bin/env python3
"""
Classify each (UTC day, hour) of the Mempool-Dumpster archive as good / bad,
purely from the on-disk parquet files. No DB writes — emits a CSV.

Rule: for each (day, hour), count txs in that day's parquet for that hour, and compare to
the MEDIAN of the same hour over the +/-10-day neighbour window (neighbours = days that
HAVE a parquet). bad if count < 0.50 * baseline.
Days with no parquet at all → all 24 hours 'no_parquet'. Hours whose baseline has < 3
neighbour samples → 'unknown_baseline'. Recent days lacking a full +10-day FORWARD window
→ 'not_yet' (cannot judge until 10 more days of data exist) — do not label these.

Output CSV columns: day, hour_utc, n_parquet, baseline, ratio, status
  status in {good, bad, no_parquet, unknown_baseline, not_yet}

Usage:
  python classify_hours.py                       # full range from parquets on disk
  python classify_hours.py --out hour_quality.csv
"""
import argparse
import csv
import os
import time
from collections import Counter
from datetime import date, timedelta

import duckdb

DUMPSTER = "mempool_dumpster"
BAD_RATIO = 0.50
WINDOW = 10  # +/- days for the neighbour baseline


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="hour_quality.csv")
    ap.add_argument("--memory-limit-gb", type=float, default=40)
    ap.add_argument("--threads", type=int, default=6)
    args = ap.parse_args()

    con = duckdb.connect(config={"TimeZone": "UTC"})  # in-memory; we only read parquets
    con.execute(f"PRAGMA threads={args.threads}")
    con.execute(f"PRAGMA memory_limit='{int(args.memory_limit_gb)}GB'")
    con.execute("PRAGMA temp_directory='duckdb_tmp'")

    # 1. enumerate parquet days on disk
    present = {}
    for root, _dirs, files in os.walk(DUMPSTER):
        for f in files:
            if f.endswith(".parquet"):
                try:
                    d = date.fromisoformat(f[:-len(".parquet")])
                except ValueError:
                    continue
                if os.path.getsize(os.path.join(root, f)) > 0:
                    present[d] = os.path.join(root, f)
    days = sorted(present)
    if not days:
        raise SystemExit("no parquets found under " + DUMPSTER)
    print(f"parquet days on disk: {len(days)}  ({days[0]} .. {days[-1]})", flush=True)

    # 2. ONE scan over all parquets → (day, hour_utc) -> count
    t0 = time.time()
    paths = ", ".join(f"'{present[d]}'" for d in days)
    print("scanning all parquets once for per-(day,hour) counts...", flush=True)
    rows = con.execute(f"""
        SELECT CAST(timestamp AS DATE) AS day,
               CAST(FLOOR(epoch(timestamp) / 3600) AS BIGINT) % 24 AS hour_utc,
               COUNT(*) AS n
        FROM read_parquet([{paths}])
        GROUP BY day, hour_utc
    """).fetchall()
    print(f"  scan done in {time.time()-t0:.0f}s, {len(rows):,} (day,hour) rows", flush=True)

    # counts[day][hour] = n  (only for days/hours present in a parquet)
    counts = {}
    for day, hour, n in rows:
        counts.setdefault(day, {})[int(hour)] = n

    present_set = set(present)

    # Recent days without a full +WINDOW forward window can't get a stable baseline yet.
    last_day = days[-1]
    cutoff = last_day - timedelta(days=WINDOW)   # days after this lack +WINDOW future neighbours

    # 3. for each parquet-day + hour, baseline = median of same hour over +/-WINDOW-day neighbours that have a parquet
    out_rows = []
    for d in days:
        too_recent = d > cutoff
        for h in range(24):
            n_parq = counts.get(d, {}).get(h, 0)
            if too_recent:
                # not enough forward data yet → don't label
                out_rows.append((d.isoformat(), h, n_parq, None, None, "not_yet"))
                continue
            neigh = []
            for delta in range(-WINDOW, WINDOW + 1):
                if delta == 0:
                    continue
                nd = d + timedelta(days=delta)
                if nd in present_set and h in counts.get(nd, {}):
                    neigh.append(counts[nd][h])
            if len(neigh) < 3:
                status, baseline, ratio = "unknown_baseline", None, None
            else:
                neigh.sort()
                m = len(neigh) // 2
                baseline = neigh[m] if len(neigh) % 2 else (neigh[m - 1] + neigh[m]) / 2
                ratio = (n_parq / baseline) if baseline > 0 else None
                status = "bad" if (baseline > 0 and n_parq < BAD_RATIO * baseline) else "good"
            out_rows.append((d.isoformat(), h, n_parq, baseline, ratio, status))

    # 4. complete-outage days (in the corpus span but no parquet) → 24 'no_parquet' rows
    span = (days[-1] - days[0]).days
    for i in range(span + 1):
        d = days[0] + timedelta(days=i)
        if d not in present_set:
            for h in range(24):
                out_rows.append((d.isoformat(), h, 0, None, None, "no_parquet"))

    out_rows.sort(key=lambda r: (r[0], r[1]))
    with open(args.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["day", "hour_utc", "n_parquet", "baseline", "ratio", "status"])
        w.writerows(out_rows)

    # summary
    by_status = Counter(r[5] for r in out_rows)
    bad_days = sorted({r[0] for r in out_rows if r[5] == "bad"})
    noparq_days = sorted({r[0] for r in out_rows if r[5] == "no_parquet"})
    notyet_days = sorted({r[0] for r in out_rows if r[5] == "not_yet"})
    print(f"\nwrote {args.out}  ({len(out_rows):,} day-hour rows)")
    print("status counts:", dict(by_status))
    print(f"days with >=1 bad hour: {len(bad_days)}")
    print(f"no-parquet (outage) days: {noparq_days}")
    print(f"not_yet (recent, <+{WINDOW}d forward) days: {notyet_days}")
    con.close()


if __name__ == "__main__":
    main()
