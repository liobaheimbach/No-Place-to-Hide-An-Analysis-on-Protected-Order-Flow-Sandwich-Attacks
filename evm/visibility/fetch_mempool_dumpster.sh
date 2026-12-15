#!/usr/bin/env bash
# Download Mempool-Dumpster daily parquets (Ethereum mainnet tx sightings) into
# the layout the visibility pipeline globs: mempool_dumpster/YYYY-MM/YYYY-MM-DD.parquet
#
# Download host: https://mempool-dumpster.flashbots.net, the public archive of
# Mempool Dumpster (https://github.com/flashbots/mempool-dumpster), which serves
# daily files from 2023-08-08. Sightings before that date come from Mempool.guru
# (https://mempool.guru/), in the same layout.
# Resumable: existing files that duckdb can read are skipped; each fresh
# download is verified with duckdb before being kept.
#
# Usage: fetch_mempool_dumpster.sh START_DATE END_DATE [DEST_DIR]
#        fetch_mempool_dumpster.sh 2023-12-01 2024-01-31
set -uo pipefail
START="${1:?usage: fetch_mempool_dumpster.sh START_DATE END_DATE [DEST_DIR]}"
END="${2:?usage: fetch_mempool_dumpster.sh START_DATE END_DATE [DEST_DIR]}"
DEST="${3:-mempool_dumpster}"
BASE="https://mempool-dumpster.flashbots.net/ethereum/mainnet"
PY="${PYTHON:-python3}"

ok=0; skip=0; fail=0
d="$START"
while [[ ! "$d" > "$END" ]]; do
  ym="${d:0:7}"
  dir="$DEST/$ym"; mkdir -p "$dir"
  f="$dir/$d.parquet"
  if [ -s "$f" ] && $PY -c "import duckdb; duckdb.sql(\"SELECT COUNT(*) FROM '$f'\")" 2>/dev/null; then
    skip=$((skip+1))
  else
    url="$BASE/$ym/$d.parquet"
    if curl -sfL --retry 3 -o "$f.tmp" "$url" \
       && $PY -c "import duckdb; duckdb.sql(\"SELECT COUNT(*) FROM '$f.tmp'\")" 2>/dev/null; then
      mv "$f.tmp" "$f"; ok=$((ok+1)); echo "ok   $d"
    else
      rm -f "$f.tmp"; fail=$((fail+1)); echo "FAIL $d ($url)"
    fi
  fi
  d=$(date -u -d "$d + 1 day" +%F)
done
echo "downloaded $ok, skipped $skip, failed $fail"
