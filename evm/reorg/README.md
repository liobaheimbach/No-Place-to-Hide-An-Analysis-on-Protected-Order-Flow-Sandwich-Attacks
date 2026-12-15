# Reorged-block exposure (Ethereum)

Collects the transactions of stale (reorged-out) execution payloads and classifies each by its visibility at stale-block time and its sandwich role after canonical re-inclusion.

## Requirements

- Python 3.14 with `requirements.txt`. Stage 01 installs the DuckDB `httpfs` extension on first run.
- Network access to the public Xatu archive at `data.ethpandaops.io` and the PublicNode endpoints `ethereum-rpc.publicnode.com` and `ethereum-beacon-api.publicnode.com` (stage 01), and to the dora explorer and the `r.jina.ai` reader (stage 02).

## Collection

The stages write to `data/` next to the scripts and can run from any directory:

```sh
python "$REPO/evm/reorg/01_get_xatu_reorged_blocks.py"
python "$REPO/evm/reorg/02_fetch_reorged_blocks.py"
python "$REPO/evm/reorg/03_parse_reorged_blocks.py"
```

| Stage | Writes |
|---|---|
| 01 | stale-block inventory from Xatu reorg events and its digest in `data/reorged_blocks.sha256` |
| 02 | block bodies from the dora explorer, with the jina reader as fallback |
| 03 | `data/reorged_block_transactions.parquet`, one row per (stale block, transaction) |

Stage 01 defaults to 2023-07-01 through 2026-06-30 and execution blocks 17,595,510–25,433,938 (`--start-date`, `--end-date`, `--start-block`, `--end-block`). Stages 02 and 03 refuse an inventory that does not match the digest.

Body coverage begins in January 2024 because the explorers serve no stale bodies before then.

## Analysis

Run from the directory that holds `swaps_ethereum.duckdb` after the [EVM pipeline](../README.md#run-order), including the visibility stages and `real_bots`. It reads `swaps`, `sandwiches`, `block_times`, `tx_visibility`, `real_bots`, `hour_quality.csv` and the `mempool_dumpster/` parquet files:

```sh
python "$REPO/evm/reorg/analyze_reorg_private_sandwiches.py" --stage all \
    --db swaps_ethereum.duckdb \
    --reorg-parquet "$REPO/evm/reorg/data/reorged_block_transactions.parquet" \
    --hour-csv hour_quality.csv --dumpster-dir mempool_dumpster --work-dir .
```

It writes `reorg_analysis.duckdb` and `reorg_stale_swaps.duckdb` into `--work-dir`. The steps are build (stale swap orderings per fork chain), detect (`../detect/run_detection.py` on those orderings), firstseen (earliest Mempool Dumpster sighting) and classify (`reorg_tx_class`, one row per reorged transaction).

A transaction is reorg-exposed when it was private at stale-block time, in no sandwich of the stale ordering, and a sandwich victim on canonical re-inclusion. The summary after classify, or `--stage summary`, counts these transactions and their republications, for any sandwich and for the bots in `--bots` (default `real_bots`). The paper reports the `--bots` counts.
