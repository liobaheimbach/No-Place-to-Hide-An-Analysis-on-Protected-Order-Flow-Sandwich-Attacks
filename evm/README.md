# EVM collection and detection

Run each script from the directory that holds the chain database. The stage tables give each script relative to `$REPO/evm`. Run a Python stage as `python "$REPO/evm/<script>"` with the flags shown, and M3 as `"$REPO/evm/visibility/fetch_mempool_dumpster.sh"`. `--help` lists every flag.

## Environment variables

| Variable | Meaning |
|---|---|
| `EVM_RPC_ETHEREUM`, `EVM_RPC_BASE`, `EVM_RPC_ARBITRUM`, `EVM_RPC_MONAD`, `EVM_RPC_TRON` | JSON-RPC endpoint of the chain. On Tron this is the EVM shim, e.g. `<provider>/jsonrpc`. |
| `TRON_NATIVE_API` | Tron native wallet HTTP API base without `/jsonrpc` |
| `TRON_RPC_URL` | Tron wallet-API base for the [pending-pool collector](tron_mempool/README.md) |
| `PYTHON` | optional interpreter for the parquet check of M3 |

## Run order

`<chain>` is `ethereum`, `base`, `arbitrum`, `tron` or `monad`. Pass `--db swaps_<chain>.duckdb` to every stage that takes it. M4 reads only `mempool_dumpster/` and takes no `--db`.

| # | Stage | Reads | Writes |
|---|---|---|---|
| 1 | `ingest/fetch_swaps.py --chain <chain> --start-date 2023-07-01 --end-date 2026-07-01` | RPC | `swaps`, `ingested_ranges` |
| 2 | `detect/run_detection.py` with the [paper settings](#paper-detection-settings) | `swaps` | `sandwiches`, `detection_runs` |
| 3 | `ingest/fetch_victim_to_addresses.py --chain <chain>` | `sandwiches`, RPC | `victim_to_addresses` |
| 4 | `entities/build_bot_entities.py clean` | `sandwiches`, `swaps`, `victim_to_addresses` | rewrites `sandwiches` |
| 5 | `entities/fetch_swap_senders.py --chain <chain>` | `swaps`, RPC | `swap_tx_senders` |
| 6 | `entities/build_bot_entities.py select` | `sandwiches`, `swaps`, `victim_to_addresses`, `swap_tx_senders` | `bot_entities`, `bot_entity_sandwiches` |
| 7 | `realbots/exclude_mutual_attacks.py --layout entity --out-dir mutual_attacks` | `sandwiches`, `bot_entities`, `bot_entity_sandwiches`, `victim_to_addresses` | `mutual_attacks/` |
| 8 | `realbots/build_real_bots.py` | `sandwiches`, `swaps` | `bot_stats`, `real_bots` |
| 9 | `realbots/extract_real_bot_attempts.py --max-blocks-apart 5` | `swaps`, `real_bots` | `real_bot_attempts` |
| 10 | `enrich/enrich_tokens.py --chain <chain> --stage pools` | `sandwiches` | `pools` |
| 11 | `enrich/enrich_tokens.py --chain <chain> --stage tokens` | `pools` | `tokens` |
| 12 | `enrich/fetch_tx_fees_base.py` (Base) or `enrich/fetch_tx_fees_tron.py` (Tron), with `--exclude mutual_attacks/excluded_attacks.parquet` | `sandwiches`, `bot_entity_sandwiches`, `real_bot_attempts`, `real_bots` | `tx_fees` |
| 13 | `ingest/fetch_block_times.py --chain <chain> --exclude mutual_attacks/excluded_attacks.parquet` | `sandwiches`, `bot_entity_sandwiches` | `block_times` |
| 14 | `realbots/export_population.py --chain <chain> --mutual-dir mutual_attacks` | `sandwiches`, `bot_entity_sandwiches`, `mutual_attacks/`, `block_times`, `pools`, `tokens` | `exports/<chain>_population_sandwiches.csv` |

Repeat stage 3 until it exits 0. Run stage 4 once, then rebuild anything derived from `sandwiches`. Arbitrum and Monad skip stages 8, 9 and 12.

Ethereum runs stages 1–4, then M1–M7, then stages 5–12 and 14 with the variants below. M1 replaces stage 13.

| # | Stage | Reads | Writes |
|---|---|---|---|
| M1 | `ingest/fetch_block_times_eth.py` | `swaps`, RPC | `block_times` |
| M2 | `ingest/build_day_blocks.py` | `swaps`, RPC | `day_blocks` |
| M3 | `visibility/fetch_mempool_dumpster.sh 2023-08-08 2026-07-10` | Mempool Dumpster archive | `mempool_dumpster/` parquet files |
| M4 | `visibility/classify_hours.py --out hour_quality.csv` | `mempool_dumpster/` | `hour_quality.csv` |
| M5 | `visibility/build_tx_visibility.py` | `swaps`, `block_times`, `hour_quality.csv`, `mempool_dumpster/` | `tx_visibility` |
| M6 | `visibility/build_sandwich_victim_vis.py` | `sandwiches`, `tx_visibility` | `sandwich_victim_vis` |
| M7 | `visibility/build_visibility_views.py` | `sandwiches`, `sandwich_victim_vis` | views `sandwiches_only_private`, `sandwiches_only_public` |
| 6 | `entities/build_bot_entities.py select --private` | as stage 6, `tx_visibility` | also `bot_entities_private`, `bot_entity_sandwiches_private` |
| 7 | `realbots/exclude_mutual_attacks.py --layout entity --bots bot_entities_private --members bot_entity_sandwiches --visibility tx_visibility --out-dir mutual_attacks` | as stage 7, `tx_visibility` | `mutual_attacks/` |
| 8 | `realbots/build_real_bots.py`, and again with `--sandwich-table sandwiches_only_private` and `--sandwich-table sandwiches_only_public` | as stage 8, views, `sandwich_victim_vis` | `real_bots`, `real_bots_only_private`, `real_bots_only_public` and their `bot_stats` |
| 9 | `realbots/extract_real_bot_attempts.py --max-blocks-apart 5 --bots-table real_bots_only_private` | `swaps`, `real_bots_only_private` | `real_bot_attempts` |
| 12 | `enrich/fetch_tx_fees_private.py --exclude mutual_attacks/excluded_attacks.parquet` | `sandwiches`, `bot_entity_sandwiches_private`, `real_bot_attempts`, `real_bots_only_private`, `swaps` | `tx_fees` |
| 14 | `realbots/export_population.py --chain ethereum --mutual-dir mutual_attacks --members bot_entity_sandwiches_private --visibility tx_visibility` | as stage 14, `bot_entity_sandwiches_private`, `tx_visibility` | also `exports/ethereum_population_private_victims.csv` |

Repeat Ethereum stage 12 until it exits 0.

M3 downloads the daily [Mempool Dumpster](https://github.com/flashbots/mempool-dumpster) files from https://mempool-dumpster.flashbots.net, which begin on 2023-08-08. Sightings for 2023-07-01 to 2023-08-07 come from Mempool.guru (https://mempool.guru/). Place them in the same layout, `mempool_dumpster/YYYY-MM/YYYY-MM-DD.parquet` with columns `hash` and `timestamp`. M4 labels a day only when the archive holds a file dated at least ten days later, so M3 runs to 2026-07-10.

M5 labels a swap `public` when its earliest Mempool Dumpster sighting, rounded to the nearest second, is earlier than its block timestamp. Otherwise it is `private` in a UTC hour of good archive quality, `unknown` in a bad hour or on a day without an archive file, and unlabeled in the other hours.

Part of the Ethereum mempool validation relies on an internal Flashbots dataset, which we cannot release. M5 reads it as the optional table `public_mempool_sightings(tx_hash)` and labels the swaps listed there `public`, with no timestamp or hour-quality check. For the paper, the table holds the transactions this dataset saw before four seconds into their block's slot.

Rebuild M6 and M7 after anything that rewrites `sandwiches` or `tx_visibility`, because they key on `sandwiches.rowid`.

M2 and `ingest/fetch_block_builders.py` feed the builder analysis. The script writes `block_builders`. By default it reads `day_blocks` and the view below. `--census-from` and `--census-to` give a block window instead. Create the view and run the script in the directory that holds `mutual_attacks/`.

```sql
CREATE VIEW eth_entity_private_sw_view AS
SELECT s.* FROM sandwiches s
JOIN bot_entity_sandwiches_private m USING (front_tx, back_tx, pool)
ANTI JOIN 'mutual_attacks/excluded_attacks.parquet' x USING (front_tx, back_tx, pool)
WHERE m.entity_id IN (SELECT bot FROM 'mutual_attacks/real_bots.parquet');
```

## Paper detection settings

The study runs from 2023-07-01 inclusive to 2026-07-01 exclusive (UTC). Monad data begins at its mainnet launch on 2025-11-24. Block bounds are inclusive and chunks start at `START`.

```
# CHAIN    START       END         CHUNK
ethereum   17595510    25433938    10000
base       690127      48037326    200000
arbitrum   106616580   479089705   1000000
tron       52516080    84064751    1000000
monad      1           84784216    500000
```

Use a database whose `swaps` table holds only the study interval. Set `CHAIN`, `START`, `END` and `CHUNK` from the table.

```sh
python "$REPO/evm/detect/run_detection.py" --db "swaps_${CHAIN}.duckdb" \
  --start-block "$START" --end-block "$END" --chunk-blocks "$CHUNK" \
  --max-blocks-apart 5 --amount-match-lo 0.99 --amount-match-hi 1.01 \
  --victim-count 1 --threads 8 --memory-limit-gb 32
```

## Definitions

- `sandwich_type` is `cross_block_wide` when the back lands in a later block. A same-block sandwich is `tight` when only its own legs and victims, or those of sandwiches with the same `front_tx` and `back_tx`, lie between `front_tx` and `back_tx`. Otherwise it is `within_block_wide`.
- `split_leg` marks a front or back leg with more than one same-direction swap event on the pool.
- Bots need 100 sandwiches, a profit rate of 0.6 and a density of 0.25. On Ethereum, at least 0.66 of a bot's sandwiches must have only private victims. `build_bot_entities.py --private` applies this with `--min-private-share`. `build_real_bots.py` applies it to `sandwiches_only_private` with `--private-share-floor`. `build_bot_entities.py --help` defines the floors.

## Paper population

The paper population is the sandwiches that `bot_entity_sandwiches` assigns to `bot_entities`, joined on `(front_tx, back_tx, pool)`. On Ethereum these tables are `bot_entity_sandwiches_private` and `bot_entities_private`. The population leaves out the attacks in `mutual_attacks/excluded_attacks.parquet` and keeps the entities in `mutual_attacks/real_bots.parquet`. Stage 14 exports it for the [back-run analysis](backrun/README.md) and the [clustering](clustering/README.md). The [reorg analysis](reorg/README.md) reads `real_bots`.
