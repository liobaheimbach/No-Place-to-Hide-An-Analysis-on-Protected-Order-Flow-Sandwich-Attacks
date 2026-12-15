# Solana collection and detection

Collection, detection, gating and trader counts for Solana.

## Requirements

- Python 3.14 with `../requirements.txt`. `fetch_swaps_solana.py` needs `solders` for base64 transaction decoding. `based58` is optional and decodes faster.
- A Solana JSON-RPC endpoint that serves `getBlock` with full transaction details in base64.
- Parallel detection needs Linux.

### Environment variables

| Variable | Meaning |
|---|---|
| `SOLANA_RPC_URL` | Solana JSON-RPC endpoint for `fetch_swaps_solana.py`. `--rpc` overrides it. |

## Run order

Run from a separate data directory.

| # | Stage | Reads | Writes |
|---|---|---|---|
| 1 | `python "$REPO/solana/ingest/fetch_swaps_solana.py" --db swaps_solana.duckdb --start-slot 202671500 --slots 227313500 --workers 4 --concurrency 8` | RPC | `swaps`, `token_transfers`, `slot_leaders`, `ingested_slots`, `tx_meta_solana`, `tx_balance_deltas`, `tx_token_deltas` |
| 2 | `python "$REPO/solana/detect/run_detection_solana.py" --db swaps_solana.duckdb --output-table sandwiches_raw --start-slot 202671500 --end-slot 429984999 --last-front-slot 429980964 --chunk-slots 25000 --amount-match-lo 0.5` | `swaps`, `token_transfers`, `slot_leaders` | `sandwiches_raw`, `detection_runs_solana` |
| 3 | `python "$REPO/solana/detect/enrich_eventual_fill.py" --db swaps_solana.duckdb` | `sandwiches_raw`, `swaps` | `eventual_fill` column on `sandwiches_raw` |
| 4 | `python "$REPO/solana/detect/apply_fill_gate.py" --db swaps_solana.duckdb` | `sandwiches_raw` | `sandwiches` |
| 5 | `python "$REPO/solana/detect/build_trader_swap_counts.py" --db swaps_solana.duckdb` | `swaps`, `sandwiches` | `trader_swap_counts` |
| 6 | `python "$REPO/evm/realbots/build_real_bots.py" --db swaps_solana.duckdb` | `sandwiches`, `trader_swap_counts` | `bot_stats`, `real_bots` |
| 7 | `python "$REPO/evm/realbots/exclude_mutual_attacks.py" --db swaps_solana.duckdb --layout wallet --out-dir mutual_attacks` | `sandwiches`, `real_bots` | `mutual_attacks/excluded_attacks.parquet`, `mutual_attacks/real_bots.parquet`, `mutual_attacks/manifest.json` |

Stage 1 covers slots 202,671,500 through 429,984,999.

`slot_leaders` is read from the Fee reward of each block. The slot leaders of epochs 511–530 (slots 220,752,000 through 229,391,999) come from the Solana Foundation public RPC, because other sources serve those blocks without rewards. Use an RPC that returns block rewards and run this before the full stage 1 command, which then skips the ingested slots:

```sh
python "$REPO/solana/ingest/fetch_swaps_solana.py" --db swaps_solana.duckdb --rpc <rpc-url> --start-slot 220752000 --slots 8640000 --workers 4 --concurrency 8
```

Stage 1 keeps the stored leader of an ingested slot. Crawl these epochs into a database that does not hold them yet.

The paper ran stage 2 into a separate output database with three workers. Set the two reserves to suit the machine.

```sh
python "$REPO/solana/detect/run_detection_solana.py" \
  --db solana_detection.duckdb --attach-swaps-db swaps_solana.duckdb \
  --output-table sandwiches_raw --runs-table detection_runs_solana \
  --start-slot 202671500 --end-slot 429984999 --last-front-slot 429980964 \
  --chunk-slots 25000 --amount-match-lo 0.5 \
  --workers 3 --threads 4 --memory-limit-gb 16 \
  --min-available-memory-gib 30 --min-free-disk-gib 300
```

Rerun with the same corpus, tables, grid and thresholds to resume. Copy `sandwiches_raw` into the database that holds `swaps` before stage 3.

Stage 3 works in `ef_work/` unless `--work-dir` is set. Use a separate work directory for a different raw detection input. Stage 5 must cover the slot range of `sandwiches`.

## Definitions

- `back_fill_ratio` is the share of the front sold back in the pairing window. `eventual_fill` is the share of the front's position the bot eventually sells back on the pool. Stage 4 keeps a row when `back_fill_ratio >= 0.99` or `eventual_fill >= 0.99`. A front that opens no position has `eventual_fill` NULL.
- The back must satisfy `back.leader_seq <= front.leader_seq + max_leaders_apart`, where `--max-leaders-apart` defaults to 2. `leader_seq` counts leader changes. It increases by one at each slot in `slot_leaders` whose leader differs from the leader of the preceding slot in that table.
- `sandwich_type` follows the [EVM definition](../evm/README.md#definitions) per slot, with `cross_slot_wide` and `within_slot_wide`. Position is `swaps.tx_index`, which counts vote transactions. Stage 4 does not recompute it.
- `is_profitable = back_amount_out > front_amount_in`. Unprofitable sandwiches stay in the table.
- A trader enters `real_bots` with the [EVM floors](../evm/README.md#definitions) on `sw_count`, `profit_rate` and `sandwich_density`. The density denominator is every swap row of the trader in `trader_swap_counts`, failed transactions included. Detection reads only `NOT failed` rows. Front legs count for `bot_front` and back legs for `bot_back`.
- Stage 7 applies the rule in the docstring of `evm/realbots/exclude_mutual_attacks.py` (wallet layout). The paper population is the sandwiches whose `bot_front` is in `mutual_attacks/real_bots.parquet`, minus `excluded_attacks.parquet`, keyed by `(front_tx, back_tx, pool, bot_front, front_slot)`.

| Detector output | Paper term |
|---|---|
| `is_evasive = FALSE` | vanilla sandwich |
| `is_evasive = TRUE` (cross-account link) | evasive, "separate account" kind |
| `n_front_legs > 1 OR n_back_legs > 1` | evasive, "split leg" kind |
| `sandwich_type = 'tight'` | tight (bundle) |
| `sandwich_type = 'within_slot_wide'` | within-block (within-slot) |
| `sandwich_type = 'cross_slot_wide'` | cross-block (cross-slot) |
| `is_profitable` | profitable |
