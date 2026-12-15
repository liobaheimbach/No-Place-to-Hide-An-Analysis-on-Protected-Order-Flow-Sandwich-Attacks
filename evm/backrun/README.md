# Pool availability and back-run counterfactual (Ethereum)

Counts the alternative pools for each private sandwich victim's token pair and tests whether the victim alone created a gross-profitable direct arbitrage. Both use the state at the end of the block before the victim.

## Requirements

- Python 3.14 with `requirements.txt`, and `uv` for the two `fetch_and_process` Python scripts, which pin their own dependencies.
- `cryo` built from commit `eba6192` (`cryo --version` prints `cryo 0.3.2-24-geba6192`). `EXPECTED_CRYO_VERSION` accepts another build.
- `jq`, `curl` and `shasum`. `CRYO_BIN`, `UV_BIN`, `JQ_BIN`, `CURL_BIN` and `SHASUM_BIN` override the binaries.
- `RPC_URL`, an Ethereum archive RPC. Pools are read at historical blocks with `eth_call`.
- `PYTHON`, the interpreter for the `run.sh` scripts (default `.venv/bin/python` in this directory).

## Input

Export the Ethereum [paper population](../README.md#paper-population) into `data/`:

```sh
python "$REPO/evm/realbots/export_population.py" --db swaps_ethereum.duckdb \
  --chain ethereum --mutual-dir mutual_attacks \
  --members bot_entity_sandwiches_private --visibility tx_visibility \
  --out-dir "$REPO/evm/backrun/data"
```

This writes `data/ethereum_population_sandwiches.csv` and `data/ethereum_population_private_victims.csv`. Set `SANDWICHES` and `PRIVATE_VICTIMS` together to use other paths. Both files must come from one export run. Stage 3 keeps only the victims in the private-victim list and checks every remaining transaction against its receipt.

## Run order

The stage scripts are in `$REPO/evm/backrun`.

| # | Stage | Reads | Writes |
|---|---|---|---|
| 1 | `fetch_and_process/run_fetch.sh` | RPC (cryo) | `data/pool_creation_logs/` |
| 2 | `fetch_and_process/run_process.sh` | the logs, RPC | `data/processed/pool_creation_two_token.parquet` |
| 3 | `creation_and_activity_analysis/run.sh` | population CSV, private-victim list, pool table, `data/pool_creation_logs/parquet`, RPC | `creation_and_activity_analysis/output/` |
| 4 | `backrun_analysis/run.sh` | victim events, pool activity, pool counts, RPC | `backrun_analysis/output/` |

Stage 1 scans Uniswap V1 from block 6,627,917 and the other topics from block 10,000,835 to block 25,433,938 (`END_BLOCK` in `run_fetch.sh`). A rerun into the same `OUT_DIR` must use the same `END_BLOCK`. `OVERWRITE=1` fetches and decodes the files already in `OUT_DIR` again.

## Definitions

- A pool is active at the end of `victim_block - 1` when its family's historical getter reports liquidity. A failed call leaves it unknown. Pools that fail contract validation count neither as created nor active.
- `activity_inferred_from_observed_swap` marks a V3 source pool with zero current-range liquidity that the same-block front-run swapped through. It counts as active.
- Only exact counts enter the distributions.
- Stage 4 covers the private victims whose front-run is in the same block. A route is victim-created when the pre-victim state admits no gross-profitable input and the post-victim state does. It is victim-expanded when the same input yields strictly more after the victim.
- Stage 4 skips V2-style pools without a reviewed implementation or verified fee adapter, V3-style pools outside the Uniswap V3 factory, and hooked or dynamic-fee V4 pools.
