# Bot contract clustering (Ethereum, Base)

Clusters the sandwich bot contracts of one chain in two DBSCAN stages with `eps = 0.25` and `min_samples = 1`. Stage 1 uses the Jaccard distance of the opcode 3-grams of the bytecode. Stage 2 merges these clusters by the overlap `|A∩B| / min(|A|, |B|)` of their EVMole function selector sets. `ethereum_sandwich_bot_clustering.py` and `base_sandwich_bot_clustering.py` differ only in their default CSV, RPC variable and output name.

## Requirements

- Python 3.14 with `requirements.txt`.
- A JSON-RPC endpoint for the chain. Code and storage are read at the latest block, so an archive node is not needed. The scan for proxy upgrades calls `eth_getLogs` over the full chain history.
- The chain's [paper population](../README.md#paper-population) from stage 14 of the [run order](../README.md#run-order). The scripts split each `entity_id` at `:`, which drops the `single:`, `pair:` and `contract:` prefixes, and cluster every `0x` address in it.

| Variable | Meaning |
|---|---|
| `CLUSTER_CSV` | population CSV, default `./exports/ethereum_population_sandwiches.csv` or `./exports/base_population_sandwiches.csv` |
| `EVM_RPC_ETHEREUM`, `EVM_RPC_BASE` | JSON-RPC endpoint of the chain |

## Run

```sh
CLUSTER_CSV=exports/ethereum_population_sandwiches.csv \
EVM_RPC_ETHEREUM=http://127.0.0.1:8545 \
    python "$REPO/evm/clustering/ethereum_sandwich_bot_clustering.py"
```

The script prints the clusters and writes `plot/<chain>_bot_smart_contract_clustering.pdf` under the current directory, with `<chain>` `eth` or `base`.
