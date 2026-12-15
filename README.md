# No Place to Hide: An Analysis on Protected Order Flow Sandwich Attacks

Code to reproduce the data collection and sandwich detection of the paper on Ethereum, Base, Arbitrum, Tron, Monad and Solana.

| Directory | Content |
|---|---|
| [evm](evm/README.md) | EVM collection, detection, bot attribution and enrichment |
| [solana](solana/README.md) | Solana collection, detection and enrichment |
| [evm/reorg](evm/reorg/README.md) | Ethereum reorg collection and analysis |
| [evm/backrun](evm/backrun/README.md) | Ethereum back-run analysis |
| [evm/clustering](evm/clustering/README.md) | Ethereum and Base contract clustering |
| [evm/tron_mempool](evm/tron_mempool/README.md) | Tron pending-pool collector and arrival-order analysis |

Set `REPO` to the directory of this repository. The commands in the READMEs refer to it as `$REPO`.

Use Python 3.14 and `requirements.txt`. `requirements-lock.txt` pins every transitive dependency. `evm/backrun/`, `evm/clustering/`, `evm/reorg/` and `evm/tron_mempool/` have their own `requirements.txt`. Set the RPC endpoints in the environment ([EVM](evm/README.md#environment-variables), [Solana](solana/README.md#environment-variables)). Run the scripts from a separate data directory unless a stage says otherwise.

The code is released under the terms in [LICENSE](LICENSE).
