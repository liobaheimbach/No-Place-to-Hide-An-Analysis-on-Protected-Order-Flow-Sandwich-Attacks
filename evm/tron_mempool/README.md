# Tron mempool arrival order

Compares the order in which transactions first appear in a Tron node's pending pool with their order in the block.

## Requirements

Python 3.14. The analysis scripts need `requirements.txt`. The collector needs the top-level `requirements.txt` and a Tron wallet-API base in `TRON_RPC_URL` (or `--rpc`).

## Collection

The collector polls the pending-transaction list every 0.3 s and fetches every new block. From a writable data directory, run:

```sh
python "$REPO/evm/tron_mempool/observe_tron_mempool_order.py" \
    --minutes 4320 --out tron_mempool_order_72h
```

It writes `polls.csv`, `seen.csv`, `txs.csv` and `blocks.csv`. Its docstring lists their columns. A transaction's first sighting is the first poll that lists it. It reflects only the nodes behind the polled endpoint. Transactions first seen in the same poll are tied.

The paper's run went from 2026-12-05 08:22 to 2026-12-08 08:22 UTC against one provider. The paper uses the blocks with timestamp in [2026-12-06 00:00, 2026-12-08 00:00) UTC, exported with:

```sh
python "$REPO/evm/tron_mempool/export_window.py" --raw tron_mempool_order_72h \
    --start 2026-12-06 --end 2026-12-08 --out tron_mempool
```

## Analysis

Pass the export or the collector's CSV directory as `--data`, and the window as `--start` and `--end`.

```sh
python "$REPO/evm/tron_mempool/analyze.py" --data tron_mempool --start 2026-12-06 --end 2026-12-08 --out out
python "$REPO/evm/tron_mempool/robust_host.py" --data tron_mempool --start 2026-12-06 --end 2026-12-08 --out out
python "$REPO/evm/tron_mempool/validate_pairs.py" --data tron_mempool --start 2026-12-06 --end 2026-12-08
python "$REPO/evm/tron_mempool/plot_order.py" out
```

| Script | Writes |
|---|---|
| `analyze.py` | `pairs_by_gap.csv` (pairs and overtaken pairs per gap in polls, 40 polls or more pooled), `victim_curve.csv` (share of transactions overtaken by one first seen at least x s later), `summary.json` |
| `robust_host.py` | `robust_host.json`, pairs 1 to 4 polls apart split by whether the later transaction's poll had the same backend as the poll before |
| `validate_pairs.py` | exit status 1 when its tied pairs and inversion share differ from the collector's `blocks` scores |
| `plot_order.py` | `tron_mempool_order.pdf` and `.png` from `pairs_by_gap.csv` |

Only transactions first seen strictly before their block's timestamp are compared. In a pair from one block whose sightings are k ≥ 1 polls apart, the later-seen transaction overtakes when it sits earlier in the block. Tied pairs are not compared. `--max-poll-gap S` of `analyze.py` drops blocks whose compared arrivals span a gap of more than S seconds between consecutive polls.
