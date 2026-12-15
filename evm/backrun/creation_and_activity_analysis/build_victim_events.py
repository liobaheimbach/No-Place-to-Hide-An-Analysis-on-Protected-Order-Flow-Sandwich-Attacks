#!/usr/bin/env python3
"""Expand the population's sandwich rows to one row per victim transaction.

Every row of ``--sandwiches`` is a sandwich.  Its embedded ``victim_txs`` list
is checked against ``victim_count`` and expanded.
The expanded events are then restricted to the private victims listed in
``--private-victims``: a private-scope sandwich needs only one private victim,
and the study covers the private victims only.  Every listed victim must be an
expanded event.
Ethereum receipts then establish the transaction positions and verify the
reported frontrun/backrun blocks before the victim-level table is published.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
from typing import Any

import polars as pl

from pool_states import parse_rpc_int, rpc_result
from rpc import run_rpc_calls


PIPELINE_DIR = Path(__file__).resolve().parents[1]
DEFAULT_SANDWICHES = (
    PIPELINE_DIR / "data" / "ethereum_population_sandwiches.csv"
)
DEFAULT_PRIVATE_VICTIMS = (
    PIPELINE_DIR / "data" / "ethereum_population_private_victims.csv"
)
DEFAULT_RPC = "http://127.0.0.1:8545"
DEFAULT_OUTPUT = Path("sandwich_victim_events.parquet")
DEFAULT_REPORT = Path("sandwich_victim_events_report.json")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sandwiches", type=Path, default=DEFAULT_SANDWICHES)
    parser.add_argument(
        "--private-victims", type=Path, default=DEFAULT_PRIVATE_VICTIMS,
        help="CSV of (front_tx, back_tx, victim_tx) labelled private",
    )
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument(
        "--rpc-url", default=os.environ.get("RPC_URL", DEFAULT_RPC)
    )
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.batch_size < 1 or args.workers < 1:
        parser.error("--batch-size and --workers must be positive")
    return args


def normalize_tx_hash(value: Any, label: str) -> str:
    tx_hash = str(value).strip().lower()
    if (
        len(tx_hash) != 66
        or not tx_hash.startswith("0x")
        or any(character not in "0123456789abcdef" for character in tx_hash[2:])
    ):
        raise ValueError(f"invalid {label}: {value!r}")
    return tx_hash


def normalize_address(value: Any, label: str) -> str:
    address = str(value).strip().lower()
    if (
        len(address) != 42
        or not address.startswith("0x")
        or any(character not in "0123456789abcdef" for character in address[2:])
    ):
        raise ValueError(f"invalid {label}: {value!r}")
    return address


def parse_victim_txs(value: Any) -> list[str]:
    if not isinstance(value, str):
        raise ValueError("sandwich row has no victim_txs list")
    raw = value.strip()
    if not raw.startswith("[") or not raw.endswith("]"):
        raise ValueError(f"invalid victim_txs list: {value!r}")
    body = raw[1:-1].strip()
    if not body:
        return []
    return [
        normalize_tx_hash(item, "victim transaction hash")
        for item in body.split(",")
    ]


def expand_victims(sandwiches: pl.DataFrame) -> pl.DataFrame:
    """Return one event per embedded victim of a sandwich row."""

    required = {
        "front_tx",
        "back_tx",
        "front_block",
        "back_block",
        "blocks_apart",
        "victim_count",
        "victim_txs",
    }
    missing = sorted(required - set(sandwiches.columns))
    if missing:
        raise ValueError(f"sandwich CSV is missing required columns: {missing}")
    pair_keys = ["front_tx", "back_tx"]
    if sandwiches.select(pair_keys).unique().height != sandwiches.height:
        raise ValueError("sandwich CSV contains duplicate round-trip keys")
    if sandwiches.filter(
        pl.col("blocks_apart") != pl.col("back_block") - pl.col("front_block")
    ).height:
        raise ValueError("sandwich CSV blocks_apart disagrees with front/back blocks")

    rows: list[dict[str, Any]] = []
    for source in sandwiches.with_row_index("sandwich_row").iter_rows(named=True):
        victim_txs = parse_victim_txs(source["victim_txs"])
        expected = int(source["victim_count"])
        if len(victim_txs) != expected:
            raise ValueError(
                "victim_count does not match victim_txs length for "
                f"{source['front_tx']}/{source['back_tx']}: "
                f"{expected} != {len(victim_txs)}"
            )
        if len(set(victim_txs)) != len(victim_txs):
            raise ValueError(
                "duplicate victim transaction within sandwich row "
                f"{source['front_tx']}/{source['back_tx']}"
            )
        front_tx = normalize_tx_hash(source["front_tx"], "front_tx")
        back_tx = normalize_tx_hash(source["back_tx"], "back_tx")
        for victim_position, victim_tx in enumerate(victim_txs):
            # The victim_addresses field is an aggregate unique-address
            # list, not positionally aligned with victim_txs.  Preserve it as
            # source metadata; the exact sender is attached from the receipt.
            rows.append(
                {
                    **source,
                    "front_tx": front_tx,
                    "back_tx": back_tx,
                    "victim_tx": victim_tx,
                    "victim_position": victim_position,
                }
            )

    events = pl.DataFrame(rows, infer_schema_length=None)
    event_keys = ["front_tx", "victim_tx", "back_tx"]
    if events.select(event_keys).unique().height != events.height:
        raise ValueError("expansion produces duplicate victim event keys")
    if events["victim_tx"].n_unique() != events.height:
        raise ValueError("one victim transaction is assigned to multiple sandwiches")
    return events.sort(["front_block", "front_tx", "victim_position"])


def restrict_to_private_victims(
    events: pl.DataFrame, private_victims: pl.DataFrame
) -> pl.DataFrame:
    """Keep the events whose (front, victim, back) key is listed as private."""

    key = ["front_tx", "victim_tx", "back_tx"]
    missing = sorted(set(key) - set(private_victims.columns))
    if missing:
        raise ValueError(f"private-victim list is missing columns: {missing}")
    listed = private_victims.select(
        [
            pl.col(column)
            .map_elements(
                lambda value, column=column: normalize_tx_hash(value, column),
                return_dtype=pl.String,
            )
            .alias(column)
            for column in key
        ]
    )
    if listed.unique().height != listed.height:
        raise ValueError("private-victim list contains duplicate keys")
    kept = events.join(listed, on=key, how="semi")
    if kept.height != listed.height:
        unmatched = listed.join(events, on=key, how="anti")
        raise ValueError(
            f"{unmatched.height} listed private victims are not victims of a "
            "sandwich row in the sandwich CSV; were both files written by the "
            "same export run?"
        )
    return kept.sort(["front_block", "front_tx", "victim_position"])


def attach_receipt_positions_from_responses(
    events: pl.DataFrame,
    responses: dict[tuple[Any, ...], dict[str, Any]],
) -> pl.DataFrame:
    tx_hashes = set(events["front_tx"].to_list())
    tx_hashes.update(events["victim_tx"].to_list())
    tx_hashes.update(events["back_tx"].to_list())
    receipts: dict[str, dict[str, Any]] = {}
    for tx_hash in sorted(tx_hashes):
        value, error = rpc_result(responses[("receipt", tx_hash)])
        if error is not None:
            raise RuntimeError(f"transaction receipt unavailable for {tx_hash}: {error}")
        if not isinstance(value, dict):
            raise RuntimeError(f"transaction receipt missing for {tx_hash}")
        try:
            receipt_hash = normalize_tx_hash(value["transactionHash"], "receipt hash")
            block_number = parse_rpc_int(value["blockNumber"])
            tx_index = parse_rpc_int(value["transactionIndex"])
            status = parse_rpc_int(value["status"])
            sender = normalize_address(value["from"], "receipt sender")
            block_hash = normalize_tx_hash(value["blockHash"], "receipt block hash")
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError(f"invalid transaction receipt for {tx_hash}: {exc}") from exc
        if receipt_hash != tx_hash:
            raise RuntimeError(f"transaction receipt hash mismatch for {tx_hash}")
        if status != 1:
            raise RuntimeError(f"study transaction reverted: {tx_hash}")
        receipts[tx_hash] = {
            "block": block_number,
            "index": tx_index,
            "sender": sender,
            "block_hash": block_hash,
        }

    output: list[dict[str, Any]] = []
    for event in events.iter_rows(named=True):
        front = receipts[event["front_tx"]]
        victim = receipts[event["victim_tx"]]
        back = receipts[event["back_tx"]]
        if front["block"] != int(event["front_block"]):
            raise ValueError(f"front_block disagrees with receipt: {event['front_tx']}")
        if back["block"] != int(event["back_block"]):
            raise ValueError(f"back_block disagrees with receipt: {event['back_tx']}")
        if not front["block"] <= victim["block"] <= back["block"]:
            raise ValueError(
                "victim receipt block lies outside its sandwich interval: "
                f"{event['victim_tx']}"
            )
        if front["block"] == victim["block"] and front["index"] >= victim["index"]:
            raise ValueError(f"frontrun is not before victim: {event['victim_tx']}")
        if victim["block"] == back["block"] and victim["index"] >= back["index"]:
            raise ValueError(f"victim is not before backrun: {event['victim_tx']}")
        output.append(
            {
                **event,
                "front_tx_index": front["index"],
                "victim_block": victim["block"],
                "victim_tx_index": victim["index"],
                "victim_sender": victim["sender"],
                "victim_block_hash": victim["block_hash"],
                "back_tx_index": back["index"],
            }
        )
    return pl.DataFrame(output, infer_schema_length=None).sort(
        ["victim_block", "victim_tx_index", "victim_tx"]
    )


def attach_receipt_positions(
    events: pl.DataFrame,
    rpc_url: str,
    batch_size: int,
    workers: int,
) -> pl.DataFrame:
    tx_hashes = set(events["front_tx"].to_list())
    tx_hashes.update(events["victim_tx"].to_list())
    tx_hashes.update(events["back_tx"].to_list())
    calls = [
        {
            "key": ("receipt", tx_hash),
            "method": "eth_getTransactionReceipt",
            "params": [tx_hash],
        }
        for tx_hash in sorted(tx_hashes)
    ]
    responses = run_rpc_calls(
        rpc_url, calls, batch_size, workers, "Study transaction receipts"
    )
    return attach_receipt_positions_from_responses(events, responses)


def require_ethereum_mainnet(
    rpc_url: str, batch_size: int, workers: int
) -> None:
    responses = run_rpc_calls(
        rpc_url,
        [{"key": ("chain_id",), "method": "eth_chainId", "params": []}],
        batch_size,
        workers,
        "RPC chain identity",
    )
    value, error = rpc_result(responses[("chain_id",)])
    if error is not None:
        raise RuntimeError(f"cannot verify RPC chain: {error}")
    if parse_rpc_int(value) != 1:
        raise RuntimeError(f"RPC is not Ethereum mainnet: chain ID {value}")


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    args = parse_args()
    sandwiches = pl.read_csv(args.sandwiches, infer_schema_length=10_000)
    events = expand_victims(sandwiches)
    expanded_events = events.height
    private_victims = pl.read_csv(args.private_victims)
    events = restrict_to_private_victims(events, private_victims)
    require_ethereum_mainnet(args.rpc_url, args.batch_size, args.workers)
    events = attach_receipt_positions(
        events, args.rpc_url, args.batch_size, args.workers
    )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    events.write_parquet(args.output, compression="zstd", statistics=True)
    report = {
        "source": {
            "file": args.sandwiches.name,
            "sha256": file_sha256(args.sandwiches),
            "rows": sandwiches.height,
        },
        "victim_selection": "victims listed as private",
        "private_victims_source": {
            "file": args.private_victims.name,
            "sha256": file_sha256(args.private_victims),
            "rows": private_victims.height,
        },
        "expanded_victim_events": expanded_events,
        "chain_id": 1,
        "victim_events": events.height,
        "receipt_validation": (
            "successful front, victim, and back receipts; reported front/back "
            "blocks match; victim transaction position lies strictly between legs"
        ),
        "output": args.output.name,
    }
    args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(
        f"Wrote {events.height:,} victim events ({report['victim_selection']}; "
        f"{expanded_events:,} expanded) from "
        f"{sandwiches.height:,} sandwiches"
    )


if __name__ == "__main__":
    main()
