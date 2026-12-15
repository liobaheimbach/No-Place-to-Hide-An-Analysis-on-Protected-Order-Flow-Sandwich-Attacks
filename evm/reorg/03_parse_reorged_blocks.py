"""Parse fetched block bodies into one row per transaction inclusion."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

import polars as pl

from pipeline_common import (
    SHA256_RE,
    STAGE1_OUTPUT_NAMES,
    quantity,
    sha256_file,
    validate_inventory,
    validate_status_table,
    validate_wrapper,
    write_json_atomic,
    write_parquet_atomic,
)


HERE = Path(__file__).resolve().parent
DATA = HERE / "data"
IDENTITIES = DATA / "reorged_blocks.parquet"
INVENTORY_SHA256 = DATA / "reorged_blocks.sha256"
BODIES = DATA / "bodies"
STATUS = DATA / "fetch_status.parquet"
OUTPUT = DATA / "reorged_block_transactions.parquet"
MANIFEST = DATA / "pipeline_manifest.json"
CHUNK_ROWS = 100_000

OUTPUT_SCHEMA = {
    "block_root": pl.String,
    "slot": pl.UInt64,
    "execution_block_hash": pl.String,
    "execution_block_number": pl.UInt64,
    "execution_parent_hash": pl.String,
    "block_timestamp": pl.UInt64,
    "transaction_index": pl.UInt32,
    "transaction_hash": pl.String,
    "source": pl.String,
    "branch_complete": pl.Boolean,
    "branch_statuses": pl.String,
    "common_ancestor_roots": pl.String,
    "canonical_beacon_root": pl.String,
    "canonical_beacon_source": pl.String,
    "beacon_disposition": pl.String,
    "canonical_execution_block_hash": pl.String,
    "canonical_execution_source": pl.String,
    "payload_disposition": pl.String,
    "body_sha256": pl.String,
}


def load_fetch_manifest(
    inventory_sha256: str, inventory_rows: int, statuses: pl.DataFrame
) -> dict[str, Any]:
    if not MANIFEST.is_file():
        raise ValueError("pipeline manifest is missing; rerun Stage 2")
    try:
        manifest = json.loads(MANIFEST.read_text())
    except (json.JSONDecodeError, OSError) as error:
        raise ValueError("pipeline manifest is unreadable") from error
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        raise ValueError("unsupported pipeline manifest")
    if manifest.get("state") not in {"fetch_complete", "parse_in_progress", "complete"}:
        raise ValueError("Stage 2 did not complete")
    if (
        manifest.get("inventory_sha256") != inventory_sha256
        or manifest.get("inventory_rows") != inventory_rows
    ):
        raise ValueError("pipeline manifest does not match the inventory")
    if (
        manifest.get("fetch_status_file") != str(STATUS.relative_to(HERE))
        or manifest.get("fetch_status_sha256") != sha256_file(STATUS)
        or manifest.get("fetch_status_rows") != statuses.height
    ):
        raise ValueError("pipeline manifest does not match the fetch status")
    recovered = statuses.filter(pl.col("status").is_in(["CACHED", "FETCHED"])).height
    if (
        manifest.get("bodies_available") != recovered
        or manifest.get("bodies_unavailable") != statuses.height - recovered
    ):
        raise ValueError("pipeline manifest body counts do not match the fetch status")
    stage1_files = manifest.get("stage1_files")
    if not isinstance(stage1_files, dict) or set(stage1_files) != set(
        STAGE1_OUTPUT_NAMES
    ):
        raise ValueError("pipeline manifest is missing Stage 1 checksums")
    for name, recorded_sha256 in stage1_files.items():
        if not isinstance(recorded_sha256, str) or not SHA256_RE.fullmatch(
            recorded_sha256
        ):
            raise ValueError(f"invalid Stage 1 output checksum: {name}")
    return manifest


def flush_rows(rows: list[tuple[Any, ...]], directory: Path, index: int) -> Path:
    path = directory / f"part-{index:06d}.parquet"
    pl.DataFrame(rows, schema=OUTPUT_SCHEMA, orient="row").write_parquet(
        path, compression="zstd"
    )
    rows.clear()
    return path


def publish_parts(parts: list[Path]) -> None:
    if not parts:
        write_parquet_atomic(pl.DataFrame(schema=OUTPUT_SCHEMA), OUTPUT)
        return
    temporary = OUTPUT.with_suffix(OUTPUT.suffix + ".tmp")
    temporary.unlink(missing_ok=True)
    pl.scan_parquet(
        [str(path) for path in parts],
        glob=False,
        cache=False,
        parallel="none",
    ).sink_parquet(temporary, compression="zstd", maintain_order=True)
    temporary.replace(OUTPUT)


def main() -> None:
    if not IDENTITIES.exists():
        raise SystemExit(f"missing identity file: {IDENTITIES}")
    if not STATUS.exists():
        raise SystemExit(f"run 02_fetch_reorged_blocks.py first: {STATUS} is missing")
    identities = pl.read_parquet(IDENTITIES)
    inventory_sha256 = validate_inventory(identities, INVENTORY_SHA256)
    identities = identities.sort(["execution_block_number", "execution_block_hash"])
    statuses = pl.read_parquet(STATUS)
    status_by_hash = validate_status_table(statuses, identities)
    manifest = load_fetch_manifest(inventory_sha256, identities.height, statuses)
    for field in (
        "transaction_file",
        "transaction_sha256",
        "transaction_rows",
        "parsed_blocks",
        "unavailable_blocks",
    ):
        manifest.pop(field, None)
    manifest["state"] = "parse_in_progress"
    write_json_atomic(manifest, MANIFEST)
    OUTPUT.unlink(missing_ok=True)
    OUTPUT.with_suffix(OUTPUT.suffix + ".tmp").unlink(missing_ok=True)

    rows: list[tuple[Any, ...]] = []
    parsed_blocks = 0
    missing_blocks = 0
    transaction_rows = 0
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(
        prefix="reorg_tx_parts_", dir=OUTPUT.parent
    ) as temporary_directory:
        part_directory = Path(temporary_directory)
        parts: list[Path] = []
        for target in identities.iter_rows(named=True):
            status = status_by_hash[target["execution_block_hash"]]
            path = BODIES / f"{target['execution_block_hash']}.json"
            if status["status"] not in ("CACHED", "FETCHED"):
                if path.exists():
                    raise ValueError(
                        "a body exists but its fetch status is unsuccessful; "
                        f"rerun Stage 2: {path}"
                    )
                missing_blocks += 1
                continue
            if not path.exists():
                raise ValueError(f"fetch status references a missing body: {path}")
            if status.get("body_sha256") != sha256_file(path):
                raise ValueError(f"body checksum mismatch: {path}")
            wrapper = json.loads(path.read_text())
            try:
                transactions = validate_wrapper(wrapper, target)
            except (TypeError, ValueError) as error:
                raise ValueError(f"invalid cached body {path}: {error}") from error
            if wrapper["source"] != status["source"]:
                raise ValueError(f"body source disagrees with fetch status: {path}")
            if len(transactions) != status["actual_transaction_count"]:
                raise ValueError(f"transaction count disagrees with fetch status: {path}")
            # validate_wrapper has checked the body's parentHash against the
            # inventory and that its timestamp is a valid quantity.
            block_timestamp = quantity(wrapper["body"]["timestamp"], "timestamp")
            for index, transaction in enumerate(transactions):
                transaction_hash = str(transaction.get("hash", "")).lower()
                rows.append(
                    (
                        target["block_root"],
                        target["slot"],
                        target["execution_block_hash"],
                        target["execution_block_number"],
                        target["execution_parent_hash"],
                        block_timestamp,
                        index,
                        transaction_hash,
                        str(wrapper.get("source", "")),
                        target["branch_complete"],
                        target["branch_statuses"],
                        target["common_ancestor_roots"],
                        target["canonical_beacon_root"],
                        target["canonical_beacon_source"],
                        target["beacon_disposition"],
                        target["canonical_execution_block_hash"],
                        target["canonical_execution_source"],
                        target["payload_disposition"],
                        status["body_sha256"],
                    )
                )
            transaction_rows += len(transactions)
            parsed_blocks += 1
            if len(rows) >= CHUNK_ROWS:
                parts.append(flush_rows(rows, part_directory, len(parts)))
        if rows:
            parts.append(flush_rows(rows, part_directory, len(parts)))
        publish_parts(parts)

    manifest.update(
        {
            "state": "complete",
            "transaction_file": str(OUTPUT.relative_to(HERE)),
            "transaction_sha256": sha256_file(OUTPUT),
            "transaction_rows": transaction_rows,
            "parsed_blocks": parsed_blocks,
            "unavailable_blocks": missing_blocks,
        }
    )
    write_json_atomic(manifest, MANIFEST)
    print(
        f"wrote {transaction_rows:,} transaction inclusions from {parsed_blocks:,} blocks "
        f"to {OUTPUT}; {missing_blocks:,} bodies were unavailable"
    )


if __name__ == "__main__":
    main()
