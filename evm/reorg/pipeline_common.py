"""Small shared validation and atomic-output helpers for the three stages."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import polars as pl


HASH_RE = re.compile(r"^0x[0-9a-f]{64}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
# Slot range in which Xatu's public block metadata can report transaction_count = 0;
# a zero count there is not compared with the fetched body.
XATU_ZERO_GAP_START_SLOT = 8_626_176
XATU_ZERO_GAP_END_SLOT = 10_093_531

PAYLOAD_DISPOSITIONS = {
    "DISTINCT_STALE_EXECUTION_PAYLOAD",
    "CANONICAL_PAYLOAD_REUSE",
    "CANONICAL_COMPARISON_UNAVAILABLE",
}
BEACON_DISPOSITIONS = {
    "NONCANONICAL_BY_DISTINCT_EXECUTION_PAYLOAD",
    "NONCANONICAL_BY_CANONICAL_HEADER_COMPARISON",
    "BEACON_CANONICALITY_UNAVAILABLE",
}
BRANCH_STATUSES = {
    "reconstructed_to_final_canonical",
    "cycle_detected",
    "walk_limit_reached",
    "parent_metadata_not_retained",
    "parent_root_missing",
}
BODY_SOURCES = {"dora", "jina_dora"}
FETCH_SUCCESS_STATUSES = {"CACHED", "FETCHED"}
FETCH_FAILURE_STATUSES = {
    "NOT_FOUND",
    "HTTP_ERROR",
    "TRANSPORT_ERROR",
    "MALFORMED_RESPONSE",
    "VALIDATION_FAILED",
}
FETCH_STEP_STATUSES = FETCH_FAILURE_STATUSES | {"FETCHED", "NOT_ATTEMPTED"}
CACHE_STATUSES = {"NOT_FOUND", "VALID", "INVALID"}

STATUS_COLUMNS = {
    "block_root",
    "execution_block_hash",
    "status",
    "source",
    "body_file",
    "body_sha256",
    "actual_transaction_count",
    "cache_status",
    "cache_error",
    "dora_status",
    "dora_attempts",
    "dora_error",
    "jina_status",
    "jina_attempts",
    "jina_error",
    "error",
    "branch_complete",
    "payload_disposition",
}

STAGE1_OUTPUT_NAMES = (
    "data/xatu_reorg_events.parquet",
    "data/xatu_target_roots.parquet",
    "data/xatu_wanted_slots.parquet",
    "data/xatu_block_metadata.parquet",
    "data/xatu_canonical_blocks.parquet",
    "data/canonical_execution_hashes.parquet",
    "data/canonical_beacon_roots.parquet",
    "data/reorged_blocks.parquet",
    "data/reorged_block_links.parquet",
    "data/reorg_cluster_outcomes.parquet",
    "data/excluded_final_canonical_blocks.parquet",
    "data/reorged_blocks.sha256",
)


def final_failure_status(dora_status: str, jina_status: str) -> str:
    observed = {dora_status, jina_status}
    for status in (
        "VALIDATION_FAILED",
        "MALFORMED_RESPONSE",
        "TRANSPORT_ERROR",
        "HTTP_ERROR",
    ):
        if status in observed:
            return status
    return "NOT_FOUND"

INVENTORY_COLUMNS = [
    "block_root",
    "slot",
    "beacon_parent_root",
    "execution_block_hash",
    "execution_block_number",
    "execution_parent_hash",
    "transaction_count",
    "branch_complete",
    "branch_statuses",
    "common_ancestor_roots",
    "minimum_branch_distance",
    "reorg_cluster_count",
    "canonical_beacon_root",
    "canonical_beacon_source",
    "beacon_disposition",
    "canonical_execution_block_hash",
    "canonical_execution_source",
    "payload_disposition",
]


def quantity(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"invalid {field}")
    if isinstance(value, int):
        result = value
    elif isinstance(value, str):
        result = int(value, 16 if value.startswith("0x") else 10)
    else:
        raise ValueError(f"invalid {field}")
    if result < 0:
        raise ValueError(f"negative {field}")
    return result


def require_hash(value: Any, field: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"missing {field}")
    normalized = value.lower()
    if value != normalized or not HASH_RE.fullmatch(normalized):
        raise ValueError(f"invalid {field}")
    return normalized


def validate_target(target: dict[str, Any]) -> None:
    block_root = require_hash(target.get("block_root"), "beacon block root")
    require_hash(target.get("beacon_parent_root"), "beacon parent root")
    execution_hash = require_hash(
        target.get("execution_block_hash"), "execution block hash"
    )
    require_hash(target.get("execution_parent_hash"), "execution parent hash")
    quantity(target.get("slot"), "slot")
    quantity(target.get("execution_block_number"), "execution block number")
    count = target.get("transaction_count")
    if count is not None:
        quantity(count, "transaction count")

    if not isinstance(target.get("branch_complete"), bool):
        raise ValueError(f"invalid branch_complete for {block_root}")
    if quantity(target.get("minimum_branch_distance"), "branch distance") < 0:
        raise ValueError("invalid branch distance")
    if quantity(target.get("reorg_cluster_count"), "reorg cluster count") < 1:
        raise ValueError("invalid reorg cluster count")

    try:
        statuses = json.loads(target.get("branch_statuses", ""))
        ancestors = json.loads(target.get("common_ancestor_roots", ""))
    except (TypeError, json.JSONDecodeError) as error:
        raise ValueError("invalid branch provenance JSON") from error
    if not isinstance(statuses, list) or not statuses or not all(
        isinstance(status, str) and status for status in statuses
    ):
        raise ValueError("invalid branch statuses")
    if not set(statuses).issubset(BRANCH_STATUSES):
        raise ValueError("unknown branch status")
    if not isinstance(ancestors, list):
        raise ValueError("invalid common ancestor roots")
    for ancestor in ancestors:
        require_hash(ancestor, "common ancestor root")
    reconstructed = "reconstructed_to_final_canonical" in statuses
    if not (target["branch_complete"] == bool(ancestors) == reconstructed):
        raise ValueError("branch completeness, statuses, and ancestors disagree")

    disposition = target.get("payload_disposition")
    if disposition not in PAYLOAD_DISPOSITIONS:
        raise ValueError("invalid payload disposition")
    canonical_hash = target.get("canonical_execution_block_hash")
    canonical_source = target.get("canonical_execution_source")
    beacon_disposition = target.get("beacon_disposition")
    if beacon_disposition not in BEACON_DISPOSITIONS:
        raise ValueError("invalid beacon disposition")
    canonical_beacon_root = target.get("canonical_beacon_root")
    canonical_beacon_source = target.get("canonical_beacon_source")
    expected_beacon_disposition = {
        "DISTINCT_STALE_EXECUTION_PAYLOAD": "NONCANONICAL_BY_DISTINCT_EXECUTION_PAYLOAD",
        "CANONICAL_PAYLOAD_REUSE": "NONCANONICAL_BY_CANONICAL_HEADER_COMPARISON",
        "CANONICAL_COMPARISON_UNAVAILABLE": "BEACON_CANONICALITY_UNAVAILABLE",
    }[disposition]
    if beacon_disposition != expected_beacon_disposition:
        raise ValueError("payload and beacon dispositions disagree")

    if disposition == "CANONICAL_COMPARISON_UNAVAILABLE":
        if canonical_hash not in (None, ""):
            raise ValueError("unavailable canonical comparison has a block hash")
        if canonical_source not in (None, ""):
            raise ValueError("unavailable canonical comparison has a source")
        if canonical_beacon_root not in (None, ""):
            raise ValueError("unavailable canonical comparison has a beacon root")
        if canonical_beacon_source not in (None, ""):
            raise ValueError("unavailable canonical comparison has a beacon source")
    else:
        canonical_hash = require_hash(canonical_hash, "canonical execution block hash")
        if not isinstance(canonical_source, str) or not canonical_source:
            raise ValueError("canonical execution source is missing")
        if (canonical_hash == execution_hash) != (
            disposition == "CANONICAL_PAYLOAD_REUSE"
        ):
            raise ValueError("payload disposition disagrees with execution hashes")

    if beacon_disposition == "NONCANONICAL_BY_DISTINCT_EXECUTION_PAYLOAD":
        if disposition != "DISTINCT_STALE_EXECUTION_PAYLOAD":
            raise ValueError("beacon disposition requires a distinct execution payload")
        if canonical_beacon_root not in (None, "") or canonical_beacon_source not in (
            None,
            "",
        ):
            raise ValueError("distinct-payload proof unexpectedly has a beacon header")
    elif beacon_disposition == "NONCANONICAL_BY_CANONICAL_HEADER_COMPARISON":
        compared_root = require_hash(canonical_beacon_root, "canonical beacon root")
        if compared_root == block_root:
            raise ValueError("canonical beacon root was not excluded")
        if disposition != "CANONICAL_PAYLOAD_REUSE":
            raise ValueError("beacon-header comparison requires payload reuse")
        if not isinstance(canonical_beacon_source, str) or not canonical_beacon_source:
            raise ValueError("canonical beacon source is missing")


def validate_body(body: Any, target: dict[str, Any]) -> list[dict[str, Any]]:
    if not isinstance(body, dict):
        raise ValueError("body is not a JSON object")
    expected_hash = target["execution_block_hash"]
    if str(body.get("hash", "")).lower() != expected_hash:
        raise ValueError("execution block hash mismatch")
    if quantity(body.get("number"), "block number") != target["execution_block_number"]:
        raise ValueError("execution block number mismatch")
    if str(body.get("parentHash", "")).lower() != target["execution_parent_hash"]:
        raise ValueError("execution parent hash mismatch")
    quantity(body.get("timestamp"), "timestamp")

    transactions = body.get("transactions")
    if not isinstance(transactions, list):
        raise ValueError("transactions are absent")
    expected_count = target["transaction_count"]
    in_zero_gap = (
        XATU_ZERO_GAP_START_SLOT
        <= target["slot"]
        < XATU_ZERO_GAP_END_SLOT
    )
    if expected_count is not None and not (expected_count == 0 and in_zero_gap):
        if len(transactions) != expected_count:
            raise ValueError("transaction count mismatch")

    seen: set[str] = set()
    for index, transaction in enumerate(transactions):
        if not isinstance(transaction, dict):
            raise ValueError("transaction is not an object")
        transaction_hash = str(transaction.get("hash", "")).lower()
        if not HASH_RE.fullmatch(transaction_hash) or transaction_hash in seen:
            raise ValueError("invalid or duplicate transaction hash")
        seen.add(transaction_hash)
        if str(transaction.get("blockHash", "")).lower() != expected_hash:
            raise ValueError("transaction block hash mismatch")
        if quantity(
            transaction.get("blockNumber"), "transaction block number"
        ) != target["execution_block_number"]:
            raise ValueError("transaction block number mismatch")
        if quantity(transaction.get("transactionIndex"), "transaction index") != index:
            raise ValueError("transaction index mismatch")
    return transactions


def validate_wrapper(wrapper: Any, target: dict[str, Any]) -> list[dict[str, Any]]:
    if not isinstance(wrapper, dict):
        raise ValueError("cached wrapper is not a JSON object")
    if wrapper.get("source") not in BODY_SOURCES:
        raise ValueError("unknown cached body source")
    if str(wrapper.get("block_root", "")).lower() != target["block_root"]:
        raise ValueError("cached beacon root mismatch")
    return validate_body(wrapper.get("body"), target)


def validate_status_table(
    statuses: pl.DataFrame, inventory: pl.DataFrame
) -> dict[str, dict[str, Any]]:
    """Validate the compact fetch ledger before Stage 3 trusts it."""
    missing = sorted(STATUS_COLUMNS - set(statuses.columns))
    if missing:
        raise ValueError(f"fetch status is missing columns: {missing}")
    if statuses.get_column("execution_block_hash").n_unique() != statuses.height:
        raise ValueError("duplicate execution hashes in fetch status")

    targets = {
        row["execution_block_hash"]: row for row in inventory.iter_rows(named=True)
    }
    if set(statuses.get_column("execution_block_hash")) != set(targets):
        raise ValueError("fetch status does not cover the complete inventory; rerun stage 2")

    result: dict[str, dict[str, Any]] = {}
    allowed_primary = FETCH_SUCCESS_STATUSES | FETCH_FAILURE_STATUSES
    for status in statuses.iter_rows(named=True):
        execution_hash = require_hash(
            status.get("execution_block_hash"), "status execution block hash"
        )
        target = targets[execution_hash]
        if status.get("block_root") != target["block_root"]:
            raise ValueError("fetch status beacon root disagrees with inventory")
        if status.get("branch_complete") != target["branch_complete"]:
            raise ValueError("fetch status branch completeness disagrees with inventory")
        if status.get("payload_disposition") != target["payload_disposition"]:
            raise ValueError("fetch status payload disposition disagrees with inventory")

        primary = status.get("status")
        if primary not in allowed_primary:
            raise ValueError("unknown primary fetch status")
        if status.get("cache_status") not in CACHE_STATUSES:
            raise ValueError("unknown cache status")
        if status.get("dora_status") not in FETCH_STEP_STATUSES:
            raise ValueError("unknown Dora status")
        if status.get("jina_status") not in FETCH_STEP_STATUSES:
            raise ValueError("unknown Jina status")
        dora_status = status.get("dora_status")
        jina_status = status.get("jina_status")
        dora_attempts = quantity(status.get("dora_attempts"), "Dora attempts")
        jina_attempts = quantity(status.get("jina_attempts"), "Jina attempts")
        if (dora_status == "NOT_ATTEMPTED") != (dora_attempts == 0):
            raise ValueError("Dora status and attempt count disagree")
        if (jina_status == "NOT_ATTEMPTED") != (jina_attempts == 0):
            raise ValueError("Jina status and attempt count disagree")

        source = status.get("source")
        body_file = status.get("body_file")
        body_sha256 = status.get("body_sha256")
        actual_count = status.get("actual_transaction_count")
        if primary in FETCH_SUCCESS_STATUSES:
            if source not in BODY_SOURCES:
                raise ValueError("unknown successful body source")
            if not isinstance(body_file, str):
                raise ValueError("successful fetch has no body path")
            recorded_path = Path(body_file)
            expected_path = Path("data") / "bodies" / f"{execution_hash}.json"
            if recorded_path != expected_path:
                raise ValueError("invalid fetch-status body path")
            if not isinstance(body_sha256, str) or not SHA256_RE.fullmatch(body_sha256):
                raise ValueError("invalid body checksum in fetch status")
            quantity(actual_count, "actual transaction count")
            if status.get("error") not in (None, ""):
                raise ValueError("successful fetch unexpectedly has an error")
        else:
            if source not in (None, ""):
                raise ValueError("failed fetch unexpectedly has a source")
            if body_file not in (None, "") or body_sha256 not in (None, ""):
                raise ValueError("failed fetch unexpectedly has a body file")
            if actual_count is not None:
                raise ValueError("failed fetch unexpectedly has a transaction count")

        cache_status = status.get("cache_status")
        if (primary == "CACHED") != (cache_status == "VALID"):
            raise ValueError("primary and cache statuses disagree")
        if primary == "CACHED":
            if dora_status != "NOT_ATTEMPTED" or jina_status != "NOT_ATTEMPTED":
                raise ValueError("cached body unexpectedly has provider attempts")
        elif primary == "FETCHED":
            if source == "dora":
                if dora_status != "FETCHED" or jina_status != "NOT_ATTEMPTED":
                    raise ValueError("Dora source and provider statuses disagree")
            elif jina_status != "FETCHED" or dora_status in {
                "FETCHED",
                "NOT_ATTEMPTED",
            }:
                raise ValueError("Jina source and provider statuses disagree")
        else:
            if "FETCHED" in {dora_status, jina_status}:
                raise ValueError("failed fetch has a successful provider status")
            if "NOT_ATTEMPTED" in {dora_status, jina_status}:
                raise ValueError("failed fetch did not try both providers")
            if primary != final_failure_status(dora_status, jina_status):
                raise ValueError("primary and provider failure statuses disagree")
        result[execution_hash] = status
    return result


def inventory_digest(frame: pl.DataFrame) -> str:
    missing = sorted(set(INVENTORY_COLUMNS) - set(frame.columns))
    if missing:
        raise ValueError(f"inventory is missing columns: {missing}")
    digest = hashlib.sha256()
    for row in frame.select(INVENTORY_COLUMNS).sort("block_root").iter_rows(named=True):
        digest.update(
            json.dumps(row, sort_keys=True, separators=(",", ":")).encode("utf-8")
        )
        digest.update(b"\n")
    return digest.hexdigest()


def validate_inventory(frame: pl.DataFrame, digest_path: Path | None = None) -> str:
    if frame.height == 0:
        raise ValueError("inventory is empty")
    if frame.get_column("block_root").n_unique() != frame.height:
        raise ValueError("duplicate beacon roots in inventory")
    if frame.get_column("execution_block_hash").n_unique() != frame.height:
        raise ValueError("duplicate execution hashes in inventory")
    for target in frame.iter_rows(named=True):
        validate_target(target)
    digest = inventory_digest(frame)
    if digest_path is not None:
        if not digest_path.is_file():
            raise ValueError(f"inventory checksum is missing: {digest_path}")
        checksum_parts = digest_path.read_text().strip().split()
        if not checksum_parts:
            raise ValueError("inventory checksum file is empty")
        recorded = checksum_parts[0]
        if recorded != digest:
            raise ValueError("inventory checksum mismatch; rerun stage 1")
    return digest


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_parquet_atomic(frame: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.unlink(missing_ok=True)
    frame.write_parquet(temporary, compression="zstd")
    temporary.replace(path)


def write_text_atomic(text: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.unlink(missing_ok=True)
    temporary.write_text(text)
    temporary.replace(path)


def write_json_atomic(value: dict[str, Any], path: Path) -> None:
    write_text_atomic(
        json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n", path
    )
