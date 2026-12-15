#!/usr/bin/env -S uv run --script
# /// script
# requires-python = "==3.14.*"
# dependencies = [
#   "eth-abi==5.2.0",
#   "polars==1.42.1",
#   "tqdm==4.68.4",
# ]
# ///

"""Decode Cryo raw-log Parquets for event types Cryo cannot safely emit."""

from __future__ import annotations

import argparse
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl
from eth_abi import decode as abi_decode
from tqdm import tqdm


RAW_EVENT_COLUMNS = {"topic1", "topic2", "topic3", "data"}
FIXED_BYTES_RE = re.compile(r"bytes(?:[1-9]|[12][0-9]|3[0-2])$")
INT_RE = re.compile(r"(u?int)([0-9]*)$")


@dataclass(frozen=True)
class EventParam:
    abi_type: str
    name: str
    indexed: bool


def split_top_level(value: str) -> list[str]:
    parts: list[str] = []
    start = 0
    depth = 0

    for index, char in enumerate(value):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                raise ValueError("unbalanced parentheses in event signature")
        elif char == "," and depth == 0:
            parts.append(value[start:index].strip())
            start = index + 1

    if depth != 0:
        raise ValueError("unbalanced parentheses in event signature")

    tail = value[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def parse_event_signature(signature: str) -> tuple[str, list[EventParam]]:
    signature = signature.strip()
    opening = signature.find("(")
    if opening <= 0 or not signature.endswith(")"):
        raise ValueError(f"invalid event signature: {signature}")

    event_name = signature[:opening].removeprefix("event ").strip()
    body = signature[opening + 1 : -1].strip()
    params: list[EventParam] = []

    for raw_param in split_top_level(body):
        try:
            type_and_indexed, name = raw_param.rsplit(maxsplit=1)
        except ValueError as exc:
            raise ValueError(
                f"every event parameter needs a unique name: {raw_param}"
            ) from exc

        indexed = type_and_indexed.endswith(" indexed")
        abi_type = (
            type_and_indexed[: -len(" indexed")].strip()
            if indexed
            else type_and_indexed.strip()
        )
        if not abi_type or not name:
            raise ValueError(f"invalid event parameter: {raw_param}")

        params.append(EventParam(abi_type=abi_type, name=name, indexed=indexed))

    names = [param.name for param in params]
    if len(names) != len(set(names)):
        raise ValueError("event parameter names must be unique")
    if sum(param.indexed for param in params) > 3:
        raise ValueError("non-anonymous Ethereum events can have at most 3 indexed fields")

    return event_name, params


def hex_bytes(value: Any) -> bytes:
    if isinstance(value, bytes):
        return value
    if not isinstance(value, str):
        raise TypeError(f"expected a hex string, got {type(value).__name__}")

    digits = value[2:] if value.startswith("0x") else value
    if len(digits) % 2:
        digits = f"0{digits}"
    return bytes.fromhex(digits)


def is_complex_type(abi_type: str) -> bool:
    return "[" in abi_type or abi_type.startswith("(")


def indexed_value_is_hash(abi_type: str) -> bool:
    return abi_type in {"bytes", "string"} or is_complex_type(abi_type)


def integer_bits(abi_type: str) -> tuple[bool, int] | None:
    match = INT_RE.fullmatch(abi_type)
    if match is None:
        return None
    return match.group(1) == "uint", int(match.group(2) or "256")


def json_ready(value: Any) -> Any:
    if isinstance(value, bytes):
        return f"0x{value.hex()}"
    if isinstance(value, (list, tuple)):
        return [json_ready(item) for item in value]
    return value


def normalize_value(value: Any, abi_type: str) -> Any:
    if value is None:
        return None
    if is_complex_type(abi_type):
        return json.dumps(json_ready(value), separators=(",", ":"))
    if abi_type == "address":
        return str(value)
    if abi_type == "bytes" or FIXED_BYTES_RE.fullmatch(abi_type):
        return f"0x{bytes(value).hex()}"

    integer = integer_bits(abi_type)
    if integer is not None:
        _, bits = integer
        return str(value) if bits > 64 else int(value)

    if abi_type == "bool":
        return bool(value)
    if abi_type == "string":
        return str(value)
    return str(value)


def polars_dtype(param: EventParam) -> pl.DataType:
    if param.indexed and indexed_value_is_hash(param.abi_type):
        return pl.String
    if (
        param.abi_type in {"address", "bytes", "string"}
        or FIXED_BYTES_RE.fullmatch(param.abi_type)
        or is_complex_type(param.abi_type)
    ):
        return pl.String
    if param.abi_type == "bool":
        return pl.Boolean

    integer = integer_bits(param.abi_type)
    if integer is not None:
        unsigned, bits = integer
        if bits > 64:
            return pl.String
        return pl.UInt64 if unsigned else pl.Int64
    return pl.String


def decode_frame(frame: pl.DataFrame, params: list[EventParam]) -> tuple[pl.DataFrame, int]:
    indexed_params = [param for param in params if param.indexed]
    body_params = [param for param in params if not param.indexed]
    decoded_columns: dict[str, list[Any]] = {param.name: [] for param in params}
    decode_errors: list[str | None] = []
    error_count = 0

    for row in frame.iter_rows(named=True):
        decoded: dict[str, Any] = {}
        errors: list[str] = []

        for topic_number, param in enumerate(indexed_params, start=1):
            try:
                topic = row.get(f"topic{topic_number}")
                if topic is None:
                    raise ValueError(f"topic{topic_number} is missing")
                if indexed_value_is_hash(param.abi_type):
                    decoded[param.name] = (
                        topic if isinstance(topic, str) else f"0x{bytes(topic).hex()}"
                    )
                else:
                    decoded[param.name] = abi_decode(
                        [param.abi_type], hex_bytes(topic)
                    )[0]
            except Exception as exc:  # preserve the row and report the bad field
                errors.append(f"{param.name}: {exc}")

        if body_params:
            try:
                body_values = abi_decode(
                    [param.abi_type for param in body_params],
                    hex_bytes(row.get("data") or "0x"),
                )
                decoded.update(
                    {
                        param.name: value
                        for param, value in zip(body_params, body_values, strict=True)
                    }
                )
            except Exception as exc:  # preserve indexed values when body decoding fails
                errors.append(f"data: {exc}")

        for param in params:
            try:
                value = decoded.get(param.name)
                decoded_columns[param.name].append(
                    normalize_value(value, param.abi_type)
                )
            except Exception as exc:
                decoded_columns[param.name].append(None)
                errors.append(f"{param.name}: {exc}")

        if errors:
            error_count += 1
            decode_errors.append("; ".join(errors))
        else:
            decode_errors.append(None)

    output = frame.select(
        [column for column in frame.columns if column not in RAW_EVENT_COLUMNS]
    )
    output = output.with_columns(
        [
            pl.Series(
                name=f"event__{param.name}",
                values=decoded_columns[param.name],
                dtype=polars_dtype(param),
            )
            for param in params
        ]
        + [
            pl.Series(
                name="event__decode_error",
                values=decode_errors,
                dtype=pl.String,
            )
        ]
    )
    return output, error_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--event-signature", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    event_name, params = parse_event_signature(args.event_signature)
    input_dir = args.input_dir.resolve()
    output_dir = args.output_dir.resolve()
    parquet_files = sorted(input_dir.rglob("*.parquet"))

    if not parquet_files:
        raise SystemExit(f"no Parquet files found under {input_dir}")

    output_dir.mkdir(parents=True, exist_ok=True)
    files_written = 0
    files_skipped = 0
    rows_written = 0
    decode_errors = 0

    source_destinations = [
        (source, output_dir / source.relative_to(input_dir))
        for source in parquet_files
    ]

    pending_outputs: list[tuple[Path, Path]] = []

    for source, destination in tqdm(
        source_destinations, desc=f"Decoding {event_name}", unit="file"
    ):

        if destination.exists() and not args.overwrite:
            files_skipped += 1
            continue

        frame = pl.read_parquet(source)
        decoded, file_errors = decode_frame(frame, params)
        decode_errors += file_errors
        if file_errors:
            # Never publish a file containing decode errors.
            continue

        destination.parent.mkdir(parents=True, exist_ok=True)
        partial = destination.with_suffix(f"{destination.suffix}.partial")
        decoded.write_parquet(partial, compression="zstd", statistics=True)
        pending_outputs.append((partial, destination))

        rows_written += decoded.height

    if decode_errors:
        for partial, _ in pending_outputs:
            partial.unlink(missing_ok=True)
        print(
            f"{event_name}: decoded files contain {decode_errors:,} error rows; "
            "no new outputs were promoted"
        )
        raise SystemExit(1)

    # Promote only after every file decoded cleanly. A failed invocation cannot
    # leave a mixture of newly completed and errorful outputs behind.
    for partial, destination in pending_outputs:
        partial.replace(destination)
        files_written += 1

    print(
        f"{event_name}: wrote {rows_written:,} rows in {files_written:,} files; "
        f"skipped {files_skipped:,} existing files"
    )


if __name__ == "__main__":
    main()
