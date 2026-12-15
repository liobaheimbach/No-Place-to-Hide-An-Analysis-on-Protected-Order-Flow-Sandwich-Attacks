"""Fetch Xatu-identified noncanonical execution blocks from Dora/Jina."""

from __future__ import annotations

import json
import http.client
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import polars as pl

from pipeline_common import (
    STAGE1_OUTPUT_NAMES,
    final_failure_status,
    sha256_file,
    validate_body,
    validate_inventory,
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
TRANSACTIONS = DATA / "reorged_block_transactions.parquet"
MANIFEST = DATA / "pipeline_manifest.json"

STAGE1_OUTPUTS = tuple(HERE / name for name in STAGE1_OUTPUT_NAMES)

DORA = "https://light-mainnet.beaconcha.in"
JINA = "https://r.jina.ai"
TIMEOUT_SECONDS = 60
DORA_DELAY_SECONDS = 1.0
JINA_DELAY_SECONDS = 3.2
JINA_RETRIES = 3

USER_AGENT = "academic-reorged-block-collector/1.0"


def request_json(url: str) -> Any:
    request = urllib.request.Request(
        url, headers={"Accept": "application/json", "User-Agent": USER_AGENT}
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        return json.loads(response.read())


def fetch_dora(block_root: str) -> tuple[Any | None, str, str, int]:
    url = f"{DORA}/slot/{block_root}?download=block-body-json"
    try:
        return request_json(url), "FETCHED", "", 1
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None, "NOT_FOUND", "HTTP 404", 1
        return None, "HTTP_ERROR", f"HTTP {error.code}", 1
    except (json.JSONDecodeError, UnicodeError) as error:
        return None, "MALFORMED_RESPONSE", str(error), 1
    except (
        urllib.error.URLError,
        TimeoutError,
        OSError,
        http.client.HTTPException,
    ) as error:
        return None, "TRANSPORT_ERROR", f"{type(error).__name__}: {error}", 1


def fetch_jina(block_root: str) -> tuple[Any | None, str, str, int]:
    target = f"{DORA}/slot/{block_root}?download=block-body-json"
    url = f"{JINA}/{target}"
    history: list[str] = []
    final_status = "NOT_FOUND"
    for attempt in range(JINA_RETRIES):
        if attempt:
            time.sleep(JINA_DELAY_SECONDS)
        try:
            envelope = request_json(url)
            if not isinstance(envelope, dict):
                final_status = "MALFORMED_RESPONSE"
                history.append(f"attempt {attempt + 1}: invalid Jina envelope")
                continue
            if envelope.get("code") != 200:
                final_status = "HTTP_ERROR"
                history.append(
                    f"attempt {attempt + 1}: Jina code {envelope.get('code')}; "
                    f"{envelope.get('message', '')}"
                )
                continue
            data = envelope.get("data")
            if not isinstance(data, dict):
                final_status = "MALFORMED_RESPONSE"
                history.append(f"attempt {attempt + 1}: Jina data is absent")
                continue
            content = data.get("content")
            if data.get("httpStatus") == 404 or str(content).strip().lower() == "block not found":
                return None, "NOT_FOUND", f"attempt {attempt + 1}: target not found", attempt + 1
            if data.get("httpStatus") != 200 or data.get("warning"):
                final_status = "HTTP_ERROR"
                history.append(
                    f"attempt {attempt + 1}: target HTTP {data.get('httpStatus')}; "
                    f"{data.get('warning', '')}"
                )
                continue
            if not isinstance(content, str):
                final_status = "MALFORMED_RESPONSE"
                history.append(f"attempt {attempt + 1}: content is not JSON text")
                continue
            try:
                return json.loads(content), "FETCHED", "", attempt + 1
            except json.JSONDecodeError as error:
                final_status = "MALFORMED_RESPONSE"
                history.append(f"attempt {attempt + 1}: {error}")
        except urllib.error.HTTPError as error:
            final_status = "HTTP_ERROR"
            history.append(f"attempt {attempt + 1}: HTTP {error.code}")
        except (json.JSONDecodeError, UnicodeError) as error:
            final_status = "MALFORMED_RESPONSE"
            history.append(f"attempt {attempt + 1}: {error}")
        except (
            urllib.error.URLError,
            TimeoutError,
            OSError,
            http.client.HTTPException,
        ) as error:
            final_status = "TRANSPORT_ERROR"
            history.append(f"attempt {attempt + 1}: {type(error).__name__}: {error}")
    return None, final_status, "; ".join(history), JINA_RETRIES


def save_body(path: Path, source: str, target: dict[str, Any], body: dict) -> None:
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(
        json.dumps(
            {"source": source, "block_root": target["block_root"], "body": body},
            separators=(",", ":"),
        )
    )
    temporary.replace(path)


STATUS_SCHEMA = {
    "block_root": pl.String,
    "execution_block_hash": pl.String,
    "status": pl.String,
    "source": pl.String,
    "body_file": pl.String,
    "body_sha256": pl.String,
    "actual_transaction_count": pl.UInt64,
    "cache_status": pl.String,
    "cache_error": pl.String,
    "dora_status": pl.String,
    "dora_attempts": pl.UInt32,
    "dora_error": pl.String,
    "jina_status": pl.String,
    "jina_attempts": pl.UInt32,
    "jina_error": pl.String,
    "error": pl.String,
    "branch_complete": pl.Boolean,
    "payload_disposition": pl.String,
}


def write_statuses(statuses: list[dict[str, Any]]) -> None:
    frame = pl.DataFrame(statuses, schema=STATUS_SCHEMA).sort(
        ["execution_block_hash"]
    )
    write_parquet_atomic(frame, STATUS)


def checkpoint(statuses: list[dict[str, Any]], position: int, total: int) -> None:
    if position % 100 != 0 and position != total:
        return
    write_statuses(statuses)
    recovered = sum(row["status"] in ("CACHED", "FETCHED") for row in statuses)
    print(f"{position:,}/{total:,}: {recovered:,} bodies available")


def invalidate_previous_status() -> None:
    """Remove derived outputs that cannot describe the new fetch run."""
    STATUS.unlink(missing_ok=True)
    STATUS.with_suffix(STATUS.suffix + ".tmp").unlink(missing_ok=True)
    TRANSACTIONS.unlink(missing_ok=True)
    TRANSACTIONS.with_suffix(TRANSACTIONS.suffix + ".tmp").unlink(missing_ok=True)


def start_fetch_manifest(inventory_sha256: str, inventory_rows: int) -> dict[str, Any]:
    missing = [path for path in STAGE1_OUTPUTS if not path.is_file()]
    if missing:
        raise ValueError(f"Stage 1 outputs are missing: {missing}")
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "state": "fetch_in_progress",
        "inventory_sha256": inventory_sha256,
        "inventory_rows": inventory_rows,
        "stage1_files": {
            str(path.relative_to(HERE)): sha256_file(path)
            for path in STAGE1_OUTPUTS
        },
    }
    write_json_atomic(manifest, MANIFEST)
    return manifest


def main() -> None:
    if not IDENTITIES.exists():
        raise SystemExit(f"run 01_get_xatu_reorged_blocks.py first: {IDENTITIES} is missing")
    BODIES.mkdir(parents=True, exist_ok=True)
    targets = pl.read_parquet(IDENTITIES).sort(
        ["execution_block_number", "execution_block_hash"]
    )
    inventory_sha256 = validate_inventory(targets, INVENTORY_SHA256)
    manifest = start_fetch_manifest(inventory_sha256, targets.height)
    invalidate_previous_status()
    statuses: list[dict[str, Any]] = []
    last_dora_request = 0.0
    last_jina_request = 0.0

    for position, target in enumerate(targets.iter_rows(named=True), start=1):
        path = BODIES / f"{target['execution_block_hash']}.json"
        cache_status = "NOT_FOUND"
        cache_error = ""
        if path.exists():
            try:
                cached = json.loads(path.read_text())
                transactions = validate_wrapper(cached, target)
                statuses.append(
                    {
                        "block_root": target["block_root"],
                        "execution_block_hash": target["execution_block_hash"],
                        "status": "CACHED",
                        "source": str(cached.get("source") or ""),
                        "body_file": str(path.relative_to(HERE)),
                        "body_sha256": sha256_file(path),
                        "actual_transaction_count": len(transactions),
                        "cache_status": "VALID",
                        "cache_error": "",
                        "dora_status": "NOT_ATTEMPTED",
                        "dora_attempts": 0,
                        "dora_error": "",
                        "jina_status": "NOT_ATTEMPTED",
                        "jina_attempts": 0,
                        "jina_error": "",
                        "error": "",
                        "branch_complete": target["branch_complete"],
                        "payload_disposition": target["payload_disposition"],
                    }
                )
                checkpoint(statuses, position, targets.height)
                continue
            except (TypeError, ValueError, json.JSONDecodeError) as cache_exception:
                cache_status = "INVALID"
                cache_error = str(cache_exception)
                path.unlink(missing_ok=True)

        wait = DORA_DELAY_SECONDS - (time.monotonic() - last_dora_request)
        if wait > 0:
            time.sleep(wait)
        last_dora_request = time.monotonic()
        body, dora_status, dora_error, dora_attempts = fetch_dora(
            target["block_root"]
        )
        source = ""
        if body is not None:
            try:
                validate_body(body, target)
            except (TypeError, ValueError) as validation_error:
                body = None
                dora_status = "VALIDATION_FAILED"
                dora_error = str(validation_error)
            else:
                source = "dora"

        jina_status = "NOT_ATTEMPTED"
        jina_error = ""
        jina_attempts = 0
        if body is None:
            wait = JINA_DELAY_SECONDS - (time.monotonic() - last_jina_request)
            if wait > 0:
                time.sleep(wait)
            last_jina_request = time.monotonic()
            body, jina_status, jina_error, jina_attempts = fetch_jina(
                target["block_root"]
            )
            last_jina_request = time.monotonic()
            if body is not None:
                try:
                    validate_body(body, target)
                except (TypeError, ValueError) as validation_error:
                    body = None
                    jina_status = "VALIDATION_FAILED"
                    jina_error = str(validation_error)
                else:
                    source = "jina_dora"

        status = final_failure_status(dora_status, jina_status)
        actual_count = None
        body_file = ""
        body_sha256 = ""
        if body is not None:
            transactions = validate_body(body, target)
            save_body(path, source, target, body)
            status = "FETCHED"
            actual_count = len(transactions)
            body_file = str(path.relative_to(HERE))
            body_sha256 = sha256_file(path)

        errors = []
        if cache_error:
            errors.append(f"cache: {cache_error}")
        if dora_error:
            errors.append(f"Dora: {dora_error}")
        if jina_error:
            errors.append(f"Jina: {jina_error}")
        error = "; ".join(errors) if status != "FETCHED" else ""

        statuses.append(
            {
                "block_root": target["block_root"],
                "execution_block_hash": target["execution_block_hash"],
                "status": status,
                "source": source,
                "body_file": body_file,
                "body_sha256": body_sha256,
                "actual_transaction_count": actual_count,
                "cache_status": cache_status,
                "cache_error": cache_error,
                "dora_status": dora_status,
                "dora_attempts": dora_attempts,
                "dora_error": dora_error,
                "jina_status": jina_status,
                "jina_attempts": jina_attempts,
                "jina_error": jina_error,
                "error": error,
                "branch_complete": target["branch_complete"],
                "payload_disposition": target["payload_disposition"],
            }
        )
        checkpoint(statuses, position, targets.height)

    result = pl.DataFrame(statuses, schema=STATUS_SCHEMA)
    write_parquet_atomic(result, STATUS)
    recovered = result.filter(pl.col("status").is_in(["CACHED", "FETCHED"])).height
    manifest.update(
        {
            "state": "fetch_complete",
            "fetch_status_file": str(STATUS.relative_to(HERE)),
            "fetch_status_sha256": sha256_file(STATUS),
            "fetch_status_rows": result.height,
            "bodies_available": recovered,
            "bodies_unavailable": result.height - recovered,
        }
    )
    write_json_atomic(manifest, MANIFEST)
    print(f"wrote {recovered:,}/{result.height:,} validated bodies and {STATUS}")


if __name__ == "__main__":
    main()
