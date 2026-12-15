"""Small keyed JSON-RPC batch client used by this analysis."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

import requests
from tqdm import tqdm


_thread_local = threading.local()


def _session() -> requests.Session:
    if not hasattr(_thread_local, "session"):
        _thread_local.session = requests.Session()
    return _thread_local.session


def _post_once(rpc_url: str, payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    response = _session().post(
        rpc_url,
        json=payload,
        timeout=(10, 120),
    )
    response.raise_for_status()
    decoded = response.json()
    if isinstance(decoded, dict):
        decoded = [decoded]
    if not isinstance(decoded, list):
        raise ValueError("RPC response is not a JSON object or list")
    return decoded


def _post_batch(
    rpc_url: str,
    payload: list[dict[str, Any]],
    max_retries: int = 4,
) -> list[dict[str, Any]]:
    for attempt in range(max_retries - 1):
        try:
            return _post_once(rpc_url, payload)
        except (requests.RequestException, ValueError):
            time.sleep(2**attempt)
    return _post_once(rpc_url, payload)


def run_rpc_calls(
    rpc_url: str,
    calls: list[dict[str, Any]],
    batch_size: int,
    workers: int,
    description: str,
) -> dict[tuple[Any, ...], dict[str, Any]]:
    """Run keyed JSON-RPC calls and reject missing or duplicate results."""
    indexed: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    for rpc_id, call in enumerate(calls):
        key = call["key"]
        if key in seen:
            raise ValueError(f"duplicate RPC key: {key}")
        seen.add(key)
        indexed.append(
            {
                "key": key,
                "request": {
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "method": call["method"],
                    "params": call["params"],
                },
            }
        )

    batches = [
        indexed[start : start + batch_size]
        for start in range(0, len(indexed), batch_size)
    ]
    results: dict[tuple[Any, ...], dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                _post_batch,
                rpc_url,
                [item["request"] for item in batch],
            ): batch
            for batch in batches
        }
        for future in tqdm(
            as_completed(futures),
            total=len(futures),
            desc=description,
            unit="batch",
        ):
            batch = futures[future]
            response = future.result()
            by_id = {
                item.get("id"): item
                for item in response
                if isinstance(item, dict) and item.get("id") is not None
            }
            expected = {item["request"]["id"] for item in batch}
            missing = expected - by_id.keys()
            if missing:
                raise RuntimeError(
                    f"RPC omitted {len(missing)} response(s) in one batch"
                )
            for item in batch:
                results[item["key"]] = by_id[item["request"]["id"]]
    return results
