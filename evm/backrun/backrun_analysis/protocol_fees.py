"""Exact fee adapters for constant-product (V2-style) pools.

There is no fee getter in the Uniswap V2 pair interface: canonical V2 embeds
``997 / 1000`` directly in ``swap``.  A successful call to an arbitrary
``fee()`` selector is therefore not enough to interpret its units or even to
show that the value controls swaps.  This module accepts only the factories,
runtimes and getters listed below and raises for every other pool.

All returned fees use Uniswap V3/V4 pips: 1_000_000 means 100%.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any


FEE_DENOMINATOR = 1_000_000

# These factory deployments have a fixed fee in their published pair logic.
# Do not extend this table merely because a factory emits PairCreated or its
# pair implements getReserves(); neither fact identifies the swap invariant.
STATIC_FACTORY_FEES_PPM: dict[str, tuple[int, str]] = {
    # Uniswap/v2-core UniswapV2Pair: balanceAdjusted uses 1000 and 3.
    "0x5c69bee701ef814a2b6a3edd4b1652cb9cc5aa6f": (
        3_000,
        "uniswap_v2_fixed_30_bps",
    ),
    # SushiSwap's Ethereum V2 deployment retains the same 997/1000 invariant.
    "0xc0aee478e3658e2610c5f7a4a2e1777ce9e4f2ac": (
        3_000,
        "sushiswap_v2_fixed_30_bps",
    ),
    # PancakeSwap Exchange V2 uses the published fixed 0.25% fee.
    "0x1097053fd2ea711dad45caccc45eff7548fcb362": (
        2_500,
        "pancakeswap_v2_fixed_25_bps",
    ),
}

# SHA-256 of the full runtime bytecode returned by eth_getCode (without the
# ``0x`` prefix).  These reference pairs were deployed by the three verified
# factories above.  An unknown factory can inherit a fee only when its pair's
# runtime matches byte-for-byte; similar-looking ABI or getReserves support is
# not enough.  Known factories are also checked against their expected hash.
# Reference observations (pool, historical block):
# Uniswap 0x69c7bd26512f52bf6f76fab834140d13dda673ca at 20,780,999;
# Sushi 0xe0a0de6a56a79f45669f15b467dbeb4649ae67e2 at 20,679,072;
# Pancake 0xc98a1220051304416897644064621e6821f1a519 at 24,097,529.
VERIFIED_RUNTIME_CODE_FEES_PPM: dict[str, tuple[int, str]] = {
    "8b5db55fa9ab3b9527508d4abe0b39eb588bf310270c8e04b3f38214e8ba63b4": (
        3_000,
        "runtime_exact_uniswap_v2_fixed_30_bps",
    ),
    "fb1fb4a7cf5d2213b95749762d7ab5268880008d5d0bcf1583df2aae021ceed0": (
        3_000,
        "runtime_exact_sushiswap_v2_fixed_30_bps",
    ),
    "c0ae38c8b15d32f41fdaf283ad92fa6682ef8488111fa0906a896d2aac286d3e": (
        2_500,
        "runtime_exact_pancakeswap_v2_fixed_25_bps",
    ),
}

EXPECTED_FACTORY_RUNTIME_SHA256: dict[str, str] = {
    "0x5c69bee701ef814a2b6a3edd4b1652cb9cc5aa6f": (
        "8b5db55fa9ab3b9527508d4abe0b39eb588bf310270c8e04b3f38214e8ba63b4"
    ),
    "0xc0aee478e3658e2610c5f7a4a2e1777ce9e4f2ac": (
        "fb1fb4a7cf5d2213b95749762d7ab5268880008d5d0bcf1583df2aae021ceed0"
    ),
    "0x1097053fd2ea711dad45caccc45eff7548fcb362": (
        "c0ae38c8b15d32f41fdaf283ad92fa6682ef8488111fa0906a896d2aac286d3e"
    ),
}

# Swapr reference pairs 0xde7ffb785148eba591a88adc00546051afe0430b at block
# 23,300,947 and 0x4074270ef0f8e8ff4f1a947aad3871f13d15d090 at block
# 20,533,049 both returned this full runtime.
EXPECTED_GETTER_RUNTIME_SHA256: dict[str, str] = {
    "0xd34971bab6e5e356fd250715f5de0492bb070452": (
        "c05860ab8a5f38801ba66f042ba2e2a6ecfa218b941b9037e22541b1e84a567e"
    ),
}


@dataclass(frozen=True)
class GetterAdapter:
    """A pool getter that returns the swap fee in basis points."""

    selector: str
    method: str


# Getter semantics are factory-specific.  The same selector can use different
# units in unrelated contracts, hence the explicit per-factory registry.
GETTER_ADAPTERS: dict[str, GetterAdapter] = {
    # Swapr stores each pair's fee in basis points and exposes swapFee().
    "0xd34971bab6e5e356fd250715f5de0492bb070452": GetterAdapter(
        selector="0x54cf2aeb",  # swapFee()
        method="swapr_pair_swapFee_bps",
    ),
}


@dataclass(frozen=True)
class FeeResolution:
    fee_ppm: int
    method: str


def _address(value: Any) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip().lower()
    if (
        len(normalized) != 42
        or not normalized.startswith("0x")
        or any(char not in "0123456789abcdef" for char in normalized[2:])
    ):
        return None
    return normalized


def code_rpc_key(row: dict[str, Any]) -> tuple[Any, ...] | None:
    pool = _address(row.get("candidate_pool"))
    block = row.get("snapshot_block")
    if pool is None or block is None:
        return None
    return ("v2_runtime_code", pool, int(block))


def code_rpc_call(row: dict[str, Any]) -> dict[str, Any] | None:
    """Query the exact pair implementation present at the baseline block."""

    key = code_rpc_key(row)
    if key is None:
        return None
    return {
        "key": key,
        "method": "eth_getCode",
        "params": [key[1], hex(key[2])],
    }


def getter_rpc_key(row: dict[str, Any]) -> tuple[Any, ...] | None:
    """Return the keyed-RPC identifier needed by this row, if any."""

    factory = _address(row.get("candidate_emitter"))
    adapter = GETTER_ADAPTERS.get(factory or "")
    if adapter is None:
        return None
    pool = _address(row.get("candidate_pool"))
    block = row.get("snapshot_block")
    if pool is None or block is None:
        return None
    return ("v2_fee", adapter.method, pool, int(block))


def getter_rpc_call(row: dict[str, Any]) -> dict[str, Any] | None:
    """Build the historical eth_call for a recognized dynamic fee getter."""

    key = getter_rpc_key(row)
    if key is None:
        return None
    factory = _address(row.get("candidate_emitter"))
    adapter = GETTER_ADAPTERS[factory or ""]
    return {
        "key": key,
        "method": "eth_call",
        "params": [
            {"to": key[2], "data": adapter.selector},
            hex(int(row["snapshot_block"])),
        ],
    }


def fee_rpc_calls(row: dict[str, Any]) -> list[dict[str, Any]]:
    """Return code validation plus any protocol-specific getter call."""

    return [
        call
        for call in (code_rpc_call(row), getter_rpc_call(row))
        if call is not None
    ]


def _rpc_uint256(item: dict[str, Any]) -> int:
    if "error" in item:
        error = item["error"]
        if isinstance(error, dict):
            error = error.get("message", error)
        raise ValueError(f"V2 fee RPC error: {error}")
    result = item.get("result")
    if not isinstance(result, str) or not result.startswith("0x"):
        raise ValueError("V2 fee getter returned non-hex data")
    payload = result[2:]
    if len(payload) != 64:
        raise ValueError("V2 fee getter did not return one ABI uint256")
    return int(payload, 16)


def _runtime_sha256(item: dict[str, Any]) -> str:
    if "error" in item:
        error = item["error"]
        if isinstance(error, dict):
            error = error.get("message", error)
        raise ValueError(f"V2 bytecode RPC error: {error}")
    result = item.get("result")
    if not isinstance(result, str) or not result.startswith("0x"):
        raise ValueError("V2 bytecode query returned non-hex data")
    payload = result[2:]
    if not payload or len(payload) % 2:
        raise ValueError("V2 bytecode query returned empty or malformed code")
    try:
        code = bytes.fromhex(payload)
    except ValueError as exc:
        raise ValueError("V2 bytecode query returned malformed code") from exc
    return hashlib.sha256(code).hexdigest()


def _bps_to_ppm(raw: int) -> int:
    ppm = raw * 100
    if not 0 <= ppm < FEE_DENOMINATOR:
        raise ValueError(f"invalid V2 fee: {ppm} pips")
    return ppm


def resolve_v2_fee(
    row: dict[str, Any],
    rpc: dict[tuple[Any, ...], dict[str, Any]],
) -> FeeResolution:
    """Resolve an exact fee or raise instead of assuming 30 bps."""

    factory = _address(row.get("candidate_emitter"))
    if factory is None:
        raise ValueError("V2 factory address is missing")
    code_key = code_rpc_key(row)
    if code_key is None or code_key not in rpc:
        raise ValueError("V2 runtime bytecode RPC result is missing")
    runtime_hash = _runtime_sha256(rpc[code_key])

    static = STATIC_FACTORY_FEES_PPM.get(factory)
    if static is not None:
        expected_hash = EXPECTED_FACTORY_RUNTIME_SHA256[factory]
        if runtime_hash != expected_hash:
            raise ValueError(
                "V2 runtime bytecode conflicts with its verified factory"
            )
        return FeeResolution(*static)

    adapter = GETTER_ADAPTERS.get(factory)
    if adapter is not None:
        if runtime_hash != EXPECTED_GETTER_RUNTIME_SHA256[factory]:
            raise ValueError(
                "V2 runtime bytecode conflicts with its verified fee adapter"
            )
        key = getter_rpc_key(row)
        if key is None or key not in rpc:
            raise ValueError("V2 fee RPC result is missing")
        raw = _rpc_uint256(rpc[key])
        return FeeResolution(_bps_to_ppm(raw), adapter.method)

    runtime = VERIFIED_RUNTIME_CODE_FEES_PPM.get(runtime_hash)
    if runtime is not None:
        return FeeResolution(*runtime)
    raise ValueError(
        "V2 fee is unresolved: runtime bytecode and factory have no verified adapter"
    )
