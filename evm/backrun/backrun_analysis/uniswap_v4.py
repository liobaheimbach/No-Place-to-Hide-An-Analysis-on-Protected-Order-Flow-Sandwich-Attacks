"""Uniswap V4 metadata and historical StateView helpers.

Only hookless pools whose Initialize event declares a static fee are eligible
for the execution model.  Hooked pools can change swap amounts and dynamic-fee
pools can override fees in ``beforeSwap``; the model excludes both.
The concentrated-liquidity swap itself is shared with the V3 implementation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
V4_POOL_MANAGER = "0x000000000004444c5dc75cb358380d2e3de08a90"
V4_STATE_VIEW = "0x7ffe42c4a5deea5b0fec41c94c136cf115597227"
V4_DYNAMIC_FEE_FLAG = 0x800000
PIPS_DENOMINATOR = 1_000_000

V4_INITIALIZE_TOPIC = (
    "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"
)
# Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)
V4_SWAP_TOPIC = (
    "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
)

# StateView selectors.
V4_GET_SLOT0_SELECTOR = "0xc815641c"  # getSlot0(bytes32)
V4_GET_LIQUIDITY_SELECTOR = "0xfa6793d5"  # getLiquidity(bytes32)
V4_GET_TICK_BITMAP_SELECTOR = "0x1c7ccb4c"  # getTickBitmap(bytes32,int16)
V4_GET_TICK_LIQUIDITY_SELECTOR = "0xcaedab54"  # getTickLiquidity(bytes32,int24)


def _words(value: Any, minimum: int) -> list[str]:
    if not isinstance(value, str) or not value.startswith("0x"):
        raise ValueError("ABI value is not hex")
    payload = value[2:]
    if len(payload) < minimum * 64 or len(payload) % 64:
        raise ValueError(f"ABI value has fewer than {minimum} words")
    return [payload[index : index + 64] for index in range(0, len(payload), 64)]


def _signed(word: str, bits: int = 256) -> int:
    value = int(word, 16)
    mask = (1 << bits) - 1
    value &= mask
    sign = 1 << (bits - 1)
    return value - (1 << bits) if value & sign else value


def _address(word: str) -> str:
    if int(word[:24], 16) != 0:
        raise ValueError("ABI address has non-zero padding")
    return "0x" + word[24:].lower()


def _pool_id(value: Any) -> str:
    pool_id = str(value or "").lower()
    if (
        len(pool_id) != 66
        or not pool_id.startswith("0x")
        or any(char not in "0123456789abcdef" for char in pool_id[2:])
    ):
        raise ValueError("invalid V4 pool ID")
    return pool_id


def _rpc_int(value: Any) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return int(value, 16) if value.startswith("0x") else int(value)
    raise ValueError(f"invalid RPC integer: {value!r}")


@dataclass(frozen=True)
class V4PoolKey:
    pool_id: str
    currency0: str
    currency1: str
    fee: int
    tick_spacing: int
    hooks: str

    @property
    def is_hookless_static(self) -> bool:
        return self.hooks == ZERO_ADDRESS and self.fee != V4_DYNAMIC_FEE_FLAG


@dataclass(frozen=True)
class V4Slot0:
    sqrt_price_x96: int
    tick: int
    protocol_fee: int
    lp_fee: int


def decode_initialize_log(log: dict[str, Any], expected_pool_id: str) -> V4PoolKey:
    """Decode and validate the canonical PoolManager Initialize event."""

    if str(log.get("address", "")).lower() != V4_POOL_MANAGER:
        raise ValueError("V4 Initialize emitter is not the canonical PoolManager")
    topics = [str(value).lower() for value in log.get("topics", [])]
    if len(topics) != 4 or topics[0] != V4_INITIALIZE_TOPIC:
        raise ValueError("log is not a V4 Initialize event")
    pool_id = _pool_id(topics[1])
    if pool_id != _pool_id(expected_pool_id):
        raise ValueError("V4 Initialize pool ID mismatch")
    words = _words(log.get("data"), 5)
    fee = int(words[0], 16)
    tick_spacing = _signed(words[1], 24)
    hooks = _address(words[2])
    if tick_spacing <= 0:
        raise ValueError(f"invalid V4 tick spacing: {tick_spacing}")
    if fee != V4_DYNAMIC_FEE_FLAG and not 0 <= fee < PIPS_DENOMINATOR:
        raise ValueError(f"invalid V4 fee: {fee}")
    return V4PoolKey(
        pool_id=pool_id,
        currency0=_address(topics[2][2:].rjust(64, "0")),
        currency1=_address(topics[3][2:].rjust(64, "0")),
        fee=fee,
        tick_spacing=tick_spacing,
        hooks=hooks,
    )


def pool_key_from_receipt(
    receipt: dict[str, Any],
    expected_pool_id: str,
    expected_log_index: int,
) -> V4PoolKey:
    """Select one Initialize log by its globally unique receipt log index."""

    matches = [
        log
        for log in receipt.get("logs", [])
        if _rpc_int(log.get("logIndex")) == expected_log_index
    ]
    if len(matches) != 1:
        raise ValueError(
            f"expected one V4 creation log at index {expected_log_index}, "
            f"found {len(matches)}"
        )
    return decode_initialize_log(matches[0], expected_pool_id)


def decode_slot0(value: Any) -> V4Slot0:
    words = _words(value, 4)
    result = V4Slot0(
        sqrt_price_x96=int(words[0], 16),
        tick=_signed(words[1], 24),
        protocol_fee=int(words[2], 16),
        lp_fee=int(words[3], 16),
    )
    if result.sqrt_price_x96 <= 0:
        raise ValueError("V4 pool is not initialized")
    if not 0 <= result.lp_fee <= PIPS_DENOMINATOR:
        raise ValueError("invalid V4 LP fee")
    if result.protocol_fee & ~0xFFFFFF:
        raise ValueError("invalid packed V4 protocol fee")
    return result


def decode_tick_bitmap(value: Any) -> int:
    return int(_words(value, 1)[0], 16)


def decode_tick_liquidity(value: Any) -> tuple[int, int]:
    words = _words(value, 2)
    return int(words[0], 16), _signed(words[1], 128)


def effective_swap_fee_ppm(
    protocol_fee_packed: int,
    lp_fee_ppm: int,
    zero_for_one: bool,
) -> int:
    """Mirror ProtocolFeeLibrary.calculateSwapFee for one direction."""

    protocol = (
        protocol_fee_packed & 0xFFF
        if zero_for_one
        else (protocol_fee_packed >> 12) & 0xFFF
    )
    if protocol > 1_000:
        raise ValueError(f"invalid V4 protocol fee: {protocol}")
    if not 0 <= lp_fee_ppm <= PIPS_DENOMINATOR:
        raise ValueError(f"invalid V4 LP fee: {lp_fee_ppm}")
    if protocol == 0:
        return lp_fee_ppm
    return protocol + lp_fee_ppm - protocol * lp_fee_ppm // PIPS_DENOMINATOR


def abi_int(value: int, bits: int) -> str:
    if not -(1 << (bits - 1)) <= value < (1 << (bits - 1)):
        raise ValueError(f"value does not fit int{bits}: {value}")
    return f"{value % (1 << 256):064x}"


def state_call(
    method: str,
    pool_id: str,
    block: int,
    argument: int | None = None,
) -> dict[str, Any]:
    """Build a keyed historical StateView call."""

    pool = _pool_id(pool_id)
    selectors = {
        "slot0": V4_GET_SLOT0_SELECTOR,
        "liquidity": V4_GET_LIQUIDITY_SELECTOR,
        "bitmap": V4_GET_TICK_BITMAP_SELECTOR,
        "tick": V4_GET_TICK_LIQUIDITY_SELECTOR,
    }
    if method not in selectors:
        raise ValueError(f"unknown V4 state method: {method}")
    data = selectors[method] + pool[2:]
    if method == "bitmap":
        if argument is None:
            raise ValueError("bitmap call needs a word position")
        data += abi_int(argument, 16)
    elif method == "tick":
        if argument is None:
            raise ValueError("tick call needs a tick")
        data += abi_int(argument, 24)
    elif argument is not None:
        raise ValueError(f"{method} call takes no extra argument")
    key = ("v4", method, pool, int(block), argument)
    return {
        "key": key,
        "method": "eth_call",
        "params": [{"to": V4_STATE_VIEW, "data": data}, hex(int(block))],
    }


def is_pool_log(log: dict[str, Any], pool_id: str) -> bool:
    """Match a V4 PoolManager log to one pool, not merely the singleton."""

    if str(log.get("address", "")).lower() != V4_POOL_MANAGER:
        return False
    topics = [str(value).lower() for value in log.get("topics", [])]
    return len(topics) >= 2 and topics[1] == _pool_id(pool_id)


def decode_swap_amounts(log: dict[str, Any], pool_id: str) -> tuple[int, int]:
    if not is_pool_log(log, pool_id):
        raise ValueError("V4 Swap log belongs to another pool")
    topics = [str(value).lower() for value in log.get("topics", [])]
    if not topics or topics[0] != V4_SWAP_TOPIC:
        raise ValueError("log is not a V4 Swap event")
    words = _words(log.get("data"), 2)
    return _signed(words[0], 128), _signed(words[1], 128)
