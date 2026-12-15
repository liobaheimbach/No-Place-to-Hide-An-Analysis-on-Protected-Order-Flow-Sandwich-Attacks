"""Estimate direct two-pool A-B backruns after each observed victim.

Every pool starts at the end of ``victim_block - 1``.  The model then applies
only the exact input decoded from the victim's Swap log on the sandwiched
source pool.  For each other active A-B pool it optimizes this cycle::

    victim input token A -> token B on the alternative pool
    token B -> token A on the post-victim source pool

The analysis is restricted to sandwiches whose frontrun and victim are in the
same block, so the previous-block baseline omits the observed frontrun.

V2 uses the integer constant-product equation with an exact, verified fee.
V3 and hookless static-fee V4 mirror the core exact-input swap loop, loading
historical initialized ticks as a route crosses them. Other pool types remain
explicitly inconclusive.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, getcontext
from pathlib import Path
from typing import Any

import polars as pl

from concentrated_liquidity import (
    Q96,
    ConcentratedLiquidityState,
    SwapResult,
)
from protocol_fees import GETTER_ADAPTERS, fee_rpc_calls, resolve_v2_fee
from rpc import run_rpc_calls
from uniswap_v4 import (
    V4_DYNAMIC_FEE_FLAG,
    V4_POOL_MANAGER,
    V4_SWAP_TOPIC,
    decode_slot0 as decode_v4_slot0,
    decode_swap_amounts as decode_v4_swap_amounts,
    decode_tick_bitmap as decode_v4_tick_bitmap,
    decode_tick_liquidity as decode_v4_tick_liquidity,
    effective_swap_fee_ppm,
    is_pool_log as is_v4_pool_log,
    pool_key_from_receipt,
    state_call as v4_state_call,
)


getcontext().prec = 90

STAGE_DIR = Path(__file__).resolve().parent
PIPELINE_DIR = STAGE_DIR.parent
DEFAULT_ACTIVITY = (
    PIPELINE_DIR
    / "creation_and_activity_analysis/output/ab_pool_activity_at_victim_previous_block.parquet"
)
DEFAULT_COUNTS = (
    PIPELINE_DIR
    / "creation_and_activity_analysis/output/pool_count_distributions/event_pool_counts.parquet"
)
DEFAULT_VICTIM_EVENTS = (
    PIPELINE_DIR
    / "creation_and_activity_analysis/output/sandwich_victim_events.parquet"
)
DEFAULT_OUTPUT = STAGE_DIR / "output"

ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
V2_TYPE = "v2_style_pair_created"
V3_TYPE = "v3_style_pool_created"
V4_TYPE = "uniswap_v4_initialize"
UNISWAP_V3_FACTORY = "0x1f98431c8ad98523631ae4a59f267346ea31f984"
SUPPORTED_STATE_METHODS = {
    V2_TYPE: {"v2_get_reserves"},
    V3_TYPE: {"v3_current_liquidity"},
    V4_TYPE: {"uniswap_v4_stateview_liquidity"},
}
SUPPORTED_TYPES = set(SUPPORTED_STATE_METHODS)

SLOT0_SELECTOR = "0x3850c7bd"
TICK_SPACING_SELECTOR = "0xd0c93a7c"
TICK_BITMAP_SELECTOR = "0x5339c296"
TICKS_SELECTOR = "0xf30dba93"
V2_SWAP_TOPIC = (
    "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822"
)
V3_SWAP_TOPIC = (
    "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
)
V2_SYNC_TOPIC = (
    "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1"
)
V2_MINT_TOPIC = (
    "0x4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6fef26394f4c03821c4f"
)
V2_BURN_TOPIC = (
    "0xdccd412f0b1252819cb1fd330b93224ca42612892bb3f4f789976e6d81936496"
)
V3_INITIALIZE_TOPIC = (
    "0x98636036cb66a9c19a37435efc1e90142190214e8abeb821bdba3f2990dd4c95"
)
V3_MINT_TOPIC = (
    "0x7a53080ba414158be7ec69b987b5fb7d07dee101fe85488f0853ae16239d0bde"
)
V3_BURN_TOPIC = (
    "0x0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c"
)
V2_STATE_TOPICS = {V2_SYNC_TOPIC, V2_MINT_TOPIC, V2_BURN_TOPIC, V2_SWAP_TOPIC}
V3_STATE_TOPICS = {
    V3_INITIALIZE_TOPIC,
    V3_MINT_TOPIC,
    V3_BURN_TOPIC,
    V3_SWAP_TOPIC,
}
ERC20_TRANSFER_TOPIC = (
    "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
)
DYNAMIC_V2_FEE_METHODS = {
    adapter.method for adapter in GETTER_ADAPTERS.values()
}
ARB_GAS_PRICE_METHOD = "victim_effective_gas_price_plus_1_wei"

FEE_DENOMINATOR = 1_000_000
RAW_INT_COLUMNS = {
    "victim_amount_in_raw",
    "counterfactual_victim_amount_out_raw",
    "pre_optimal_input_raw",
    "pre_cycle_output_raw",
    "pre_gross_profit_raw",
    "pre_witness_post_gross_profit_raw",
    "post_optimal_input_raw",
    "post_cycle_output_raw",
    "post_gross_profit_raw",
    "victim_incremental_gross_profit_raw",
    "post_gross_profit_weth_wei",
    "estimated_gas_cost_wei",
    "post_net_profit_weth_wei",
    "best_post_gross_profit_raw",
    "best_post_gross_profit_weth_wei",
    "best_post_net_profit_weth_wei",
}


def input_record(path: Path) -> dict[str, str]:
    """File name and SHA-256 of an input, for the run summary."""

    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return {"file": path.name, "sha256": digest.hexdigest()}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--victim-events", type=Path, default=DEFAULT_VICTIM_EVENTS
    )
    parser.add_argument("--pool-activity", type=Path, default=DEFAULT_ACTIVITY)
    parser.add_argument("--pool-counts", type=Path, default=DEFAULT_COUNTS)
    parser.add_argument(
        "--routes-output",
        type=Path,
        default=DEFAULT_OUTPUT / "direct_ab_backrun_routes.parquet",
    )
    parser.add_argument(
        "--events-output",
        type=Path,
        default=DEFAULT_OUTPUT / "direct_ab_backrun_events.parquet",
    )
    parser.add_argument(
        "--counts-output",
        type=Path,
        default=DEFAULT_OUTPUT / "direct_ab_backrun_by_active_pool_count.parquet",
    )
    parser.add_argument(
        "--summary-output",
        type=Path,
        default=DEFAULT_OUTPUT / "direct_ab_backrun_summary.json",
    )
    parser.add_argument(
        "--rpc-url",
        default=os.environ.get("RPC_URL"),
        help="Ethereum mainnet archive RPC URL (or set RPC_URL)",
    )
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    if not args.rpc_url:
        parser.error("set RPC_URL or pass --rpc-url")
    if args.batch_size < 1 or args.workers < 1:
        parser.error("--batch-size and --workers must be positive")
    return args


def normalize_address(value: Any) -> str | None:
    if value is None:
        return None
    address = str(value).strip().lower()
    return address or None


def normalize_token(value: Any) -> str | None:
    address = normalize_address(value)
    return WETH if address == ZERO_ADDRESS else address


def is_address(value: Any) -> bool:
    address = normalize_address(value)
    return bool(address and address.startswith("0x") and len(address) == 42)


def is_pool_id(value: Any) -> bool:
    pool_id = normalize_address(value)
    return bool(
        pool_id
        and pool_id.startswith("0x")
        and len(pool_id) == 66
        and all(char in "0123456789abcdef" for char in pool_id[2:])
    )


def require_columns(frame: pl.DataFrame, required: set[str], name: str) -> None:
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"{name} missing columns: {sorted(missing)}")


def lower_columns(frame: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    present = [column for column in columns if column in frame.columns]
    return frame.with_columns(
        [pl.col(column).cast(pl.Utf8).str.to_lowercase() for column in present]
    )


def exclude_proven_non_pools(activity: pl.DataFrame) -> pl.DataFrame:
    """Drop only rows proven to be creation-signature collisions."""

    return activity.filter(~pl.col("pool_is_valid").eq_missing(False))


def parse_rpc_int(value: Any) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return int(value, 16) if value.startswith("0x") else int(value)
    raise ValueError(f"invalid RPC integer: {value!r}")


def rpc_result(item: dict[str, Any]) -> tuple[Any | None, str | None]:
    if "error" in item:
        error = item["error"]
        if isinstance(error, dict):
            return None, str(error.get("message", error))
        return None, str(error)
    return item.get("result"), None


def decode_abi_words(value: Any, minimum_words: int) -> list[str]:
    if not isinstance(value, str) or not value.startswith("0x"):
        raise ValueError("RPC result is not ABI hex")
    payload = value[2:]
    if len(payload) < minimum_words * 64:
        raise ValueError(f"RPC result has fewer than {minimum_words} ABI words")
    return [payload[start : start + 64] for start in range(0, len(payload), 64)]


def decode_signed_word(word: str) -> int:
    value = int(word, 16)
    return value - (1 << 256) if value >= (1 << 255) else value


def decode_slot0(value: Any) -> tuple[int, int]:
    words = decode_abi_words(value, 2)
    return int(words[0], 16), decode_signed_word(words[1])


def decode_tick_spacing(value: Any) -> int:
    words = decode_abi_words(value, 1)
    spacing = decode_signed_word(words[0])
    if spacing <= 0:
        raise ValueError(f"invalid tick spacing {spacing}")
    return spacing


def encode_signed_abi_argument(value: int, bits: int) -> str:
    lower, upper = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
    if not lower <= value <= upper:
        raise ValueError(f"signed {bits}-bit ABI argument is out of range: {value}")
    return f"{value % (1 << 256):064x}"


class MissingHistoricalRpcCall(Exception):
    """Signal one historical tick read that the batched driver must fetch."""

    def __init__(self, call: dict[str, Any]):
        super().__init__(f"historical RPC value not loaded: {call['key']}")
        self.call = call


class NoExactInputWitness(ArithmeticError):
    """The continuous marginal is positive but the search found no exact trade."""


@dataclass
class RpcBackedV3Ticks:
    pool: str
    block: int
    tick_spacing: int
    rpc: dict[tuple[Any, ...], dict[str, Any]]

    def bitmap_word(self, word_position: int) -> int:
        key = (
            "v3_tick_bitmap",
            self.pool,
            self.block,
            self.tick_spacing,
            word_position,
        )
        if key not in self.rpc:
            raise MissingHistoricalRpcCall(
                {
                    "key": key,
                    "method": "eth_call",
                    "params": [
                        {
                            "to": self.pool,
                            "data": TICK_BITMAP_SELECTOR
                            + encode_signed_abi_argument(word_position, 16),
                        },
                        hex(self.block),
                    ],
                }
            )
        value, error = rpc_result(self.rpc[key])
        if error is not None:
            raise ValueError(f"tickBitmap RPC error: {error}")
        return int(decode_abi_words(value, 1)[0], 16)

    def liquidity_net(self, tick: int) -> int:
        key = ("v3_tick", self.pool, self.block, tick)
        if key not in self.rpc:
            raise MissingHistoricalRpcCall(
                {
                    "key": key,
                    "method": "eth_call",
                    "params": [
                        {
                            "to": self.pool,
                            "data": TICKS_SELECTOR
                            + encode_signed_abi_argument(tick, 24),
                        },
                        hex(self.block),
                    ],
                }
            )
        value, error = rpc_result(self.rpc[key])
        if error is not None:
            raise ValueError(f"ticks({tick}) RPC error: {error}")
        words = decode_abi_words(value, 2)
        if int(words[0], 16) <= 0:
            raise ValueError(f"bitmap marks tick {tick} but liquidityGross is zero")
        return decode_signed_word(words[1])


@dataclass
class RpcBackedV4Ticks:
    pool_id: str
    block: int
    tick_spacing: int
    rpc: dict[tuple[Any, ...], dict[str, Any]]

    def bitmap_word(self, word_position: int) -> int:
        call = v4_state_call(
            "bitmap", self.pool_id, self.block, word_position
        )
        if call["key"] not in self.rpc:
            raise MissingHistoricalRpcCall(call)
        value, error = rpc_result(self.rpc[call["key"]])
        if error is not None:
            raise ValueError(f"V4 tick bitmap RPC error: {error}")
        return decode_v4_tick_bitmap(value)

    def liquidity_net(self, tick: int) -> int:
        call = v4_state_call("tick", self.pool_id, self.block, tick)
        if call["key"] not in self.rpc:
            raise MissingHistoricalRpcCall(call)
        value, error = rpc_result(self.rpc[call["key"]])
        if error is not None:
            raise ValueError(f"V4 tick liquidity RPC error: {error}")
        liquidity_gross, liquidity_net = decode_v4_tick_liquidity(value)
        if liquidity_gross <= 0:
            raise ValueError(
                f"V4 bitmap marks tick {tick} but liquidityGross is zero"
            )
        return liquidity_net


@dataclass
class PoolState:
    pool: str
    pool_type: str
    token0: str
    token1: str
    fee_ppm: int
    reserve0: Decimal
    reserve1: Decimal
    fee_method: str
    liquidity: Decimal | None = None
    tick_spacing: int | None = None
    cl_state: ConcentratedLiquidityState | None = None
    v4_protocol_fee_packed: int | None = None
    v4_lp_fee_ppm: int | None = None
    uses_native_eth: bool = False

    def fee_for(self, token_in: str) -> int:
        _, _, side = self.oriented(token_in)
        if self.pool_type == V4_TYPE:
            if (
                self.v4_protocol_fee_packed is None
                or self.v4_lp_fee_ppm is None
            ):
                raise ValueError("missing V4 directional fee state")
            return effective_swap_fee_ppm(
                self.v4_protocol_fee_packed,
                self.v4_lp_fee_ppm,
                zero_for_one=side == 0,
            )
        return self.fee_ppm

    def gamma_for(self, token_in: str) -> Decimal:
        return Decimal(FEE_DENOMINATOR - self.fee_for(token_in)) / Decimal(
            FEE_DENOMINATOR
        )

    def oriented(self, token_in: str) -> tuple[Decimal, Decimal, int]:
        if token_in == self.token0:
            return self.reserve0, self.reserve1, 0
        if token_in == self.token1:
            return self.reserve1, self.reserve0, 1
        raise ValueError(f"token {token_in} is not in pool {self.pool}")

    def quote(self, amount_in: int, token_in: str) -> int:
        if amount_in <= 0:
            return 0
        reserve_in, reserve_out, _ = self.oriented(token_in)
        fee_ppm = self.fee_for(token_in)
        if self.pool_type == V2_TYPE:
            if reserve_in <= 0 or reserve_out <= 0:
                return 0
            amount_with_fee = amount_in * (FEE_DENOMINATOR - fee_ppm)
            numerator = amount_with_fee * int(reserve_out)
            denominator = int(reserve_in) * FEE_DENOMINATOR + amount_with_fee
            return numerator // denominator
        if self.cl_state is None:
            raise ValueError("missing concentrated-liquidity execution state")
        quote_state = self.cl_state.copy()
        quote_state.fee_ppm = fee_ppm
        result = quote_state.apply_exact_input(
            amount_in, zero_for_one=token_in == self.token0
        )
        # Arbitrage inputs are exact. A partial fill at the global price bound
        # is not a quote for the requested amount.
        return result.amount_out if result.amount_in_consumed == amount_in else 0

    def apply_swap(self, amount_in: int, token_in: str) -> int:
        return self.apply_swap_result(amount_in, token_in).amount_out

    def apply_swap_result(self, amount_in: int, token_in: str) -> SwapResult:
        reserve_in, reserve_out, side = self.oriented(token_in)
        if amount_in <= 0:
            return SwapResult(0, 0, 0, 0)
        if self.pool_type == V2_TYPE:
            if reserve_in <= 0 or reserve_out <= 0:
                return SwapResult(0, 0, 0, 0)
            amount_out = self.quote(amount_in, token_in)
            new_in = reserve_in + Decimal(amount_in)
            new_out = reserve_out - Decimal(amount_out)
            result = SwapResult(
                amount_out=amount_out,
                amount_in_consumed=amount_in,
                fee_amount=(
                    amount_in * self.fee_for(token_in) // FEE_DENOMINATOR
                ),
                initialized_ticks_crossed=0,
            )
        else:
            if self.cl_state is None:
                raise ValueError("missing concentrated-liquidity execution state")
            self.cl_state.fee_ppm = self.fee_for(token_in)
            result = self.cl_state.apply_exact_input(
                amount_in, zero_for_one=side == 0
            )
            if result.amount_in_consumed != amount_in:
                raise ValueError(
                    "concentrated-liquidity pool cannot consume the exact input"
                )
            sqrt_price = Decimal(self.cl_state.sqrt_price_x96) / Decimal(Q96)
            liquidity = Decimal(self.cl_state.liquidity)
            self.liquidity = liquidity
            self.reserve0 = liquidity / sqrt_price
            self.reserve1 = liquidity * sqrt_price
            return result
        if side == 0:
            self.reserve0, self.reserve1 = new_in, new_out
        else:
            self.reserve1, self.reserve0 = new_in, new_out
        return result


def clone_pool(pool: PoolState) -> PoolState:
    clone = replace(pool)
    if pool.cl_state is not None:
        clone.cl_state = pool.cl_state.copy()
    return clone


def execution_model_supported(row: dict[str, Any]) -> bool:
    pool_type = row.get("pool_type")
    identifier_valid = (
        is_pool_id(row.get("candidate_pool_id") or row.get("candidate_pool"))
        if pool_type == V4_TYPE
        else is_address(row.get("candidate_pool"))
    )
    v4_metadata_valid = (
        pool_type != V4_TYPE
        or (
            normalize_address(row.get("candidate_emitter")) == V4_POOL_MANAGER
            and is_pool_id(row.get("creation_tx_hash"))
            and row.get("creation_log_index") is not None
            and row.get("candidate_fee") is not None
            and int(row["candidate_fee"]) != V4_DYNAMIC_FEE_FLAG
        )
    )
    v3_factory_verified = (
        pool_type != V3_TYPE
        or normalize_address(row.get("candidate_emitter"))
        == UNISWAP_V3_FACTORY
    )
    return (
        pool_type in SUPPORTED_TYPES
        and row.get("state_method") in SUPPORTED_STATE_METHODS[pool_type]
        and identifier_valid
        and v4_metadata_valid
        and v3_factory_verified
        and row.get("execution_metadata_conflict") is not True
    )


def make_pool_state(
    row: dict[str, Any],
    rpc: dict[tuple[Any, ...], dict[str, Any]],
) -> PoolState:
    pool_type = str(row["pool_type"])
    pool = normalize_address(
        row.get("candidate_pool_id")
        if pool_type == V4_TYPE
        else row.get("candidate_pool")
    )
    token0 = normalize_token(row.get("token0"))
    token1 = normalize_token(row.get("token1"))
    if pool_type == V4_TYPE:
        if not is_pool_id(pool):
            raise ValueError("V4 candidate pool ID is invalid")
    elif not is_address(pool):
        raise ValueError("candidate pool is not an address")
    if token0 is None or token1 is None or token0 == token1:
        raise ValueError("invalid candidate token pair")

    if pool_type == V2_TYPE:
        reserve0 = row.get("reserve0_raw")
        reserve1 = row.get("reserve1_raw")
        if reserve0 is None or reserve1 is None:
            raise ValueError("missing V2 reserves")
        if int(reserve0) <= 0 or int(reserve1) <= 0:
            raise ValueError("non-positive V2 reserves")
        fee = resolve_v2_fee(row, rpc)
        return PoolState(
            pool=pool,
            pool_type=pool_type,
            token0=token0,
            token1=token1,
            fee_ppm=fee.fee_ppm,
            fee_method=fee.method,
            reserve0=Decimal(int(reserve0)),
            reserve1=Decimal(int(reserve1)),
        )

    if pool_type == V4_TYPE:
        creation_tx = normalize_address(row.get("creation_tx_hash"))
        if not is_pool_id(creation_tx):
            raise ValueError("V4 creation transaction hash is invalid")
        receipt = transaction_receipt(rpc, creation_tx, "V4 creation")
        key = pool_key_from_receipt(
            receipt, pool, int(row["creation_log_index"])
        )
        if not key.is_hookless_static:
            raise ValueError("V4 pool is hooked or uses a dynamic LP fee")
        if (
            {normalize_token(key.currency0), normalize_token(key.currency1)}
            != {token0, token1}
        ):
            raise ValueError("V4 Initialize currencies disagree with pool metadata")
        if key.currency0 != normalize_address(row.get("token0")):
            raise ValueError("V4 Initialize currency order disagrees with metadata")
        if int(row["candidate_fee"]) != key.fee:
            raise ValueError("V4 Initialize fee disagrees with pool metadata")
        block = int(row["snapshot_block"])
        slot_call = v4_state_call("slot0", pool, block)
        liquidity_call = v4_state_call("liquidity", pool, block)
        slot_value, slot_error = rpc_result(rpc[slot_call["key"]])
        liquidity_value, liquidity_error = rpc_result(
            rpc[liquidity_call["key"]]
        )
        if slot_error is not None:
            raise ValueError(f"V4 slot0 RPC error: {slot_error}")
        if liquidity_error is not None:
            raise ValueError(f"V4 liquidity RPC error: {liquidity_error}")
        slot = decode_v4_slot0(slot_value)
        liquidity_words = decode_abi_words(liquidity_value, 1)
        liquidity = int(liquidity_words[0], 16)
        if liquidity <= 0:
            raise ValueError("non-positive V4 current liquidity")
        recorded_liquidity = row.get("active_liquidity_raw")
        if (
            recorded_liquidity is not None
            and int(recorded_liquidity) != liquidity
        ):
            raise ValueError("V4 StateView liquidity disagrees with Stage 3")
        if slot.lp_fee != key.fee:
            raise ValueError("V4 static LP fee changed from its Initialize value")
        for zero_for_one in (False, True):
            if (
                effective_swap_fee_ppm(
                    slot.protocol_fee, slot.lp_fee, zero_for_one
                )
                >= FEE_DENOMINATOR
            ):
                raise ValueError("V4 effective fee disables swaps")
        liquidity_decimal = Decimal(liquidity)
        sqrt_price = Decimal(slot.sqrt_price_x96) / Decimal(Q96)
        tick_data = RpcBackedV4Ticks(pool, block, key.tick_spacing, rpc)
        return PoolState(
            pool=pool,
            pool_type=pool_type,
            token0=token0,
            token1=token1,
            fee_ppm=slot.lp_fee,
            fee_method="v4_static_lp_plus_directional_protocol_fee",
            reserve0=liquidity_decimal / sqrt_price,
            reserve1=liquidity_decimal * sqrt_price,
            liquidity=liquidity_decimal,
            tick_spacing=key.tick_spacing,
            cl_state=ConcentratedLiquidityState(
                sqrt_price_x96=slot.sqrt_price_x96,
                tick=slot.tick,
                liquidity=liquidity,
                tick_spacing=key.tick_spacing,
                # Replaced by PoolState.fee_for before every directional swap.
                fee_ppm=slot.lp_fee,
                tick_data=tick_data,
            ),
            v4_protocol_fee_packed=slot.protocol_fee,
            v4_lp_fee_ppm=slot.lp_fee,
            uses_native_eth=(
                key.currency0 == ZERO_ADDRESS or key.currency1 == ZERO_ADDRESS
            ),
        )

    if pool_type != V3_TYPE:
        raise ValueError(f"unsupported pool type {pool_type}")
    liquidity = row.get("active_liquidity_raw")
    fee = row.get("candidate_fee")
    if liquidity is None or int(liquidity) <= 0:
        raise ValueError("non-positive V3 current liquidity")
    if fee is None or not 0 <= int(fee) < FEE_DENOMINATOR:
        raise ValueError("missing or invalid V3 fee")
    block = int(row["snapshot_block"])
    slot_value, slot_error = rpc_result(rpc[("slot0", pool, block)])
    if slot_error is not None:
        raise ValueError(f"slot0 RPC error: {slot_error}")
    spacing_value, spacing_error = rpc_result(
        rpc[("tick_spacing", pool, block)]
    )
    if spacing_error is not None:
        raise ValueError(f"tickSpacing RPC error: {spacing_error}")
    sqrt_price_x96, tick = decode_slot0(slot_value)
    tick_spacing = decode_tick_spacing(spacing_value)
    if sqrt_price_x96 <= 0:
        raise ValueError("non-positive V3 sqrtPriceX96")
    liquidity_decimal = Decimal(int(liquidity))
    sqrt_price = Decimal(sqrt_price_x96) / Decimal(Q96)
    tick_data = RpcBackedV3Ticks(pool, block, tick_spacing, rpc)
    return PoolState(
        pool=pool,
        pool_type=pool_type,
        token0=token0,
        token1=token1,
        fee_ppm=int(fee),
        fee_method="v3_creation_fee_ppm",
        reserve0=liquidity_decimal / sqrt_price,
        reserve1=liquidity_decimal * sqrt_price,
        liquidity=liquidity_decimal,
        tick_spacing=tick_spacing,
        cl_state=ConcentratedLiquidityState(
            sqrt_price_x96=sqrt_price_x96,
            tick=tick,
            liquidity=int(liquidity),
            tick_spacing=tick_spacing,
            fee_ppm=int(fee),
            tick_data=tick_data,
        ),
    )


def optimize_concentrated_cycle(
    alternative: PoolState,
    source: PoolState,
    token_a: str,
    token_b: str,
) -> dict[str, int | float]:
    """Optimize a concentrated-liquidity cycle by exact integer quotes.

    A two-AMM cycle has non-increasing marginal output, including across
    initialized concentrated-liquidity ticks. We use the current-range closed
    form only as a scale estimate, then bracket and search the exact quote.
    """

    def marginal_output_ratio(
        pool: PoolState, token_in: str
    ) -> tuple[int, int]:
        """Return the exact current marginal-output ratio."""

        fee_numerator = FEE_DENOMINATOR - pool.fee_for(token_in)
        if pool.cl_state is not None:
            sqrt_price_x96 = pool.cl_state.sqrt_price_x96
            if token_in == pool.token0:
                return (
                    fee_numerator * sqrt_price_x96 * sqrt_price_x96,
                    FEE_DENOMINATOR * Q96 * Q96,
                )
            return (
                fee_numerator * Q96 * Q96,
                FEE_DENOMINATOR * sqrt_price_x96 * sqrt_price_x96,
            )
        reserve_in, reserve_out, _ = pool.oriented(token_in)
        if reserve_in <= 0:
            return 0, 1
        return (
            fee_numerator * int(reserve_out),
            FEE_DENOMINATOR * int(reserve_in),
        )

    def cycle_marginal_comparison(
        alternative_state: PoolState, source_state: PoolState
    ) -> int:
        alt_numerator, alt_denominator = marginal_output_ratio(
            alternative_state, token_a
        )
        src_numerator, src_denominator = marginal_output_ratio(
            source_state, token_b
        )
        numerator = alt_numerator * src_numerator
        denominator = alt_denominator * src_denominator
        return (numerator > denominator) - (numerator < denominator)

    alt_in, alt_out, _ = alternative.oriented(token_a)
    src_in, src_out, _ = source.oriented(token_b)
    ga = alternative.gamma_for(token_a)
    gs = source.gamma_for(token_b)
    k_term = ga * gs * alt_out * src_out
    d_term = alt_in * src_in
    initial_marginal_comparison = cycle_marginal_comparison(
        alternative, source
    )
    empty = {
        "continuous_optimal_input": 0.0,
        "optimal_input": 0,
        "intermediate_output": 0,
        "cycle_output": 0,
        "gross_profit": 0,
    }
    if (
        min(alt_in, alt_out, src_in, src_out) <= 0
        or initial_marginal_comparison <= 0
    ):
        return empty
    e_term = ga * (src_in + gs * alt_out)
    q_star = ((k_term * d_term).sqrt() - d_term) / e_term
    seed = max(1, int(q_star.to_integral_value(rounding=ROUND_CEILING)))
    maximum_input = (1 << 255) - 1

    cache: dict[int, tuple[int, int, int, int]] = {}

    def evaluate(amount_in: int) -> tuple[int, int, int, int]:
        if amount_in in cache:
            return cache[amount_in]
        alternative_after = clone_pool(alternative)
        source_after = clone_pool(source)
        try:
            intermediate = alternative_after.apply_swap(amount_in, token_a)
            amount_out = (
                source_after.apply_swap(intermediate, token_b)
                if intermediate > 0
                else 0
            )
        except ValueError as exc:
            if str(exc) != (
                "concentrated-liquidity pool cannot consume the exact input"
            ):
                raise
            cache[amount_in] = (-amount_in, 0, 0, -1)
            return cache[amount_in]
        marginal_comparison = cycle_marginal_comparison(
            alternative_after, source_after
        )
        cache[amount_in] = (
            amount_out - amount_in,
            intermediate,
            amount_out,
            marginal_comparison,
        )
        return cache[amount_in]

    upper = min(maximum_input, max(2, seed * 2))
    # Liquidity changes alter curvature, so rounded profit can dip or plateau
    # before a later range. Marginal return remains non-increasing across ticks
    # and therefore safely brackets the continuous optimum.
    while evaluate(upper)[3] > 0 and upper < maximum_input:
        upper = min(maximum_input, upper * 2)

    low, high = 1, upper
    while high - low > 1_024:
        third = (high - low) // 3
        left, right = low + third, high - third
        left_profit = evaluate(left)[0]
        right_profit = evaluate(right)[0]
        if left_profit < right_profit:
            low = left + 1
        elif left_profit > right_profit:
            high = right - 1
        elif evaluate(right)[3] > 0:
            # Rounded profits can be locally flat or jagged even while the
            # continuous cycle is improving. Discard only the first
            # third so that integer candidates between the samples remain.
            low = left + 1
        elif evaluate(left)[3] < 0:
            # Symmetrically, retain the interval between the samples when the
            # continuous maximum lies to their left.
            high = right - 1
        else:
            low, high = left, right

    best_profit = best_input = best_mid = best_output = 0
    for amount_in in range(low, high + 1):
        profit, intermediate, amount_out, _ = evaluate(amount_in)
        if profit > best_profit:
            best_profit = profit
            best_input = amount_in
            best_mid = intermediate
            best_output = amount_out
    if best_profit <= 0 and initial_marginal_comparison > 0:
        raise NoExactInputWitness(
            "positive initial marginal but no profitable exact-input witness found"
        )
    return {
        "continuous_optimal_input": float(q_star),
        "optimal_input": best_input,
        "intermediate_output": best_mid,
        "cycle_output": best_output,
        "gross_profit": best_profit,
    }


def optimize_cycle(
    alternative: PoolState,
    source: PoolState,
    token_a: str,
    token_b: str,
) -> dict[str, int | float]:
    """Optimize A->B on the alternative and B->A on the source."""

    if {alternative.pool_type, source.pool_type} & {V3_TYPE, V4_TYPE}:
        return optimize_concentrated_cycle(
            alternative, source, token_a, token_b
        )

    alt_in, alt_out, _ = alternative.oriented(token_a)
    src_in, src_out, _ = source.oriented(token_b)
    ga = alternative.gamma_for(token_a)
    gs = source.gamma_for(token_b)
    k_term = ga * gs * alt_out * src_out
    d_term = alt_in * src_in
    if k_term <= d_term:
        return {
            "continuous_optimal_input": 0.0,
            "optimal_input": 0,
            "intermediate_output": 0,
            "cycle_output": 0,
            "gross_profit": 0,
        }
    e_term = ga * (src_in + gs * alt_out)
    q_star = ((k_term * d_term).sqrt() - d_term) / e_term
    max_intermediate = int(alt_out.to_integral_value(rounding=ROUND_CEILING)) - 1
    if max_intermediate < 1:
        return {
            "continuous_optimal_input": float(q_star),
            "optimal_input": 0,
            "intermediate_output": 0,
            "cycle_output": 0,
            "gross_profit": 0,
        }

    def minimum_input_for_output(target_raw: int) -> int:
        target = Decimal(target_raw)
        denominator = alternative.gamma_for(token_a) * (alt_out - target)
        if denominator <= 0:
            return 0
        required = target * alt_in / denominator
        amount = max(1, int(required.to_integral_value(rounding=ROUND_CEILING)))
        while alternative.quote(amount, token_a) < target_raw:
            amount += 1
        while amount > 1 and alternative.quote(amount - 1, token_a) >= target_raw:
            amount -= 1
        return amount

    cache: dict[int, tuple[int, int, int, int]] = {}

    def evaluate(target: int) -> tuple[int, int, int, int]:
        if target in cache:
            return cache[target]
        amount_in = minimum_input_for_output(target)
        intermediate = alternative.quote(amount_in, token_a)
        amount_out = source.quote(intermediate, token_b)
        cache[target] = (
            amount_out - amount_in,
            amount_in,
            intermediate,
            amount_out,
        )
        return cache[target]

    low, high = 1, max_intermediate
    while high - low > 512:
        third = (high - low) // 3
        left, right = low + third, high - third
        if evaluate(left)[0] < evaluate(right)[0]:
            low = left + 1
        elif evaluate(left)[0] > evaluate(right)[0]:
            high = right - 1
        else:
            low, high = left, right

    candidates = set(range(low, high + 1))
    continuous_mid = ga * q_star * alt_out / (alt_in + ga * q_star)
    mid_floor = int(continuous_mid.to_integral_value(rounding=ROUND_FLOOR))
    candidates.update(
        target
        for target in range(mid_floor - 256, mid_floor + 257)
        if 1 <= target <= max_intermediate
    )
    candidates.update(range(1, min(max_intermediate, 512) + 1))

    best_profit = best_input = best_mid = best_output = 0
    for target in candidates:
        profit, amount_in, intermediate, amount_out = evaluate(target)
        if profit > best_profit:
            best_profit = profit
            best_input = amount_in
            best_mid = intermediate
            best_output = amount_out
    return {
        "continuous_optimal_input": float(q_star),
        "optimal_input": best_input,
        "intermediate_output": best_mid,
        "cycle_output": best_output,
        "gross_profit": best_profit,
    }


def evaluate_cycle_at_input(
    alternative: PoolState,
    source: PoolState,
    token_a: str,
    token_b: str,
    amount_in: int,
) -> dict[str, int]:
    """Evaluate one exact-input cycle without mutating either pool."""

    if amount_in <= 0:
        return {
            "optimal_input": 0,
            "intermediate_output": 0,
            "cycle_output": 0,
            "gross_profit": 0,
        }
    intermediate = alternative.quote(amount_in, token_a)
    amount_out = source.quote(intermediate, token_b) if intermediate > 0 else 0
    return {
        "optimal_input": amount_in,
        "intermediate_output": intermediate,
        "cycle_output": amount_out,
        "gross_profit": amount_out - amount_in,
    }


def to_weth_wei(
    amount_raw: int,
    token_a: str,
    token_b: str,
    source_pre: PoolState,
) -> tuple[int | None, str]:
    if token_a == WETH:
        return amount_raw, "direct_weth_input"
    if token_b == WETH:
        reserve_a, reserve_b, _ = source_pre.oriented(token_a)
        converted = Decimal(amount_raw) * reserve_b / reserve_a
        return (
            int(converted.to_integral_value(rounding=ROUND_FLOOR)),
            "source_midprice",
        )
    return None, "non_weth_pair"


def classify_route(
    pre_profit: int | None,
    post_profit: int,
    *,
    concentrated: bool,
    pre_witness_post_profit: int | None,
) -> str:
    if post_profit <= 0:
        return "no_gross_arb"
    if pre_profit is None:
        return "post_gross_arb_pre_inconclusive"
    if pre_profit <= 0:
        return "victim_created_gross_arb"
    if concentrated:
        if (
            pre_witness_post_profit is not None
            and pre_witness_post_profit > pre_profit
        ):
            return "victim_expanded_witness"
        return "preexisting_arb_no_expansion_witness"
    if post_profit > pre_profit:
        return "victim_expanded_existing_arb"
    return "preexisting_arb_not_improved"


def route_gas_units(
    source_type: str,
    alternative_type: str,
) -> tuple[int, str, str]:
    types = {source_type, alternative_type}
    if V4_TYPE in types:
        return 250_000, "includes_v4", "route_type_assumption"
    if types == {V2_TYPE}:
        return 150_000, "v2_v2", "route_type_assumption"
    if types == {V2_TYPE, V3_TYPE}:
        return 200_000, "v2_v3", "route_type_assumption"
    if types == {V3_TYPE}:
        return 250_000, "v3_v3", "route_type_assumption"
    raise ValueError(f"no gas model for route types: {sorted(types)}")


def validate_event_token_metadata(event: dict[str, Any]) -> tuple[str, str]:
    """Return Stage 3's pair after checking the victim event's token metadata."""

    token0 = normalize_token(event.get("normalized_token0"))
    token1 = normalize_token(event.get("normalized_token1"))
    if token0 is None or token1 is None or token0 == token1:
        raise ValueError("Stage 3 event token pair is invalid")

    event0_raw = normalize_address(event.get("event_token0_addr"))
    event1_raw = normalize_address(event.get("event_token1_addr"))
    if (event0_raw is None) != (event1_raw is None):
        raise ValueError("victim event token metadata is partially null")
    if event0_raw is not None:
        event_pair = (
            normalize_token(event0_raw),
            normalize_token(event1_raw),
        )
        if event_pair != (token0, token1):
            raise ValueError("victim event token metadata conflicts with Stage 3")
    return token0, token1


def _decode_word(data: str, index: int, *, signed: bool = False) -> int:
    payload = data[2:] if data.startswith("0x") else data
    word = payload[index * 64 : (index + 1) * 64]
    if len(word) != 64:
        raise ValueError("short Swap event data")
    value = int(word, 16)
    return value - (1 << 256) if signed and value >= (1 << 255) else value


def _indexed_address(topic: Any) -> str | None:
    value = str(topic).lower()
    if (
        len(value) != 66
        or not value.startswith("0x")
        or any(character not in "0123456789abcdef" for character in value[2:])
        or int(value[2:26], 16) != 0
    ):
        return None
    return "0x" + value[-40:]


def transaction_receipt(
    rpc: dict[tuple[Any, ...], dict[str, Any]],
    tx_hash: str,
    role: str,
) -> dict[str, Any]:
    result, error = rpc_result(rpc[("receipt", tx_hash.lower())])
    if error is not None:
        raise ValueError(f"{role} receipt unavailable: {error}")
    if not isinstance(result, dict):
        raise ValueError(f"missing {role} receipt")
    if str(result.get("transactionHash", "")).lower() != tx_hash.lower():
        raise ValueError(f"{role} receipt transaction hash mismatch")
    if parse_rpc_int(result.get("status")) != 1:
        raise ValueError(f"{role} transaction was not successful")
    return result


def receipt_position(receipt: dict[str, Any], role: str) -> tuple[int, int]:
    try:
        return (
            parse_rpc_int(receipt["blockNumber"]),
            parse_rpc_int(receipt["transactionIndex"]),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"invalid {role} receipt position: {exc}") from exc


def validate_timing(
    event: dict[str, Any],
    rpc: dict[tuple[Any, ...], dict[str, Any]],
) -> dict[str, Any]:
    """Validate receipt lineage and label how the baseline treats the front."""

    try:
        front = transaction_receipt(rpc, str(event["front_tx"]), "front")
        victim = transaction_receipt(rpc, str(event["victim_tx"]), "victim")
        back = transaction_receipt(rpc, str(event["back_tx"]), "back")
        front_position = receipt_position(front, "front")
        victim_position = receipt_position(victim, "victim")
        back_position = receipt_position(back, "back")
        expected = (
            int(event["front_block"]),
            int(event["victim_block"]),
            int(event["back_block"]),
        )
        actual = (front_position[0], victim_position[0], back_position[0])
        if actual != expected:
            raise ValueError(
                f"receipt blocks {actual} disagree with input blocks {expected}"
            )
        expected_indices = (
            int(event["event_front_tx_index"]),
            int(event["event_victim_tx_index"]),
            int(event["event_back_tx_index"]),
        )
        actual_indices = (
            front_position[1],
            victim_position[1],
            back_position[1],
        )
        if actual_indices != expected_indices:
            raise ValueError(
                "receipt transaction indices disagree with the victim events: "
                f"actual={actual_indices}, expected={expected_indices}"
            )
        if normalize_address(victim.get("blockHash")) != normalize_address(
            event.get("victim_block_hash")
        ):
            raise ValueError("victim receipt block hash disagrees with the victim events")
        if int(event["snapshot_block"]) != victim_position[0] - 1:
            raise ValueError("snapshot block is not victim_block - 1")
        if not front_position < victim_position < back_position:
            raise ValueError("expected front < victim < back transaction order")
        if front_position[0] != victim_position[0]:
            raise ValueError("front and victim are not in the same block")
        return {
            "timing_error": None,
            "front_tx_index": front_position[1],
            "victim_tx_index": victim_position[1],
            "back_tx_index": back_position[1],
            "front_victim_timing": "same_block_front_victim",
            "baseline_front_treatment": "same_block_front_omitted",
            "victim_effective_gas_price_wei": parse_rpc_int(
                victim["effectiveGasPrice"]
            ),
            "victim_gas_used": parse_rpc_int(victim["gasUsed"]),
        }
    except (KeyError, TypeError, ValueError) as exc:
        return {
            "timing_error": str(exc),
            "front_tx_index": None,
            "victim_tx_index": None,
            "back_tx_index": None,
            "front_victim_timing": None,
            "baseline_front_treatment": None,
            "victim_effective_gas_price_wei": None,
            "victim_gas_used": None,
        }


def source_swap_from_receipt(
    event: dict[str, Any],
    source: PoolState,
    alternative: PoolState,
    rpc: dict[tuple[Any, ...], dict[str, Any]],
    token_in: str,
) -> dict[str, int]:
    """Decode exactly one source Swap and reject mutation of this route's alt."""

    receipt = transaction_receipt(rpc, str(event["victim_tx"]), "victim")
    logs = receipt.get("logs")
    if not isinstance(logs, list):
        raise ValueError("victim receipt has no logs")
    expected_topic = {
        V2_TYPE: V2_SWAP_TOPIC,
        V3_TYPE: V3_SWAP_TOPIC,
        V4_TYPE: V4_SWAP_TOPIC,
    }[source.pool_type]
    alternative_topics = {
        V2_TYPE: V2_STATE_TOPICS,
        V3_TYPE: V3_STATE_TOPICS,
    }.get(alternative.pool_type)
    source_disallowed = (
        {V2_MINT_TOPIC, V2_BURN_TOPIC}
        if source.pool_type == V2_TYPE
        else (
            V3_STATE_TOPICS - {V3_SWAP_TOPIC}
            if source.pool_type == V3_TYPE
            else set()
        )
    )
    swap_logs: list[dict[str, Any]] = []
    sync_count = 0
    for log in logs:
        if not isinstance(log, dict):
            raise ValueError("malformed victim receipt log")
        if log.get("removed") is True:
            raise ValueError("victim receipt contains a removed log")
        topics = log.get("topics")
        topic0 = (
            str(topics[0]).lower()
            if isinstance(topics, list) and topics
            else ""
        )
        address = str(log.get("address", "")).lower()
        alternative_changed = (
            is_v4_pool_log(log, alternative.pool)
            if alternative.pool_type == V4_TYPE
            else (
                address == alternative.pool
                and alternative_topics is not None
                and topic0 in alternative_topics
            )
        )
        if alternative_changed:
            raise ValueError("victim changes the modeled alternative pool")
        if (
            alternative.pool_type == V2_TYPE
            and address in {alternative.token0, alternative.token1}
            and topic0 == ERC20_TRANSFER_TOPIC
            and isinstance(topics, list)
            and len(topics) == 3
            and alternative.pool
            in {_indexed_address(topics[1]), _indexed_address(topics[2])}
        ):
            raise ValueError(
                "victim changes a modeled V2 alternative token balance"
            )
        if (
            alternative.pool_type == V2_TYPE
            and alternative.fee_method in DYNAMIC_V2_FEE_METHODS
            and address == alternative.pool
        ):
            raise ValueError(
                "victim emits an unexpected log from a dynamic-fee V2 "
                "alternative pool"
            )
        if source.pool_type == V4_TYPE:
            if not is_v4_pool_log(log, source.pool):
                continue
            if topic0 != V4_SWAP_TOPIC:
                raise ValueError("victim performs another source-pool state change")
            swap_logs.append(log)
            continue
        if address != source.pool:
            continue
        if topic0 in source_disallowed:
            raise ValueError("victim performs another source-pool state change")
        if source.pool_type == V2_TYPE and topic0 == V2_SYNC_TOPIC:
            sync_count += 1
        if topic0 == expected_topic:
            swap_logs.append(log)
    if len(swap_logs) != 1:
        raise ValueError(
            "expected exactly one source-pool Swap log in victim; "
            f"found {len(swap_logs)}"
        )
    if source.pool_type == V2_TYPE and sync_count != 1:
        raise ValueError(
            "expected exactly one source-pool Sync log in victim; "
            f"found {sync_count}"
        )

    data = str(swap_logs[0].get("data", ""))
    if source.pool_type == V2_TYPE:
        amount0_in = _decode_word(data, 0)
        amount1_in = _decode_word(data, 1)
        amount0_out = _decode_word(data, 2)
        amount1_out = _decode_word(data, 3)
        if token_in == source.token0:
            valid = (
                amount0_in > 0
                and amount1_in == 0
                and amount0_out == 0
                and amount1_out > 0
            )
            amount_in, amount_out = amount0_in, amount1_out
        else:
            valid = (
                amount1_in > 0
                and amount0_in == 0
                and amount1_out == 0
                and amount0_out > 0
            )
            amount_in, amount_out = amount1_in, amount0_out
    elif source.pool_type == V3_TYPE:
        amount0 = _decode_word(data, 0, signed=True)
        amount1 = _decode_word(data, 1, signed=True)
        if token_in == source.token0:
            valid = amount0 > 0 and amount1 < 0
            amount_in, amount_out = amount0, -amount1
        else:
            valid = amount1 > 0 and amount0 < 0
            amount_in, amount_out = amount1, -amount0
    else:
        amount0, amount1 = decode_v4_swap_amounts(swap_logs[0], source.pool)
        # V4's BalanceDelta is from the caller's perspective: negative is
        # paid into the pool and positive is received from it.
        if token_in == source.token0:
            valid = amount0 < 0 and amount1 > 0
            amount_in, amount_out = -amount0, amount1
        else:
            valid = amount1 < 0 and amount0 > 0
            amount_in, amount_out = -amount1, amount0
    if not valid:
        raise ValueError("victim source Swap direction does not match the sandwich")
    return {
        "amount_in": amount_in,
        "amount_out": amount_out,
        "block_number": parse_rpc_int(receipt["blockNumber"]),
    }


def resolve_direction(event: dict[str, Any]) -> tuple[str, str]:
    side_in = str(event["front_token_in"])
    side_out = str(event["front_token_out"])
    if {side_in, side_out} != {"token0", "token1"}:
        raise ValueError("front direction is not token0 -> token1 or the reverse")
    token0 = normalize_token(event["normalized_token0"])
    token1 = normalize_token(event["normalized_token1"])
    if token0 is None or token1 is None or token0 == token1:
        raise ValueError("invalid event token pair")
    return (
        (token0, token1) if side_in == "token0" else (token1, token0)
    )


def collapse_canonical_observations(
    activity: pl.DataFrame,
) -> tuple[dict[int, list[dict[str, Any]]], int]:
    """Collapse repeated creation observations onto one physical pool.

    Stage 3 deliberately keeps every matching creation log.  Backrun routes,
    however, operate on physical pools.  Consistent duplicate observations are
    merged; conflicting execution metadata remains explicit and unsupported.
    """

    grouped: dict[tuple[int, str], list[dict[str, Any]]] = defaultdict(list)
    for row in activity.iter_rows(named=True):
        event_id = int(row["event_id"])
        canonical = str(row.get("canonical_pool_key") or "")
        if not canonical:
            canonical = f"unresolved-row:{row.get('creation_row_id', len(grouped))}"
        grouped[(event_id, canonical)].append(row)

    merge_fields = [
        "pool_type",
        "token0",
        "token1",
        "candidate_pool",
        "candidate_pool_id",
        "candidate_emitter",
        "candidate_fee",
        "state_method",
        "reserve0_raw",
        "reserve1_raw",
        "active_liquidity_raw",
    ]
    rows_by_event: dict[int, list[dict[str, Any]]] = defaultdict(list)
    duplicate_observation_count = 0
    for (event_id, _), observations in sorted(grouped.items()):
        duplicate_observation_count += len(observations) - 1
        representative = dict(
            sorted(
                observations,
                key=lambda row: row.get("is_sandwiched_pool") is True,
                reverse=True,
            )[0]
        )
        conflict = False
        for field in merge_fields:
            values = {row.get(field) for row in observations if row.get(field) is not None}
            if len(values) == 1:
                representative[field] = next(iter(values))
            elif len(values) > 1:
                conflict = True
        active_values = {
            row.get("state_is_active")
            for row in observations
            if row.get("state_is_active") is not None
        }
        representative["state_is_active"] = (
            next(iter(active_values)) if len(active_values) == 1 else None
        )
        representative["is_sandwiched_pool"] = any(
            row.get("is_sandwiched_pool") is True for row in observations
        )
        representative["pool_is_valid"] = (
            True
            if any(row.get("pool_is_valid") is True for row in observations)
            else None
        )
        representative["pool_identity_resolved"] = all(
            row.get("pool_identity_resolved") is True for row in observations
        )
        representative["canonical_observation_count"] = len(observations)
        representative["execution_metadata_conflict"] = conflict
        rows_by_event[event_id].append(representative)
    return rows_by_event, duplicate_observation_count


def load_inputs(
    victim_events_path: Path,
    activity_path: Path,
    counts_path: Path,
) -> tuple[pl.DataFrame, dict[int, list[dict[str, Any]]], dict[str, int]]:
    """Load the event universe, derived only from the victim events.

    Raises when the activity or count inputs do not match it."""

    event_key = ["front_tx", "victim_tx", "back_tx"]
    victim_events = lower_columns(
        pl.read_parquet(victim_events_path),
        event_key
        + [
            "pool",
            "token0_addr",
            "token1_addr",
            "victim_sender",
            "victim_block_hash",
        ],
    )
    require_columns(
        victim_events,
        {
            *event_key,
            "sandwich_row",
            "victim_position",
            "front_block",
            "victim_block",
            "back_block",
            "front_tx_index",
            "victim_tx_index",
            "back_tx_index",
            "victim_block_hash",
            "pool",
            "swap_version",
            "token0_addr",
            "token1_addr",
            "front_token_in",
            "front_token_out",
        },
        "sandwich victim event parquet",
    )
    if victim_events.select(pl.struct(event_key).n_unique()).item() != victim_events.height:
        raise ValueError("sandwich victim event parquet has duplicate keys")
    partial_pair_count = victim_events.filter(
        pl.col("token0_addr").is_null() != pl.col("token1_addr").is_null()
    ).height
    if partial_pair_count:
        raise ValueError(
            "victim universe contains partially null token metadata"
        )
    for row in victim_events.select("pool", "swap_version").iter_rows(named=True):
        pool_is_valid = (
            is_pool_id(row["pool"])
            if str(row["swap_version"]).lower() == "v4"
            else is_address(row["pool"])
        )
        if not pool_is_valid:
            raise ValueError(
                f"invalid {row['swap_version']} source pool: {row['pool']}"
            )
    victim_events = victim_events.select(
        *event_key,
        "sandwich_row",
        "victim_position",
        pl.col("front_block").alias("event_front_block"),
        pl.col("victim_block").alias("event_victim_block"),
        pl.col("back_block").alias("event_back_block"),
        pl.col("front_tx_index").alias("event_front_tx_index"),
        pl.col("victim_tx_index").alias("event_victim_tx_index"),
        pl.col("back_tx_index").alias("event_back_tx_index"),
        "victim_block_hash",
        pl.col("pool").alias("source_pool_expected"),
        "swap_version",
        pl.col("token0_addr").alias("event_token0_addr"),
        pl.col("token1_addr").alias("event_token1_addr"),
        "front_token_in",
        "front_token_out",
    )

    activity = lower_columns(
        pl.read_parquet(activity_path),
        event_key
        + [
            "candidate_pool",
            "candidate_pool_id",
            "candidate_emitter",
            "token0",
            "token1",
            "canonical_pool_key",
            "pool",
            "token0_addr",
            "token1_addr",
            "victim_block_hash",
        ],
    )
    require_columns(
        activity,
        {
            "event_id",
            *event_key,
            "sandwich_row",
            "front_block",
            "victim_block",
            "victim_tx_index",
            "back_block",
            "snapshot_block",
            "victim_block_hash",
            "pool",
            "token0_addr",
            "token1_addr",
            "pool_type",
            "token0",
            "token1",
            "candidate_pool",
            "candidate_fee",
            "candidate_emitter",
            "canonical_pool_key",
            "is_sandwiched_pool",
            "reserve0_raw",
            "reserve1_raw",
            "active_liquidity_raw",
            "state_method",
            "state_is_active",
            "pool_is_valid",
            "pool_identity_resolved",
            "activity_inferred_from_observed_swap",
        },
        "pool activity parquet",
    )
    inferred_activity = "activity_inferred_from_observed_swap"

    # Stage 3 counts a same-block V3 source with zero baseline liquidity as
    # active because the observed front-run traversed initialized liquidity.
    # It flags this inference so Stage 4 does not model the source at baseline.
    known_zero_liquidity = pl.col("active_liquidity_raw").eq_missing(0)
    inferred_source = (
        pl.col("is_sandwiched_pool").eq_missing(True)
        & (pl.col("front_block") == pl.col("victim_block")).fill_null(False)
        & pl.col("state_method").eq_missing("v3_current_liquidity")
        & (known_zero_liquidity | pl.col("state_is_active").eq_missing(False))
    )
    inference_flag = pl.col(inferred_activity)
    invalid_inference = activity.filter(
        (inference_flag != inferred_source)
        | (
            inference_flag
            & (~known_zero_liquidity | ~pl.col("state_is_active").eq_missing(True))
        )
    )
    if invalid_inference.height:
        example = invalid_inference["event_id"][0]
        raise ValueError(
            f"Pool activity parquet {activity_path}: {inferred_activity} does not "
            f"match the same-block zero-liquidity V3 source rule for event {example}. "
            "Stage 3 (creation_and_activity_analysis/run.sh) writes this file."
        )

    signature_collision_row_count = activity.filter(
        pl.col("pool_is_valid") == False
    ).height

    counts = lower_columns(
        pl.read_parquet(counts_path),
        event_key + ["normalized_token0", "normalized_token1"],
    )
    require_columns(
        counts,
        {
            "event_id",
            *event_key,
            "front_block",
            "victim_block",
            "victim_tx_index",
            "back_block",
            "snapshot_block",
            "normalized_token0",
            "normalized_token1",
            "ab_pool_count",
            "active_ab_pool_count",
            "min_incident_pool_count",
            "active_min_incident_pool_count",
        },
        "event pool-count parquet",
    )
    if counts.select(pl.col("event_id").n_unique()).item() != counts.height:
        raise ValueError("event pool-count parquet has duplicate event IDs")
    if counts.select(pl.struct(event_key).n_unique()).item() != counts.height:
        raise ValueError("event pool-count parquet has duplicate victim keys")

    missing_count_keys = victim_events.select(event_key).join(
        counts.select(event_key), on=event_key, how="anti"
    ).height
    extra_count_keys = counts.select(event_key).join(
        victim_events.select(event_key), on=event_key, how="anti"
    ).height
    if missing_count_keys or extra_count_keys:
        raise ValueError(
            "pool-count universe disagrees with the victim events "
            f"(missing={missing_count_keys}, extra={extra_count_keys})"
        )
    events = counts.join(victim_events, on=event_key, how="inner")
    if events.height != victim_events.height:
        raise ValueError("victim-event and pool-count joins are not one-to-one")
    lineage_error = events.filter(
        (pl.col("front_block") != pl.col("event_front_block"))
        | (pl.col("victim_block") != pl.col("event_victim_block"))
        | (pl.col("back_block") != pl.col("event_back_block"))
        | (
            pl.col("victim_tx_index")
            != pl.col("event_victim_tx_index")
        )
        | (pl.col("snapshot_block") != pl.col("victim_block") - 1)
    )
    if lineage_error.height:
        example = lineage_error.select("event_id", *event_key).row(0, named=True)
        raise ValueError(f"victim snapshot lineage mismatch: {example}")

    activity_keys = activity.select("event_id", *event_key).unique()
    expected_keys = events.select("event_id", *event_key)
    missing_activity_keys = expected_keys.join(
        activity_keys, on=["event_id", *event_key], how="anti"
    ).height
    extra_activity_keys = activity_keys.join(
        expected_keys, on=["event_id", *event_key], how="anti"
    ).height
    if extra_activity_keys:
        raise ValueError(
            "pool activity event mapping disagrees with victim events/counts "
            f"(missing={missing_activity_keys}, extra={extra_activity_keys})"
        )

    activity_meta = activity.select(
        "event_id",
        *event_key,
        "sandwich_row",
        "front_block",
        "victim_block",
        "victim_tx_index",
        "back_block",
        "snapshot_block",
        "pool",
        "token0_addr",
        "token1_addr",
        "victim_block_hash",
    ).unique()
    if activity_meta.height != activity_keys.height:
        raise ValueError("pool activity contains conflicting event metadata")
    activity_meta = activity_meta.join(
        events.select(
            "event_id",
            *event_key,
            "sandwich_row",
            "front_block",
            "victim_block",
            "victim_tx_index",
            "back_block",
            "snapshot_block",
            "source_pool_expected",
            "event_token0_addr",
            "event_token1_addr",
            "victim_block_hash",
        ),
        on=["event_id", *event_key],
        how="inner",
        suffix="_expected",
    )
    activity_lineage_error = activity_meta.filter(
        (pl.col("sandwich_row") != pl.col("sandwich_row_expected"))
        | (pl.col("front_block") != pl.col("front_block_expected"))
        | (pl.col("victim_block") != pl.col("victim_block_expected"))
        | (
            pl.col("victim_tx_index")
            != pl.col("victim_tx_index_expected")
        )
        | (pl.col("back_block") != pl.col("back_block_expected"))
        | (pl.col("snapshot_block") != pl.col("snapshot_block_expected"))
        | (pl.col("pool") != pl.col("source_pool_expected"))
        | (
            pl.col("victim_block_hash")
            != pl.col("victim_block_hash_expected")
        )
        | (
            pl.col("event_token0_addr").is_not_null()
            & (
                (pl.col("token0_addr") != pl.col("event_token0_addr"))
                | (pl.col("token1_addr") != pl.col("event_token1_addr"))
            )
        )
    )
    if activity_lineage_error.height:
        example = activity_lineage_error.select("event_id", *event_key).row(
            0, named=True
        )
        raise ValueError(f"pool activity lineage mismatch: {example}")

    events = events.sort("event_id")
    victim_event_count = events.height
    events = events.filter(pl.col("front_block") == pl.col("victim_block"))
    excluded_cross_block_event_count = victim_event_count - events.height

    for event in events.iter_rows(named=True):
        try:
            validate_event_token_metadata(event)
        except ValueError as exc:
            raise ValueError(
                f"event {event['event_id']} token metadata mismatch: {exc}"
            ) from exc

    recovered_pair_count = events.filter(
        pl.col("event_token0_addr").is_null()
        & pl.col("event_token1_addr").is_null()
    ).height
    selected_ids = events.select("event_id")
    activity = activity.join(selected_ids, on="event_id", how="semi")
    selected_signature_collision_row_count = activity.filter(
        pl.col("pool_is_valid") == False
    ).height
    activity = exclude_proven_non_pools(activity)
    rows_by_event, duplicate_observation_count = collapse_canonical_observations(
        activity
    )

    selection = {
        "sandwich_victim_event_count": victim_events.height,
        "excluded_cross_block_event_count": excluded_cross_block_event_count,
        "selected_event_count": events.height,
        "events_using_stage3_recovered_token_pair": recovered_pair_count,
        "events_without_activity_rows": missing_activity_keys,
        "proven_signature_collision_rows_excluded": signature_collision_row_count,
        "selected_signature_collision_rows_excluded": (
            selected_signature_collision_row_count
        ),
        "selected_duplicate_creation_observations_collapsed": (
            duplicate_observation_count
        ),
    }
    return events, rows_by_event, selection

def pool_identifier(row: dict[str, Any]) -> str | None:
    candidate = normalize_address(row.get("candidate_pool"))
    if is_address(candidate) or is_pool_id(candidate):
        return candidate
    candidate_id = normalize_address(row.get("candidate_pool_id"))
    return candidate_id if is_pool_id(candidate_id) else None


def build_contexts(
    events: pl.DataFrame,
    rows_by_event: dict[int, list[dict[str, Any]]],
) -> dict[int, dict[str, Any]]:
    contexts: dict[int, dict[str, Any]] = {}
    for event in events.iter_rows(named=True):
        event_id = int(event["event_id"])
        rows = rows_by_event.get(event_id, [])
        errors: list[str] = []
        for row in rows:
            if (
                str(row["front_tx"]) != str(event["front_tx"])
                or str(row["victim_tx"]) != str(event["victim_tx"])
                or str(row["back_tx"]) != str(event["back_tx"])
                or int(row["snapshot_block"]) != int(event["snapshot_block"])
            ):
                errors.append("pool activity lineage mismatch")
                break

        sources = [row for row in rows if row.get("is_sandwiched_pool") is True]
        source = sources[0] if len(sources) == 1 else None
        if len(sources) != 1:
            errors.append(f"expected one sandwiched source pool; found {len(sources)}")
        if source is not None:
            expected_pool = normalize_address(event.get("source_pool_expected"))
            actual_pool = pool_identifier(source)
            if (
                (is_address(expected_pool) or is_pool_id(expected_pool))
                and actual_pool != expected_pool
            ):
                errors.append("sandwiched source pool disagrees with the victim events")

        pair = {
            normalize_token(event["normalized_token0"]),
            normalize_token(event["normalized_token1"]),
        }
        if None in pair or len(pair) != 2:
            errors.append("invalid event token pair")
        pair_rows = []
        for row in rows:
            row_pair = {normalize_token(row.get("token0")), normalize_token(row.get("token1"))}
            if row_pair != pair:
                errors.append("activity row token pair disagrees with event")
            else:
                pair_rows.append(row)

        unknown_activity = sum(row.get("state_is_active") is None for row in rows)
        invalid_identity = sum(
            row.get("pool_is_valid") is not True
            or row.get("pool_identity_resolved") is not True
            or row.get("canonical_pool_key") is None
            or row.get("execution_metadata_conflict") is True
            for row in rows
        )
        active_rows = [row for row in pair_rows if row.get("state_is_active") is True]
        active_alternatives = [
            row for row in active_rows if row.get("is_sandwiched_pool") is not True
        ]
        expected_active = event.get("active_ab_pool_count")
        if expected_active is None:
            errors.append("active A-B pool count is unresolved")
        elif unknown_activity == 0 and len(active_rows) != int(expected_active):
            errors.append("active activity rows disagree with active A-B pool count")
        coverage_complete = (
            not errors
            and unknown_activity == 0
            and invalid_identity == 0
            and expected_active is not None
        )
        contexts[event_id] = {
            "source": source,
            "rows": rows,
            "active_alternatives": active_alternatives,
            "active_alternative_count": len(active_alternatives),
            "supported_active_alternative_count": sum(
                execution_model_supported(row) for row in active_alternatives
            ),
            "unsupported_active_alternative_count": sum(
                not execution_model_supported(row) for row in active_alternatives
            ),
            "unknown_activity_pool_count": unknown_activity,
            "invalid_identity_pool_count": invalid_identity,
            "coverage_complete": coverage_complete,
            "input_error": "; ".join(dict.fromkeys(errors)) or None,
        }
    return contexts


def build_rpc_calls(
    events: pl.DataFrame,
    contexts: dict[int, dict[str, Any]],
) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = [
        {"key": ("chain_id",), "method": "eth_chainId", "params": []}
    ]
    receipts: set[str] = set()
    v3_states: set[tuple[str, int]] = set()
    v4_states: set[tuple[str, int]] = set()
    v2_rows: dict[tuple[Any, ...], dict[str, Any]] = {}
    for event in events.iter_rows(named=True):
        for column in ("front_tx", "victim_tx", "back_tx"):
            receipts.add(str(event[column]).lower())
        context = contexts[int(event["event_id"])]
        rows = [context["source"], *context["active_alternatives"]]
        for row in rows:
            if row is None or not execution_model_supported(row):
                continue
            if row["pool_type"] == V2_TYPE:
                for call in fee_rpc_calls(row):
                    v2_rows[call["key"]] = call
            elif row["pool_type"] == V3_TYPE:
                v3_states.add(
                    (str(row["candidate_pool"]).lower(), int(row["snapshot_block"]))
                )
            elif row["pool_type"] == V4_TYPE:
                pool_id = str(
                    row.get("candidate_pool_id") or row["candidate_pool"]
                ).lower()
                v4_states.add((pool_id, int(row["snapshot_block"])))
                receipts.add(str(row["creation_tx_hash"]).lower())
    calls.extend(v2_rows.values())
    for pool, block in sorted(v3_states):
        calls.extend(
            [
                {
                    "key": ("slot0", pool, block),
                    "method": "eth_call",
                    "params": [{"to": pool, "data": SLOT0_SELECTOR}, hex(block)],
                },
                {
                    "key": ("tick_spacing", pool, block),
                    "method": "eth_call",
                    "params": [
                        {"to": pool, "data": TICK_SPACING_SELECTOR},
                        hex(block),
                    ],
                },
            ]
        )
    for pool_id, block in sorted(v4_states):
        calls.extend(
            [
                v4_state_call("slot0", pool_id, block),
                v4_state_call("liquidity", pool_id, block),
            ]
        )
    for tx_hash in sorted(receipts):
        calls.append(
            {
                "key": ("receipt", tx_hash),
                "method": "eth_getTransactionReceipt",
                "params": [tx_hash],
            }
        )
    return list({call["key"]: call for call in calls}.values())


def unsupported_reason(row: dict[str, Any], role: str) -> str:
    pool_type = row.get("pool_type")
    if (
        pool_type == V3_TYPE
        and normalize_address(row.get("candidate_emitter"))
        != UNISWAP_V3_FACTORY
    ):
        return f"{role} V3 factory is not verified for the execution model"
    if pool_type == V4_TYPE:
        return (
            f"{role} Uniswap V4 metadata is not eligible for the "
            "hookless static-fee model"
        )
    return f"{role} pool execution is unsupported: {pool_type}"


def evaluate_route(
    event: dict[str, Any],
    context: dict[str, Any],
    alternative_row: dict[str, Any],
    timing: dict[str, Any],
    rpc: dict[tuple[Any, ...], dict[str, Any]],
) -> dict[str, Any]:
    source_row = context["source"]
    base: dict[str, Any] = {
        "event_id": int(event["event_id"]),
        "front_tx": event["front_tx"],
        "victim_tx": event["victim_tx"],
        "back_tx": event["back_tx"],
        "front_block": int(event["front_block"]),
        "victim_block": int(event["victim_block"]),
        "back_block": int(event["back_block"]),
        "snapshot_block": int(event["snapshot_block"]),
        "normalized_token0": event["normalized_token0"],
        "normalized_token1": event["normalized_token1"],
        "front_victim_timing": timing.get("front_victim_timing"),
        "baseline_front_treatment": timing.get("baseline_front_treatment"),
        "source_pool": pool_identifier(source_row) if source_row else None,
        "source_pool_type": source_row.get("pool_type") if source_row else None,
        "source_state_method": source_row.get("state_method") if source_row else None,
        "alternative_pool": pool_identifier(alternative_row),
        "alternative_pool_type": alternative_row.get("pool_type"),
        "alternative_state_method": alternative_row.get("state_method"),
        "route_error": None,
    }
    try:
        if context["input_error"] is not None:
            raise ValueError(f"input coverage error: {context['input_error']}")
        if timing["timing_error"] is not None:
            raise ValueError(f"receipt timing error: {timing['timing_error']}")
        if source_row is None:
            raise ValueError("sandwiched source pool is unavailable")
        if (
            source_row["activity_inferred_from_observed_swap"] is True
            or source_row.get("state_is_active") is not True
        ):
            # An inferred source was active during the front-run, but its
            # zero-liquidity baseline cannot be modeled.
            raise ValueError("sandwiched source pool is inactive at the baseline")
        if not execution_model_supported(source_row):
            raise ValueError(unsupported_reason(source_row, "source"))
        if not execution_model_supported(alternative_row):
            raise ValueError(unsupported_reason(alternative_row, "alternative"))

        token_a, token_b = resolve_direction(event)
        source_pre = make_pool_state(source_row, rpc)
        alternative_pre = make_pool_state(alternative_row, rpc)
        if {source_pre.token0, source_pre.token1} != {token_a, token_b}:
            raise ValueError("source tokens do not match event pair")
        if {alternative_pre.token0, alternative_pre.token1} != {token_a, token_b}:
            raise ValueError("alternative tokens do not match event pair")

        victim_swap = source_swap_from_receipt(
            event, source_pre, alternative_pre, rpc, token_a
        )
        if victim_swap["block_number"] != int(event["victim_block"]):
            raise ValueError("victim Swap block disagrees with victim_block")
        victim_amount = int(victim_swap["amount_in"])
        source_post = clone_pool(source_pre)
        victim_result = source_post.apply_swap_result(victim_amount, token_a)
        victim_out = victim_result.amount_out
        if victim_out <= 0:
            raise ValueError("counterfactual victim quote produced zero output")

        post = optimize_cycle(alternative_pre, source_post, token_a, token_b)
        post_profit = int(post["gross_profit"])

        pre: dict[str, int | float] | None
        try:
            pre = optimize_cycle(alternative_pre, source_pre, token_a, token_b)
            pre_profit: int | None = int(pre["gross_profit"])
            pre_optimization_status = (
                "positive_witness"
                if pre_profit > 0
                else "certified_no_gross_arb"
            )
        except NoExactInputWitness:
            pre = None
            pre_profit = None
            pre_optimization_status = (
                "inconclusive_positive_marginal_no_witness"
            )

        concentrated_route = bool(
            {source_pre.pool_type, alternative_pre.pool_type}
            & {V3_TYPE, V4_TYPE}
        )
        pre_witness_post_profit: int | None = None
        if concentrated_route and pre is not None and pre_profit > 0:
            replay = evaluate_cycle_at_input(
                alternative_pre,
                source_post,
                token_a,
                token_b,
                int(pre["optimal_input"]),
            )
            pre_witness_post_profit = int(replay["gross_profit"])
            # The replay is another exact post-victim witness. Retain it when
            # it improves on the heuristic concentrated-liquidity search.
            if pre_witness_post_profit > post_profit:
                post.update(replay)
                post_profit = pre_witness_post_profit

        pre_alt_after = clone_pool(alternative_pre)
        pre_source_after = clone_pool(source_pre)
        pre_crossed_count: int | None = None if pre is None else 0
        if pre is not None and int(pre["optimal_input"]) > 0:
            pre_alt_result = pre_alt_after.apply_swap_result(
                int(pre["optimal_input"]), token_a
            )
            pre_source_result = pre_source_after.apply_swap_result(
                pre_alt_result.amount_out, token_b
            )
            pre_crossed_count = (
                pre_alt_result.initialized_ticks_crossed
                + pre_source_result.initialized_ticks_crossed
            )

        post_alt_after = clone_pool(alternative_pre)
        post_source_after = clone_pool(source_post)
        post_arb_crossed_count = 0
        if int(post["optimal_input"]) > 0:
            post_alt_result = post_alt_after.apply_swap_result(
                int(post["optimal_input"]), token_a
            )
            post_source_result = post_source_after.apply_swap_result(
                post_alt_result.amount_out, token_b
            )
            post_arb_crossed_count = (
                post_alt_result.initialized_ticks_crossed
                + post_source_result.initialized_ticks_crossed
            )
        pre_crossed = (
            pre_crossed_count > 0 if pre_crossed_count is not None else None
        )
        post_crossed_count = (
            victim_result.initialized_ticks_crossed + post_arb_crossed_count
        )
        post_crossed = post_crossed_count > 0

        gross_weth, conversion = to_weth_wei(
            post_profit, token_a, token_b, source_pre
        )
        gas_units, gas_category, gas_method = route_gas_units(
            source_pre.pool_type,
            alternative_pre.pool_type,
        )
        victim_gas_price = timing["victim_effective_gas_price_wei"]
        gas_price = victim_gas_price + 1 if victim_gas_price is not None else None
        gas_cost = gas_units * gas_price if gas_price is not None else None
        net_weth = (
            gross_weth - gas_cost
            if gross_weth is not None and gas_cost is not None
            else None
        )
        if conversion == "source_midprice":
            confidence = "weth_conversion_approximate"
        else:
            confidence = "high_with_stated_assumptions"
        flags = ["fee_on_transfer_or_nonstandard_token_unknown"]
        if pre is None:
            flags.append("pre_optimization_inconclusive")
        if V2_TYPE in {source_pre.pool_type, alternative_pre.pool_type}:
            flags.append("v2_fee_exact_factory_getter_or_runtime")
        if {source_pre.pool_type, alternative_pre.pool_type} & {
            V3_TYPE,
            V4_TYPE,
        }:
            flags.append("exact_initialized_tick_traversal")
        if source_pre.uses_native_eth or alternative_pre.uses_native_eth:
            flags.append("v4_native_eth_normalized_to_weth_1_to_1")
        base.update(
            {
                "victim_token_in": token_a,
                "victim_token_out": token_b,
                "victim_amount_in_raw": victim_amount,
                "victim_amount_method": "victim_receipt_source_swap_log",
                "source_victim_fee_ppm": source_pre.fee_for(token_a),
                "source_backrun_fee_ppm": source_pre.fee_for(token_b),
                "alternative_backrun_fee_ppm": alternative_pre.fee_for(token_a),
                "source_fee_method": source_pre.fee_method,
                "alternative_fee_method": alternative_pre.fee_method,
                "counterfactual_victim_amount_out_raw": victim_out,
                "pre_optimization_status": pre_optimization_status,
                "pre_optimal_input_raw": (
                    int(pre["optimal_input"]) if pre is not None else None
                ),
                "pre_cycle_output_raw": (
                    int(pre["cycle_output"]) if pre is not None else None
                ),
                "pre_gross_profit_raw": pre_profit,
                "pre_witness_post_gross_profit_raw": (
                    pre_witness_post_profit
                ),
                "post_optimal_input_raw": int(post["optimal_input"]),
                "post_cycle_output_raw": int(post["cycle_output"]),
                "post_gross_profit_raw": post_profit,
                "victim_incremental_gross_profit_raw": (
                    post_profit - pre_profit
                    if pre_profit is not None
                    else None
                ),
                "arb_classification": classify_route(
                    pre_profit,
                    post_profit,
                    concentrated=concentrated_route,
                    pre_witness_post_profit=pre_witness_post_profit,
                ),
                "profitable_gross": post_profit > 0,
                "victim_created_gross_arb": (
                    pre_profit <= 0 < post_profit
                    if pre_profit is not None
                    else None
                ),
                "pre_arb_initialized_tick_crossed": pre_crossed,
                "post_path_initialized_tick_crossed": post_crossed,
                "victim_initialized_ticks_crossed": (
                    victim_result.initialized_ticks_crossed
                ),
                "pre_arb_initialized_ticks_crossed": pre_crossed_count,
                "post_arb_initialized_ticks_crossed": post_arb_crossed_count,
                "model_confidence": confidence,
                "weth_conversion_method": conversion,
                "post_gross_profit_weth_wei": gross_weth,
                "post_gross_profit_eth": (
                    gross_weth / 1e18 if gross_weth is not None else None
                ),
                "observed_victim_effective_gas_price_wei": victim_gas_price,
                "observed_victim_gas_used": timing["victim_gas_used"],
                "assumed_arb_gas_price_wei": gas_price,
                "assumed_arb_gas_price_method": ARB_GAS_PRICE_METHOD,
                "assumed_arb_gas_units": gas_units,
                "assumed_arb_gas_category": gas_category,
                "assumed_arb_gas_method": gas_method,
                "estimated_gas_cost_wei": gas_cost,
                "estimated_gas_cost_eth": (
                    gas_cost / 1e18 if gas_cost is not None else None
                ),
                "post_net_profit_weth_wei": net_weth,
                "post_net_profit_eth": (
                    net_weth / 1e18 if net_weth is not None else None
                ),
                "profitable_after_estimated_gas": (
                    net_weth > 0 if net_weth is not None else None
                ),
                "quote_method": (
                    "v2_exact_integer"
                    if source_pre.pool_type == alternative_pre.pool_type == V2_TYPE
                    else "concentrated_liquidity_exact_initialized_tick_traversal"
                ),
                "quality_flags": flags,
            }
        )
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        base["route_error"] = str(exc)
    return base


def frame_from_records(records: list[dict[str, Any]]) -> pl.DataFrame:
    if not records:
        return pl.DataFrame()

    # ERC-20 raw amounts are uint256 values and can exceed Polars' Int128.
    # Decimal strings preserve them exactly in Parquet instead of silently
    # coercing an otherwise modeled result to null.
    serialized = [
        {
            key: (
                str(value)
                if key in RAW_INT_COLUMNS and value is not None
                else value
            )
            for key, value in record.items()
        }
        for record in records
    ]
    overrides = {
        column: pl.String
        for column in RAW_INT_COLUMNS
        if any(column in record for record in records)
    }
    return pl.DataFrame(
        serialized,
        infer_schema_length=None,
        schema_overrides=overrides,
        strict=False,
    )


def build_event_records(
    events: pl.DataFrame,
    contexts: dict[int, dict[str, Any]],
    timings: dict[int, dict[str, Any]],
    route_records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    routes_by_event: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for route in route_records:
        routes_by_event[int(route["event_id"])].append(route)

    records: list[dict[str, Any]] = []
    for event in events.iter_rows(named=True):
        event_id = int(event["event_id"])
        context = contexts[event_id]
        timing = timings[event_id]
        routes = routes_by_event[event_id]
        modeled = [route for route in routes if route["route_error"] is None]
        gross = [route for route in modeled if route["profitable_gross"]]
        gas_positive = [
            route
            for route in modeled
            if route["profitable_after_estimated_gas"] is True
        ]
        source = context["source"]
        source_state = source.get("state_is_active") if source is not None else None
        source_activity_inferred = (
            source["activity_inferred_from_observed_swap"] if source is not None else False
        )
        source_active = source_state is True and source_activity_inferred is not True
        source_supported = bool(source and execution_model_supported(source))
        complete_model_coverage = (
            context["coverage_complete"]
            and timing["timing_error"] is None
            and source_active
            and source_supported
            and len(modeled) == context["active_alternative_count"]
        )

        if gas_positive:
            result = "backrun_profitable_after_estimated_gas"
        elif gross:
            if any(route["post_net_profit_weth_wei"] is None for route in gross):
                result = "gross_profitable_gas_not_evaluable"
            else:
                result = "gross_profitable_but_not_after_estimated_gas"
        elif context["input_error"] is not None:
            result = "inconclusive_input_coverage"
        elif timing["timing_error"] is not None:
            result = "inconclusive_receipt_timing"
        elif source_state is None:
            result = "inconclusive_source_activity"
        elif (
            source_state is False
            or source_activity_inferred is True
        ):
            # Counted as active from the same-block front-run, but its
            # baseline state has zero current-range liquidity: not modeled.
            result = "source_inactive_at_baseline"
        elif context["active_alternative_count"] == 0:
            result = "no_other_active_ab_pool"
        elif not source_supported:
            result = "inconclusive_unsupported_source_protocol"
        elif not complete_model_coverage:
            result = "inconclusive_route_or_unsupported_protocol"
        else:
            result = "no_gross_profitable_direct_ab_backrun"

        best_gross = max(
            modeled,
            key=lambda row: row["post_gross_profit_raw"],
            default=None,
        )
        best_net = max(
            (
                route["post_net_profit_weth_wei"]
                for route in modeled
                if route["post_net_profit_weth_wei"] is not None
            ),
            default=None,
        )
        records.append(
            {
                "event_id": event_id,
                "front_tx": event["front_tx"],
                "victim_tx": event["victim_tx"],
                "back_tx": event["back_tx"],
                "front_block": int(event["front_block"]),
                "victim_block": int(event["victim_block"]),
                "back_block": int(event["back_block"]),
                "snapshot_block": int(event["snapshot_block"]),
                "normalized_token0": event["normalized_token0"],
                "normalized_token1": event["normalized_token1"],
                "front_victim_timing": timing.get("front_victim_timing"),
                "baseline_front_treatment": timing.get(
                    "baseline_front_treatment"
                ),
                "timing_error": timing.get("timing_error"),
                "ab_pool_count": event.get("ab_pool_count"),
                "active_ab_pool_count": event.get("active_ab_pool_count"),
                "active_alternative_pool_count": context[
                    "active_alternative_count"
                ],
                "supported_active_alternative_count": context[
                    "supported_active_alternative_count"
                ],
                "unsupported_active_alternative_count": context[
                    "unsupported_active_alternative_count"
                ],
                "unknown_activity_pool_count": context[
                    "unknown_activity_pool_count"
                ],
                "invalid_identity_pool_count": context[
                    "invalid_identity_pool_count"
                ],
                "input_error": context["input_error"],
                "source_active_at_baseline": source_state,
                "source_execution_supported": source_supported,
                "routes_attempted": len(routes),
                "routes_modeled": len(modeled),
                "route_error_count": len(routes) - len(modeled),
                "all_active_alternatives_modeled": complete_model_coverage,
                "any_potential_gross_backrun": bool(gross),
                "any_potential_after_estimated_gas": bool(gas_positive),
                "victim_created_gross_arb_route_count": sum(
                    route["victim_created_gross_arb"] is True
                    for route in modeled
                ),
                "event_result": result,
                "best_alternative_pool": (
                    best_gross["alternative_pool"]
                    if best_gross is not None
                    else None
                ),
                "best_arb_classification": (
                    best_gross["arb_classification"]
                    if best_gross is not None
                    else None
                ),
                "best_model_confidence": (
                    best_gross["model_confidence"]
                    if best_gross is not None
                    else None
                ),
                "best_post_gross_profit_raw": (
                    best_gross["post_gross_profit_raw"]
                    if best_gross is not None
                    else None
                ),
                "best_post_gross_profit_weth_wei": (
                    best_gross["post_gross_profit_weth_wei"]
                    if best_gross is not None
                    else None
                ),
                "best_post_net_profit_weth_wei": best_net,
            }
        )
    return records


def summarize_by_pool_count(events: pl.DataFrame) -> pl.DataFrame:
    return (
        events.group_by("baseline_front_treatment", "active_ab_pool_count")
        .agg(
            pl.len().alias("case_count"),
            (pl.col("active_alternative_pool_count") > 0)
            .sum()
            .alias("case_count_with_active_alternative"),
            (pl.col("routes_modeled") > 0).sum().alias("modelable_case_count"),
            pl.col("any_potential_gross_backrun")
            .sum()
            .alias("gross_profitable_case_count"),
            pl.col("any_potential_after_estimated_gas")
            .sum()
            .alias("gas_profitable_case_count"),
            (
                pl.col("event_result")
                == "no_gross_profitable_direct_ab_backrun"
            )
            .sum()
            .alias("conclusive_no_gross_case_count"),
            pl.col("event_result")
            .str.starts_with("inconclusive")
            .sum()
            .alias("inconclusive_case_count"),
        )
        .sort("baseline_front_treatment", "active_ab_pool_count")
    )


def headline_counts(events: pl.DataFrame) -> dict[str, int]:
    return {
        "event_count": events.height,
        "events_with_modelable_route": int((events["routes_modeled"] > 0).sum()),
        "events_with_gross_profitable_route": int(
            events["any_potential_gross_backrun"].sum()
        ),
        "events_with_gas_profitable_route": int(
            events["any_potential_after_estimated_gas"].sum()
        ),
        "events_with_complete_model_coverage": int(
            events["all_active_alternatives_modeled"].sum()
        ),
    }


def write_outputs(
    routes: pl.DataFrame,
    events: pl.DataFrame,
    counts: pl.DataFrame,
    summary: dict[str, Any],
    args: argparse.Namespace,
) -> None:
    for path in (
        args.routes_output,
        args.events_output,
        args.counts_output,
        args.summary_output,
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
    routes.write_parquet(args.routes_output, compression="zstd")
    events.write_parquet(args.events_output, compression="zstd")
    counts.write_parquet(args.counts_output, compression="zstd")
    args.summary_output.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n"
    )


def main() -> None:
    args = parse_args()
    events, rows_by_event, selection = load_inputs(
        args.victim_events,
        args.pool_activity,
        args.pool_counts,
    )
    contexts = build_contexts(events, rows_by_event)
    calls = build_rpc_calls(events, contexts)
    print(
        f"Victim events: {events.height:,}; RPC calls: {len(calls):,}",
        flush=True,
    )
    rpc = run_rpc_calls(
        args.rpc_url,
        calls,
        args.batch_size,
        args.workers,
        "historical backrun inputs",
    )
    chain_value, chain_error = rpc_result(rpc[("chain_id",)])
    if chain_error is not None or parse_rpc_int(chain_value) != 1:
        raise RuntimeError("RPC is not Ethereum mainnet")

    timings: dict[int, dict[str, Any]] = {}
    route_jobs: list[
        tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]
    ] = []
    for event in events.iter_rows(named=True):
        event_id = int(event["event_id"])
        timing = validate_timing(event, rpc)
        timings[event_id] = timing
        context = contexts[event_id]
        for alternative in context["active_alternatives"]:
            route_jobs.append((event, context, alternative, timing))

    route_records_by_index: dict[int, dict[str, Any]] = {}
    pending = list(enumerate(route_jobs))
    tick_rpc_call_count = 0
    tick_rpc_round_count = 0
    while pending:
        missing_calls: dict[tuple[Any, ...], dict[str, Any]] = {}
        still_pending: list[
            tuple[
                int,
                tuple[
                    dict[str, Any],
                    dict[str, Any],
                    dict[str, Any],
                    dict[str, Any],
                ],
            ]
        ] = []
        for index, (event, context, alternative, timing) in pending:
            try:
                route_records_by_index[index] = evaluate_route(
                    event,
                    context,
                    alternative,
                    timing,
                    rpc,
                )
            except MissingHistoricalRpcCall as exc:
                missing_calls[exc.call["key"]] = exc.call
                still_pending.append(
                    (index, (event, context, alternative, timing))
                )
        if not still_pending:
            break
        if not missing_calls:
            raise RuntimeError(
                "concentrated-liquidity routes stalled without requesting tick data"
            )
        tick_rpc_round_count += 1
        fetched = run_rpc_calls(
            args.rpc_url,
            list(missing_calls.values()),
            args.batch_size,
            args.workers,
            f"historical concentrated-liquidity ticks round {tick_rpc_round_count}",
        )
        rpc.update(fetched)
        tick_rpc_call_count += len(fetched)
        pending = still_pending
        if tick_rpc_round_count > 4_096:
            raise RuntimeError(
                "historical concentrated-liquidity tick loading exceeded "
                "4,096 rounds"
            )

    route_records = [
        route_records_by_index[index] for index in range(len(route_jobs))
    ]

    event_records = build_event_records(
        events, contexts, timings, route_records
    )
    route_frame = frame_from_records(route_records)
    event_frame = frame_from_records(event_records)
    count_frame = summarize_by_pool_count(event_frame)
    summary = {
        "method": (
            "same-block front/victim events only; end of victim_block-1, then "
            "exact victim source Swap input only, then optimized direct "
            "alternative A->B and source B->A cycle"
        ),
        "inputs": {
            "sandwich_victim_events": input_record(args.victim_events),
            "pool_activity": input_record(args.pool_activity),
            "pool_counts": input_record(args.pool_counts),
        },
        "selection": selection,
        "event_count": event_frame.height,
        "route_attempt_count": route_frame.height,
        "historical_tick_rpc_calls": tick_rpc_call_count,
        "historical_tick_rpc_rounds": tick_rpc_round_count,
        "modeled_route_count": int(
            route_frame["route_error"].is_null().sum()
        ) if route_frame.height else 0,
        "event_results": dict(Counter(event_frame["event_result"].to_list())),
        "route_errors": dict(
            Counter(
                value
                for value in route_frame["route_error"].to_list()
                if value is not None
            )
        ) if route_frame.height else {},
        "timing_counts": dict(
            Counter(
                value
                for value in event_frame["baseline_front_treatment"].to_list()
                if value is not None
            )
        ),
        "headline_counts": headline_counts(event_frame),
        "assumptions": {
            "cohort": "front_block equals victim_block",
            "baseline": "end of victim_block - 1 for every source and alternative",
            "same_block": "the observed frontrun is omitted",
            "victim": "exact source-pool Swap input decoded from the victim receipt",
            "token_pair": (
                "Stage 3 normalized pair; the victim event pair checked when both values exist"
            ),
            "route": "direct alternative A->B followed by post-victim source B->A",
            "v2_fee": (
                "exact verified factory/runtime fee or protocol-specific "
                "historical getter; otherwise the route is not modeled and records route_error"
            ),
            "v3": (
                "exact integer swap steps with historical tickBitmap/ticks "
                "reads and initialized-tick liquidity updates"
            ),
            "v4": (
                "hookless static-fee pools only; Initialize identity plus "
                "historical StateView slot0/liquidity/bitmap/tick reads, "
                "including direction-specific protocol fees"
            ),
            "v4_native_eth": "normalized to WETH at a 1:1 value ratio",
            "unsupported": (
                "hooked/dynamic-fee V4 and other execution models are "
                "inconclusive"
            ),
            "gas": (
                "150,000 gas for V2/V2; 200,000 for V2/V3; 250,000 for "
                "V3/V3 or any V4 route, multiplied by a gas price equal to "
                "the victim transaction's effective gas price plus 1 wei"
            ),
            "gas_price_method": ARB_GAS_PRICE_METHOD,
        },
    }
    write_outputs(route_frame, event_frame, count_frame, summary, args)
    print(json.dumps(summary["headline_counts"], sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
