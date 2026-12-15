"""Exact concentrated-liquidity swap math shared by Uniswap V3 and V4.

The formulas and rounding directions mirror the corresponding Uniswap Core
``TickMath``, ``SqrtPriceMath``, ``SwapMath``, and ``TickBitmap`` libraries.
Pool-specific code only has to supply historical bitmap words and the
``liquidityNet`` value for initialized ticks.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Protocol


Q96 = 1 << 96
FEE_DENOMINATOR = 1_000_000
MIN_TICK = -887_272
MAX_TICK = 887_272
MIN_SQRT_RATIO = 4_295_128_739
MAX_SQRT_RATIO = 1_461_446_703_485_210_103_287_273_052_203_988_822_378_723_970_342
UINT256_MASK = (1 << 256) - 1


class TickData(Protocol):
    """Historical initialized-tick data needed by the swap loop."""

    def bitmap_word(self, word_position: int) -> int: ...

    def liquidity_net(self, tick: int) -> int: ...


@dataclass(frozen=True)
class SwapResult:
    amount_out: int
    amount_in_consumed: int
    fee_amount: int
    initialized_ticks_crossed: int


def div_rounding_up(numerator: int, denominator: int) -> int:
    if denominator <= 0:
        raise ValueError("division denominator must be positive")
    return (numerator + denominator - 1) // denominator


def get_sqrt_ratio_at_tick(tick: int) -> int:
    """Return ``sqrt(1.0001**tick) * 2**96`` with TickMath rounding."""

    if not MIN_TICK <= tick <= MAX_TICK:
        raise ValueError(f"tick {tick} is outside the supported range")
    absolute = -tick if tick < 0 else tick
    ratio = (
        0xFFFCB933BD6FAD37AA2D162D1A594001
        if absolute & 0x1
        else 0x100000000000000000000000000000000
    )
    constants = (
        (0x2, 0xFFF97272373D413259A46990580E213A),
        (0x4, 0xFFF2E50F5F656932EF12357CF3C7FDCC),
        (0x8, 0xFFE5CACA7E10E4E61C3624EAA0941CD0),
        (0x10, 0xFFCB9843D60F6159C9DB58835C926644),
        (0x20, 0xFF973B41FA98C081472E6896DFB254C0),
        (0x40, 0xFF2EA16466C96A3843EC78B326B52861),
        (0x80, 0xFE5DEE046A99A2A811C461F1969C3053),
        (0x100, 0xFCBE86C7900A88AEDCFFC83B479AA3A4),
        (0x200, 0xF987A7253AC413176F2B074CF7815E54),
        (0x400, 0xF3392B0822B70005940C7A398E4B70F3),
        (0x800, 0xE7159475A2C29B7443B29C7FA6E889D9),
        (0x1000, 0xD097F3BDFD2022B8845AD8F792AA5825),
        (0x2000, 0xA9F746462D870FDF8A65DC1F90E061E5),
        (0x4000, 0x70D869A156D2A1B890BB3DF62BAF32F7),
        (0x8000, 0x31BE135F97D08FD981231505542FCFA6),
        (0x10000, 0x9AA508B5B7A84E1C677DE54F3E99BC9),
        (0x20000, 0x5D6AF8DEDB81196699C329225EE604),
        (0x40000, 0x2216E584F5FA1EA926041BEDFE98),
        (0x80000, 0x48A170391F7DC42444E8FA2),
    )
    for mask, multiplier in constants:
        if absolute & mask:
            ratio = (ratio * multiplier) >> 128
    if tick > 0:
        ratio = UINT256_MASK // ratio
    # Convert Q128.128 to Q64.96, rounding up exactly as TickMath does.
    return (ratio >> 32) + (1 if ratio & ((1 << 32) - 1) else 0)


def get_tick_at_sqrt_ratio(sqrt_price_x96: int) -> int:
    """Inverse TickMath lookup; binary search is exact and easy to audit."""

    if not MIN_SQRT_RATIO <= sqrt_price_x96 < MAX_SQRT_RATIO:
        raise ValueError("sqrt price is outside the supported TickMath range")
    low, high = MIN_TICK, MAX_TICK
    while low < high:
        middle = (low + high + 1) // 2
        if get_sqrt_ratio_at_tick(middle) <= sqrt_price_x96:
            low = middle
        else:
            high = middle - 1
    return low


def amount0_delta(
    sqrt_ratio_a_x96: int,
    sqrt_ratio_b_x96: int,
    liquidity: int,
    round_up: bool,
) -> int:
    if sqrt_ratio_a_x96 > sqrt_ratio_b_x96:
        sqrt_ratio_a_x96, sqrt_ratio_b_x96 = (
            sqrt_ratio_b_x96,
            sqrt_ratio_a_x96,
        )
    if sqrt_ratio_a_x96 <= 0:
        raise ValueError("sqrt ratio must be positive")
    numerator1 = liquidity << 96
    numerator2 = sqrt_ratio_b_x96 - sqrt_ratio_a_x96
    if round_up:
        first = div_rounding_up(
            numerator1 * numerator2, sqrt_ratio_b_x96
        )
        return div_rounding_up(first, sqrt_ratio_a_x96)
    return (numerator1 * numerator2 // sqrt_ratio_b_x96) // sqrt_ratio_a_x96


def amount1_delta(
    sqrt_ratio_a_x96: int,
    sqrt_ratio_b_x96: int,
    liquidity: int,
    round_up: bool,
) -> int:
    if sqrt_ratio_a_x96 > sqrt_ratio_b_x96:
        sqrt_ratio_a_x96, sqrt_ratio_b_x96 = (
            sqrt_ratio_b_x96,
            sqrt_ratio_a_x96,
        )
    numerator = liquidity * (sqrt_ratio_b_x96 - sqrt_ratio_a_x96)
    return div_rounding_up(numerator, Q96) if round_up else numerator // Q96


def next_sqrt_price_from_input(
    sqrt_price_x96: int,
    liquidity: int,
    amount_in: int,
    zero_for_one: bool,
) -> int:
    if sqrt_price_x96 <= 0 or liquidity <= 0:
        raise ValueError("sqrt price and liquidity must be positive")
    if amount_in == 0:
        return sqrt_price_x96
    if zero_for_one:
        numerator = liquidity << 96
        if amount_in > UINT256_MASK:
            raise ValueError("input amount does not fit uint256")

        # Mirror SqrtPriceMath.getNextSqrtPriceFromAmount0RoundingUp. Core
        # uses the direct rational form only when both the product and sum fit
        # uint256; otherwise it uses an algebraically equivalent overflow-safe
        # form whose integer rounding can differ by a few wei.
        product = amount_in * sqrt_price_x96
        if product <= UINT256_MASK and numerator + product <= UINT256_MASK:
            return div_rounding_up(
                numerator * sqrt_price_x96,
                numerator + product,
            )
        denominator = numerator // sqrt_price_x96 + amount_in
        if denominator > UINT256_MASK:
            raise ArithmeticError("token0 input denominator overflows uint256")
        return div_rounding_up(numerator, denominator)
    return sqrt_price_x96 + amount_in * Q96 // liquidity


def compute_swap_step(
    sqrt_price_current_x96: int,
    sqrt_price_target_x96: int,
    liquidity: int,
    amount_remaining: int,
    fee_ppm: int,
) -> tuple[int, int, int, int]:
    """Exact-input equivalent of Uniswap ``SwapMath.computeSwapStep``."""

    if amount_remaining < 0:
        raise ValueError("only exact-input swaps are supported")
    if not 0 <= fee_ppm < FEE_DENOMINATOR:
        raise ValueError("fee must be in [0, 1e6)")
    zero_for_one = sqrt_price_current_x96 >= sqrt_price_target_x96
    amount_remaining_less_fee = (
        amount_remaining * (FEE_DENOMINATOR - fee_ppm) // FEE_DENOMINATOR
    )
    if zero_for_one:
        amount_in_to_target = amount0_delta(
            sqrt_price_target_x96,
            sqrt_price_current_x96,
            liquidity,
            True,
        )
    else:
        amount_in_to_target = amount1_delta(
            sqrt_price_current_x96,
            sqrt_price_target_x96,
            liquidity,
            True,
        )
    if amount_remaining_less_fee >= amount_in_to_target:
        sqrt_price_next_x96 = sqrt_price_target_x96
    else:
        sqrt_price_next_x96 = next_sqrt_price_from_input(
            sqrt_price_current_x96,
            liquidity,
            amount_remaining_less_fee,
            zero_for_one,
        )

    reached_target = sqrt_price_next_x96 == sqrt_price_target_x96
    if zero_for_one:
        amount_in = (
            amount_in_to_target
            if reached_target
            else amount0_delta(
                sqrt_price_next_x96,
                sqrt_price_current_x96,
                liquidity,
                True,
            )
        )
        amount_out = amount1_delta(
            sqrt_price_next_x96,
            sqrt_price_current_x96,
            liquidity,
            False,
        )
    else:
        amount_in = (
            amount_in_to_target
            if reached_target
            else amount1_delta(
                sqrt_price_current_x96,
                sqrt_price_next_x96,
                liquidity,
                True,
            )
        )
        amount_out = amount0_delta(
            sqrt_price_current_x96,
            sqrt_price_next_x96,
            liquidity,
            False,
        )

    if not reached_target:
        fee_amount = amount_remaining - amount_in
    else:
        fee_amount = div_rounding_up(
            amount_in * fee_ppm, FEE_DENOMINATOR - fee_ppm
        )
    return sqrt_price_next_x96, amount_in, amount_out, fee_amount


def next_initialized_tick_within_one_word(
    tick_data: TickData,
    tick: int,
    tick_spacing: int,
    zero_for_one: bool,
) -> tuple[int, bool]:
    """Mirror ``TickBitmap.nextInitializedTickWithinOneWord``."""

    if tick_spacing <= 0:
        raise ValueError("tick spacing must be positive")
    compressed = tick // tick_spacing
    if zero_for_one:
        word_position = compressed >> 8
        bit_position = compressed & 0xFF
        bitmap = tick_data.bitmap_word(word_position)
        mask = (1 << (bit_position + 1)) - 1
        masked = bitmap & mask
        initialized = masked != 0
        next_compressed = (
            compressed - (bit_position - (masked.bit_length() - 1))
            if initialized
            else compressed - bit_position
        )
    else:
        next_compressed = compressed + 1
        word_position = next_compressed >> 8
        bit_position = next_compressed & 0xFF
        bitmap = tick_data.bitmap_word(word_position)
        mask = UINT256_MASK ^ ((1 << bit_position) - 1)
        masked = bitmap & mask
        initialized = masked != 0
        least_significant = (masked & -masked).bit_length() - 1
        next_compressed += (
            least_significant - bit_position
            if initialized
            else 255 - bit_position
        )
    return next_compressed * tick_spacing, initialized


@dataclass
class ConcentratedLiquidityState:
    sqrt_price_x96: int
    tick: int
    liquidity: int
    tick_spacing: int
    fee_ppm: int
    tick_data: TickData

    def copy(self) -> "ConcentratedLiquidityState":
        return replace(self)

    def apply_exact_input(self, amount_in: int, zero_for_one: bool) -> SwapResult:
        if amount_in <= 0:
            return SwapResult(0, 0, 0, 0)
        if self.liquidity < 0:
            raise ValueError("concentrated-liquidity pool has negative liquidity")

        remaining = amount_in
        output = 0
        total_fee = 0
        crossings = 0
        sqrt_limit = MIN_SQRT_RATIO + 1 if zero_for_one else MAX_SQRT_RATIO - 1

        while remaining > 0 and self.sqrt_price_x96 != sqrt_limit:
            sqrt_start = self.sqrt_price_x96
            next_tick, initialized = next_initialized_tick_within_one_word(
                self.tick_data,
                self.tick,
                self.tick_spacing,
                zero_for_one,
            )
            next_tick = min(MAX_TICK, max(MIN_TICK, next_tick))
            sqrt_next_tick = get_sqrt_ratio_at_tick(next_tick)
            target = (
                max(sqrt_limit, sqrt_next_tick)
                if zero_for_one
                else min(sqrt_limit, sqrt_next_tick)
            )
            (
                self.sqrt_price_x96,
                step_input,
                step_output,
                step_fee,
            ) = compute_swap_step(
                self.sqrt_price_x96,
                target,
                self.liquidity,
                remaining,
                self.fee_ppm,
            )
            spent = step_input + step_fee
            if spent > remaining:
                raise ArithmeticError("swap step consumed more input than available")
            remaining -= spent
            output += step_output
            total_fee += step_fee

            if self.sqrt_price_x96 == sqrt_next_tick:
                if initialized:
                    liquidity_net = self.tick_data.liquidity_net(next_tick)
                    if zero_for_one:
                        liquidity_net = -liquidity_net
                    self.liquidity += liquidity_net
                    if self.liquidity < 0:
                        raise ArithmeticError("tick crossing produced negative liquidity")
                    crossings += 1
                self.tick = next_tick - 1 if zero_for_one else next_tick
            elif self.sqrt_price_x96 != sqrt_start:
                self.tick = get_tick_at_sqrt_ratio(self.sqrt_price_x96)
            elif spent == 0:
                raise ArithmeticError("concentrated-liquidity swap made no progress")

        return SwapResult(
            amount_out=output,
            amount_in_consumed=amount_in - remaining,
            fee_amount=total_fee,
            initialized_ticks_crossed=crossings,
        )
