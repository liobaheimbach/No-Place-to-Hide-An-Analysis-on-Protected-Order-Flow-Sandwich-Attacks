#!/usr/bin/env python3
"""
Fetch Solana DEX swaps from an RPC and write to DuckDB (default: swaps_solana.duckdb).

One getBlock(encoding=base64, transactionDetails=full, rewards=True) call per
slot. Txs touching a known DEX program (DEX_DISPATCH) are decoded locally
(solders) and parsed into per-pool swap rows; the same txs also yield SPL
token transfers and per-tx fee / Jito-tip / router-app / balance-delta meta.
The block's Fee reward identifies the slot leader.

Inputs:  a Solana JSON-RPC endpoint (env var SOLANA_RPC_URL, or --rpc).
Outputs: `swaps`, `token_transfers`, `slot_leaders`, `ingested_slots`,
         `tx_meta_solana`, `tx_balance_deltas`, `tx_token_deltas` tables
         in the target DuckDB.

Resumable: slots already in `ingested_slots` are skipped. Safe to interrupt
and rerun.

Usage:
    python fetch_swaps_solana.py --start-slot 380000000 --slots 10000
    python fetch_swaps_solana.py --start-slot 380000000 --slots 100000 \
        --workers 8 --concurrency 16
"""

import argparse
import asyncio
import base64
import collections
import functools
import multiprocessing as mp
import os
import sys
import time
from typing import Optional

import aiohttp
import base58
import duckdb
import orjson
import pandas as pd

# Rust-backed base58 (based58), much faster than pure-Python base58 on the
# instruction-discriminator hot path. LRU-cached: the same program ids /
# account keys recur across nearly every tx, so most decodes are cache hits.
try:
    import based58 as _based58
    def _b58decode_uncached(s) -> bytes:
        if isinstance(s, str):
            s = s.encode("ascii")
        return _based58.b58decode(s)
except ImportError:
    _b58decode_uncached = base58.b58decode


@functools.lru_cache(maxsize=100_000)
def _fast_b58decode(s) -> bytes:
    return _b58decode_uncached(s)

# One-shot guard so a classify_swap exception warns once per process, not per tx.
_classify_warned: list = []

# Router/app classifier (classify.py) sits alongside this script.
# classify_swap consumes a `dec` dict of raw-byte program ids + account keys;
# we build that minimal dict from the jsonParsed tx (base58) in
# extract_tx_meta_from_tx.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from classify import classify_swap as _classify_swap  # noqa: E402
# b58 fee-wallet -> app name (Axiom/Photon/BullX/Trojan/GMGN/...). Used to
# compute app_fee_lamports at ingest.
from classify import WALLET_FEE_ACCOUNTS as _WALLET_FEE_B58  # noqa: E402

# Jito tip accounts. jito_tip_lamports = sum(post-pre) over any tx account
# whose key is in this set.
_JITO_TIP_B58 = {
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
}

# Infra programs skipped when picking the top-level "router" program for the
# 'unknown' category.
_INFRA_B58 = {
    "11111111111111111111111111111111",             # System
    "ComputeBudget111111111111111111111111111111",  # ComputeBudget
    "Vote111111111111111111111111111111111111111",  # Vote
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",   # SPL Token
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",   # Token-2022
    "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL",  # Associated Token Account
}

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
cfg = {
    "rpc_url":     os.environ.get("SOLANA_RPC_URL"),  # or --rpc
    "db_path":     "swaps_solana.duckdb",
    "concurrency": 32,
}

# Per-DEX swap-instruction dispatch.
# For each DEX program ID, we map: discriminator (hex) → (function name, pool account index).
# Discriminators are Anchor-style sha256("global:<fn>")[:8].
#
# Special cases:
#   - raydium_v4 uses a 1-byte instruction enum (not Anchor); pool index varies but is
#     always at position 1. Handled separately via ray_log parsing.
#   - solfi uses a custom (non-Anchor) instruction format starting with 0x07; pool at idx 1.
#   - The Anchor event-emission discriminator e445a52e51cb9a1d ("emit:" pattern) appears
#     alongside swap calls but is not a swap — we ignore it implicitly (no entry).
DEX_DISPATCH: dict[str, dict[str, tuple[str, int]]] = {
    # Raydium V4 — handled separately (ray_log)
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8": {},

    # Raydium CLMM (Anchor)
    "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK": {
        "f8c69e91e17587c8": ("swap",        2),  # swap (v1 instruction)
        "2b04ed0b1ac91e62": ("swap_v2",     2),  # swap (v2 instruction)
    },

    # Raydium CPMM (Anchor)
    "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C": {
        "8fbe5adac41e33de": ("swap_base_input",  3),
        "37d96256a34ab4ad": ("swap_base_output", 3),
    },

    # Orca Whirlpool (Anchor) — note: same discriminators as Raydium CLMM but DIFFERENT pool index
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc": {
        "f8c69e91e17587c8": ("swap",        2),  # swap (v1 instruction)
        "2b04ed0b1ac91e62": ("swap_v2",     4),
        "c360ed6c44a2dbe6": ("two_hop_swap",      2),
        "ba8fd11dfe02c275": ("two_hop_swap_v2",   2),
    },

    # Meteora DLMM
    "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo": {
        "f8c69e91e17587c8": ("swap",            0),
        "fa49652126cf4bb8": ("swap_exact_out",  0),
        "414b3f4ceb5b5b88": ("swap2",           0),
        "2bd7f784893cf351": ("swap_exact_out2", 0),
    },

    # Meteora Pools / dynamic-amm
    "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB": {
        "f8c69e91e17587c8": ("swap", 0),  # pool in the instruction accounts
    },

    # Pump.fun AMM (Anchor) — buy/sell instead of swap
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P": {
        "66063d1201daebea": ("buy",  3),
        "33e685a4017f83ad": ("sell", 3),
        "38fc74089edfcd5f": ("buy_exact_sol_in", 3),  # router-facing buy, same layout
        # The unified v2 trade instructions put the bonding curve at index 10.
        "b817ee6167c5d33d": ("buy_v2", 10),
        "c2ab1c46684d5b2f": ("buy_exact_quote_in_v2", 10),
        "5df6823ce7e940b2": ("sell_v2", 10),
    },

    # SolFi — non-Anchor; instruction discriminator starts with 0x07; pool at idx 1
    "SoLFiHG9TfgtdUXUjWAxi3LtvYuFyDLVhBWxdMZxyCe": {
        # Multiple discriminators observed (0x07b8…, 0x07a4…) — accept any starting with 0x07
        # by keying on a wildcard handled in the lookup function below.
    },

    # Lifinity v2
    "2wT8Yq49kHgDzXuPxZSaeLaH1qbmGXtEyPy64bL7aD3c": {
        "f8c69e91e17587c8": ("swap", 1),
    },

    # Raydium Launchpad CPMM (vanity "cpamdp..." program). Pool is at
    # instruction-account index 1 for both `swap` and `swap2`.
    "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG": {
        "f8c69e91e17587c8": ("swap",  1),
        "414b3f4ceb5b5b88": ("swap2", 1),
    },

    # Pump.fun AMM v2 — same buy/sell discriminators as pump_amm v1 but
    # different program ID. Pool at index 0 (verified for buy and sell).
    # Plus newer buy_*/sell_* variants emitted by bot router programs (e.g.
    # the 'buy_exact_quote_in' variant ships from custom signer contracts).
    "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA": {
        "66063d1201daebea": ("buy",                  0),
        "33e685a4017f83ad": ("sell",                 0),
        "c62e1552b4d9e870": ("buy_exact_quote_in",   0),
        "c733ba3c7651ae66": ("sell_exact_quote_in",  0),
        "58b5635e95de2600": ("buy_exact_base_in",    0),
        "74e8b6e6c2ae1e5f": ("sell_exact_base_in",   0),
        "3922a9a670a8677d": ("buy_exact_quote_out",  0),
        "9892de9e6289f898": ("sell_exact_quote_out", 0),
    },
}

# Friendly names per program
DEX_NAMES: dict[str, str] = {
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8": "raydium_v4",
    "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK": "raydium_clmm",
    "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C": "raydium_cpmm",
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc":  "orca_whirlpool",
    "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo":  "meteora_dlmm",
    "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB": "meteora_pools",
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P":  "pump_amm",
    "SoLFiHG9TfgtdUXUjWAxi3LtvYuFyDLVhBWxdMZxyCe":  "solfi",
    "2wT8Yq49kHgDzXuPxZSaeLaH1qbmGXtEyPy64bL7aD3c": "lifinity_v2",
    "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG": "raydium_launchpad_cpmm",
    "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA": "pump_amm_v2",
}


def lookup_swap_layout(program_id: str, data_b58) -> Optional[tuple[str, int]]:
    """Return (function_name, pool_index) if this is a known swap instruction, else None.

    Reads the Anchor-style 8-byte discriminator from the instruction data.
    Accepts either a base58-encoded string (inner-instruction shape) or raw bytes
    (top-level shape of the base64 response).
    """
    if program_id not in DEX_DISPATCH:
        return None

    # Decode instruction data
    if not data_b58:
        return None
    if isinstance(data_b58, (bytes, bytearray, memoryview)):
        data = bytes(data_b58)
    else:
        try:
            data = _fast_b58decode(data_b58)
        except Exception:
            return None
    if len(data) < 1:
        return None

    # SolFi: custom format, 1-byte enum starting with 0x07
    if program_id == "SoLFiHG9TfgtdUXUjWAxi3LtvYuFyDLVhBWxdMZxyCe":
        if data[0] == 0x07:
            return ("swap", 1)
        return None

    # Anchor-style: 8-byte discriminator
    if len(data) < 8:
        return None
    disc = data[:8].hex()
    return DEX_DISPATCH[program_id].get(disc)


# ---------------------------------------------------------------------------
# DB
# ---------------------------------------------------------------------------
def init_db(con):
    # NOTE: no PRIMARY KEY and no secondary indexes during ingestion.
    # As the table grows, PK uniqueness checks + index updates
    # dominate insert cost. Resume safety is handled by `ingested_slots`
    # instead — slots are only processed once per run.
    # Build indexes AFTER ingestion via:
    #   CREATE INDEX idx_slot ON swaps(slot);
    #   CREATE INDEX idx_pool ON swaps(pool);
    #   CREATE INDEX idx_trader ON swaps(trader);
    con.execute("""
        CREATE TABLE IF NOT EXISTS swaps (
            slot        UINTEGER NOT NULL,
            block_time  BIGINT,
            tx_sig      VARCHAR  NOT NULL,
            tx_index    UINTEGER NOT NULL,
            swap_index  UINTEGER NOT NULL,
            program     VARCHAR  NOT NULL,
            trader      VARCHAR,
            signer      VARCHAR,
            pool        VARCHAR,
            token_in    VARCHAR,
            token_out   VARCHAR,
            amount_in   DOUBLE,
            amount_out  DOUBLE,
            failed      BOOLEAN NOT NULL DEFAULT FALSE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS ingested_slots (
            slot        UINTEGER PRIMARY KEY,
            fetched_at  TIMESTAMP DEFAULT now()
        )
    """)
    # Per-slot block producer (leader). Populated from the same getBlock call
    # used for swap ingest — the request's `rewards=True` returns the Fee-reward
    # entry at negligible extra payload. NULL leader means either the slot was
    # skipped or had no Fee reward (uncommon).
    con.execute("""
        CREATE TABLE IF NOT EXISTS slot_leaders (
            slot   UBIGINT PRIMARY KEY,
            leader VARCHAR
        )
    """)
    # Token transfers extracted from the same txs we ingest swaps for.
    # Captures SPL token-program `transfer` and `transferChecked` instructions
    # at both top and inner-instruction depth. Useful for evasive-sandwich
    # detection (wallet linking when the bot funnels tokens through a
    # secondary wallet between front and back legs).
    con.execute("""
        CREATE TABLE IF NOT EXISTS token_transfers (
            slot              UINTEGER NOT NULL,
            block_time        BIGINT,
            tx_sig            VARCHAR  NOT NULL,
            tx_index          UINTEGER NOT NULL,
            transfer_index    UINTEGER NOT NULL,
            mint              VARCHAR,
            amount            DOUBLE,
            sender_ata        VARCHAR,
            recipient_ata     VARCHAR,
            sender_owner      VARCHAR,
            recipient_owner   VARCHAR,
            signer            VARCHAR
        )
    """)
    # Native per-tx fee / Jito-tip / router-app / SOL+SPL balance-delta capture.
    # Populated at ingest from the tx meta we already hold (meta.fee /
    # pre|postBalances / pre|postTokenBalances / account keys).
    #
    # No PK / no index during ingest, as for `swaps`. Resume safety comes from
    # ingested_slots; readers that merge databases dedup on tx_sig.
    # fee/jito_tip are lamports; SPL amounts are raw ints.
    con.execute("""
        CREATE TABLE IF NOT EXISTS tx_meta_solana (
            tx_sig             VARCHAR,
            slot               UINTEGER,
            fee_lamports       BIGINT,
            jito_tip_lamports  BIGINT,
            n_signers          INTEGER,
            router_program     VARCHAR,
            entry_program      VARCHAR,
            router_category    VARCHAR,
            wallet_signal      VARCHAR,
            has_jitodontfront  BOOLEAN,
            versioned          BOOLEAN,
            err                BOOLEAN,
            app_fee_lamports   BIGINT
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS tx_balance_deltas (
            tx_sig        VARCHAR,
            account_key   VARCHAR,
            pre_lamports  BIGINT,
            post_lamports BIGINT
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS tx_token_deltas (
            tx_sig       VARCHAR,
            account_key  VARCHAR,
            mint         VARCHAR,
            pre_amount   HUGEINT,
            post_amount  HUGEINT
        )
    """)


# ---------------------------------------------------------------------------
# RPC helpers — with 429/5xx handling, exponential backoff, retry queue
# ---------------------------------------------------------------------------
class RpcError(Exception):
    pass


class RpcRetriable(RpcError):
    """Errors worth retrying: 429 rate limit, 5xx, network errors, slot-not-available."""


class RpcFatal(RpcError):
    """An RPC response identifies the slot as skipped."""


# Explicit skipped-slot codes, including the archival variant.
_SLOT_SKIPPED_CODES = {-32007, -32009}


async def rpc_call(session: aiohttp.ClientSession, method: str, params: list,
                   max_retries: int = 6, base_backoff: float = 0.5) -> dict:
    """Make a JSON-RPC call with exponential backoff on 429/5xx and JSON-RPC errors.

    Raises RpcFatal for an explicit skipped-slot error.
    Raises RpcRetriable if we ran out of retries on a transient error.
    """
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    last_err: Optional[Exception] = None

    for attempt in range(max_retries):
        try:
            async with session.post(cfg["rpc_url"], json=payload) as resp:
                # Handle HTTP-level rate limit / server errors
                if resp.status == 429 or 500 <= resp.status < 600:
                    # Honor Retry-After if present, else exponential backoff
                    retry_after = resp.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after else base_backoff * (2 ** attempt)
                    last_err = RpcRetriable(f"HTTP {resp.status}")
                    await asyncio.sleep(min(delay, 30.0))
                    continue
                resp.raise_for_status()
                data = orjson.loads(await resp.read())
        except aiohttp.ClientError as e:
            last_err = RpcRetriable(f"network: {e}")
            await asyncio.sleep(min(base_backoff * (2 ** attempt), 30.0))
            continue
        except asyncio.TimeoutError:
            last_err = RpcRetriable("timeout")
            await asyncio.sleep(min(base_backoff * (2 ** attempt), 30.0))
            continue

        # Got a JSON response
        if "error" in data:
            err = data["error"]
            code = err.get("code", 0)
            msg = err.get("message", "")
            if code in _SLOT_SKIPPED_CODES:
                raise RpcFatal(f"slot/block unavailable: {msg}")
            # BlockNotAvailable (-32004) and BlockStatusNotAvailableYet (-32014)
            # can recover. Never record either as an ingested, skipped slot.
            last_err = RpcRetriable(f"jsonrpc error {code}: {msg}")
            await asyncio.sleep(min(base_backoff * (2 ** attempt), 30.0))
            continue

        return data

    raise RpcRetriable(f"max retries exceeded: {last_err}")


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------
def _all_instructions(tx_msg: dict, meta: dict):
    """Yield (programId, accounts, data, is_inner) for top-level + inner instructions, in order."""
    for instr in tx_msg.get("instructions", []):
        yield (instr.get("programId", ""), instr.get("accounts", []),
               instr.get("data", ""), False)
    for inner in (meta.get("innerInstructions") or []):
        for instr in inner.get("instructions", []):
            yield (instr.get("programId", ""), instr.get("accounts", []),
                   instr.get("data", ""), True)


# Only base64 transaction decoding requires solders.
_solders_VT = None
def _solders_VersionedTransaction():
    global _solders_VT
    if _solders_VT is None:
        from solders.transaction import VersionedTransaction as VT
        _solders_VT = VT
    return _solders_VT


def has_dex_program_in_b64_tx(tx_b64: dict) -> bool:
    """Fast pre-filter: does this base64-encoded tx touch any known DEX program?

    We check loadedAddresses first (already-string fields, free). Only if that
    misses do we pay the solders decode of the static account keys. Most txs
    in a typical block don't touch any DEX and bail out cheaply.
    """
    meta = tx_b64.get("meta") or {}
    la = meta.get("loadedAddresses") or {}
    for k in (la.get("writable") or []):
        if k in DEX_NAMES:
            return True
    for k in (la.get("readonly") or []):
        if k in DEX_NAMES:
            return True
    # Decode just enough to inspect static keys
    VT = _solders_VersionedTransaction()
    try:
        raw = base64.b64decode(tx_b64["transaction"][0])
        vt = VT.from_bytes(raw)
        for k in vt.message.account_keys:
            if str(k) in DEX_NAMES:
                return True
    except Exception:
        return False
    return False


def normalize_b64_tx(tx: dict) -> dict:
    """Convert a base64-encoded tx dict (from getBlock(encoding='base64')) into the
    same dict shape that jsonParsed produces, so extract_swaps_from_tx can read it.

    Specifically:
      - transaction.signatures: list of base58 sig strings
      - transaction.message.accountKeys: list of pubkey strings, in canonical order
        (static keys then loadedAddresses.writable then loadedAddresses.readonly).
        Returned as plain strings.
      - transaction.message.instructions: list of {programId, accounts, data}
        with programIdIndex/accounts indexes resolved to pubkey strings, and data
        as the raw instruction bytes.
      - meta.innerInstructions: same resolution applied, with data kept as the
        base58 string of the RPC payload.
      - All other meta.* fields (preTokenBalances, postTokenBalances, logMessages,
        loadedAddresses, err, etc.) are passed through unchanged.

    Returns a new tx dict; original is not mutated.
    """
    VT = _solders_VersionedTransaction()

    b64_str = tx["transaction"][0]
    raw = base64.b64decode(b64_str)
    vt = VT.from_bytes(raw)
    msg = vt.message

    static_keys = [str(k) for k in msg.account_keys]
    meta = tx.get("meta") or {}
    la = meta.get("loadedAddresses") or {}
    writable = la.get("writable") or []
    readonly = la.get("readonly") or []
    # Combined account-key array, in the order Solana RPC uses for jsonParsed:
    # static_keys + loaded_writable + loaded_readonly.
    combined = static_keys + list(writable) + list(readonly)

    def resolve_instr(programIdIndex: int, accounts_idx: list[int], data_str) -> dict:
        program_id = combined[programIdIndex] if 0 <= programIdIndex < len(combined) else ""
        accounts = [combined[i] if 0 <= i < len(combined) else "" for i in accounts_idx]
        # lookup_swap_layout accepts base58 strings from RPC inner
        # instructions and raw bytes from decoded top-level instructions.
        return {"programId": program_id, "accounts": accounts, "data": data_str}

    # Top-level instructions from the decoded message
    top_level = []
    for ix in msg.instructions:
        top_level.append(resolve_instr(ix.program_id_index, list(ix.accounts), bytes(ix.data)))

    # Inner instructions: programIdIndex+accounts are already integers in the RPC payload.
    new_inner = []
    for group in (meta.get("innerInstructions") or []):
        new_instructions = []
        for ii in group.get("instructions", []):
            new_instructions.append(resolve_instr(
                ii.get("programIdIndex", -1),
                ii.get("accounts", []),
                ii.get("data", ""),
            ))
        new_inner.append({**group, "instructions": new_instructions})

    # Signatures: solders gives Signature objects; jsonParsed uses base58 strings.
    sigs = [str(s) for s in vt.signatures]

    # Build the normalized tx dict
    return {
        "transaction": {
            "signatures": sigs,
            "message": {
                "accountKeys": combined,
                "instructions": top_level,
                # Other fields like header, recentBlockhash are not used downstream.
            },
        },
        "meta": {**meta, "innerInstructions": new_inner},
        "version": tx.get("version"),
    }


WSOL_MINT = "So11111111111111111111111111111111111111112"

# Programs whose swap instruction has the pool's address at a known account
# index, but which aren't covered by the Anchor-discriminator DEX_DISPATCH
# table. raydium_v4 uses ray_log for amounts but the swap instruction's
# accs[1] is consistently the pool address.
POOL_IDX_OVERRIDE = {
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8": 1,  # raydium_v4
}

# Some programs route trades through a fixed global authority PDA (rather than
# making the pool address itself the vault-owner). When emitting one row per
# trader, we identify "the pool side" of a multi-party swap by checking
# whether the candidate's `owner` equals (a) the dispatch-derived pool address,
# OR (b) the program's global pool-authority PDA listed here.
POOL_AUTHORITY_PDA = {
    "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG":
        "HLnpSz9h2S4hiLQ43rnSD9XkcUThA7B8hQMKmDaiTLcC",       # raydium_launchpad_cpmm
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8":
        "5Q544fKrFoe6tsEbD7S8EmxGTJYAKtTVhAW5Q5pge4j1",       # raydium_v4
    "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C":
        "GpMZbSM2GgvTKHJirzeGfMFoaZ8UR2X7F4v8vHTvxFbL",       # raydium_cpmm
}

# Programs whose pool holds its reserves as vault-LP tokens rather than the
# traded mints. The pool-side residual is denominated in LP shares, so the swap
# is read from the reserve accounts the instruction passes instead.
VAULT_LP_POOL_PROGRAMS = {
    "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB",           # meteora_pools
}


def _vault_lp_swap(instr_accounts: list[str], account_keys: list[str],
                   pre_idx: dict, post_idx: dict,
                   signer0: str) -> Optional[dict]:
    """Decode one Meteora DAMM v1 swap instruction from its reserve accounts.

    The pool keeps both reserves in external Meteora vaults and holds only the
    vaults' LP tokens itself, so the trade is visible on the two token-vault
    accounts the instruction passes at fixed positions:

        [3] a_vault        [4] b_vault
        [5] a_token_vault  [6] b_token_vault   <- the reserves

    The reserve that gained is what the trader paid in, the one that lost is
    what the trader received. The row is attributed to the signer, so a routed
    trade is not split across the router's intermediate accounts.

    Returns `{trader, in_mint, in_amount, in_decimals, out_mint, out_amount,
    out_decimals}` in base units, or None for a non-swap (deposit/withdraw) or
    an unexpected account layout.
    """
    A_TOKEN_VAULT, B_TOKEN_VAULT = 5, 6
    if len(instr_accounts) <= B_TOKEN_VAULT:
        return None

    by_addr: dict[str, tuple[str, int, int, int]] = {}
    for idx in set(pre_idx) | set(post_idx):
        if idx >= len(account_keys):
            continue
        p = pre_idx.get(idx)
        q = post_idx.get(idx)
        ref = p or q
        try:
            pre_amt = int((p or {}).get("uiTokenAmount", {}).get("amount", "0") or 0)
            post_amt = int((q or {}).get("uiTokenAmount", {}).get("amount", "0") or 0)
        except (KeyError, TypeError, ValueError):
            continue
        mint = ref.get("mint")
        if mint is None:
            continue
        dec = (ref.get("uiTokenAmount") or {}).get("decimals", 0) or 0
        by_addr[account_keys[idx]] = (mint, pre_amt, post_amt, dec)

    legs = []
    for pos in (A_TOKEN_VAULT, B_TOKEN_VAULT):
        got = by_addr.get(instr_accounts[pos])
        if got is None:
            return None
        mint, pre_amt, post_amt, dec = got
        legs.append((mint, post_amt - pre_amt, dec))

    (m0, d0, dec0), (m1, d1, dec1) = legs
    if m0 == m1 or d0 == 0 or d1 == 0 or (d0 > 0) == (d1 > 0):
        return None            # deposit, withdraw, or a shape we do not model
    if d0 > 0:
        in_mint, in_amt, in_dec = m0, d0, dec0
        out_mint, out_amt, out_dec = m1, -d1, dec1
    else:
        in_mint, in_amt, in_dec = m1, d1, dec1
        out_mint, out_amt, out_dec = m0, -d0, dec0

    return {
        "trader": signer0,
        "in_mint": in_mint, "in_amount": in_amt, "in_decimals": in_dec,
        "out_mint": out_mint, "out_amount": out_amt, "out_decimals": out_dec,
    }


def _pool_addr_for_instruction(prog_id: str, accs: list[str], data_b58) -> Optional[str]:
    """Return the pool address used by this swap instruction by looking up the
    Anchor discriminator from DEX_DISPATCH, or a per-program override for
    non-Anchor programs."""
    if not accs:
        return None
    layout = lookup_swap_layout(prog_id, data_b58) if data_b58 else None
    if layout:
        _fn, pool_idx = layout
        if 0 <= pool_idx < len(accs):
            return accs[pool_idx]
    override_idx = POOL_IDX_OVERRIDE.get(prog_id)
    if override_idx is not None and 0 <= override_idx < len(accs):
        return accs[override_idx]
    return None


def _find_pool_candidates(instr_accounts: list[str], signer0: str,
                          account_keys: list[str],
                          pre_bal: list[dict], post_bal: list[dict],
                          pre_lamports: list[int], post_lamports: list[int]) -> list[dict]:
    """For one swap instruction, return one candidate dict per pool whose
    vaults moved during the tx. Each dict has:
      owner, in_mint, in_amount (base units), in_decimals,
              out_mint, out_amount (base units), out_decimals

    Rule (validated across raydium_clmm/v4, cpamdp, pump_amm v1+v2, orca,
    meteora_dlmm, raydium_cpmm, solfi):
      For each (owner, mint) pair, sum SPL token-balance deltas for accounts
      in this instruction's account list. Also add native-SOL deltas under
      mint=WSOL with owner=account-itself. Group by owner. For each owner
      with at least one positive and one negative mint delta, the pool side
      of a swap has the trader = signer0 excluded. The remaining owner is
      the pool's vault authority; the largest-magnitude positive delta is
      the trader's amount_in (pool's inflow), and the largest-magnitude
      negative delta is the trader's amount_out (pool's outflow).
    """
    acc_set = set(instr_accounts)
    by_owner_mint: dict[tuple[str, str], dict] = {}

    # Index SPL token balances by accountIndex for fast pre/post pairing
    pre_by_idx = {b["accountIndex"]: b for b in pre_bal}
    post_by_idx = {b["accountIndex"]: b for b in post_bal}
    for idx in set(pre_by_idx) | set(post_by_idx):
        if idx >= len(account_keys):
            continue
        addr = account_keys[idx]
        if addr not in acc_set:
            continue
        p = pre_by_idx.get(idx)
        q = post_by_idx.get(idx)
        try:
            pre_amt  = int((p or {}).get("uiTokenAmount", {}).get("amount", "0") or 0)
            post_amt = int((q or {}).get("uiTokenAmount", {}).get("amount", "0") or 0)
        except (KeyError, TypeError, ValueError):
            continue
        delta = post_amt - pre_amt
        if delta == 0:
            continue
        ref = p or q
        mint = ref.get("mint")
        owner = ref.get("owner")
        dec = (ref.get("uiTokenAmount") or {}).get("decimals", 0) or 0
        if not mint or not owner:
            continue
        e = by_owner_mint.setdefault((owner, mint), {"delta": 0, "decimals": dec})
        e["delta"] += delta
        e["decimals"] = max(e["decimals"], dec)

    # Native SOL deltas — treat as WSOL with owner=account-itself
    for i in range(min(len(pre_lamports), len(post_lamports), len(account_keys))):
        if pre_lamports[i] == post_lamports[i]:
            continue
        addr = account_keys[i]
        if addr not in acc_set:
            continue
        e = by_owner_mint.setdefault((addr, WSOL_MINT), {"delta": 0, "decimals": 9})
        e["delta"] += post_lamports[i] - pre_lamports[i]
        e["decimals"] = 9

    # Group by owner -> list of (mint, delta, decimals)
    by_owner: dict[str, list] = collections.defaultdict(list)
    for (owner, mint), info in by_owner_mint.items():
        if info["delta"] == 0:
            continue
        by_owner[owner].append((mint, info["delta"], info["decimals"]))

    candidates = []
    for owner, deltas in by_owner.items():
        if owner == signer0:
            continue  # trader side — skip
        if len(deltas) < 2:
            continue
        # Coalesce by mint (an owner can have multiple ATAs of the same token)
        per_mint: dict[str, tuple[int, int]] = {}
        for mint, d, dec in deltas:
            cur_d, cur_dec = per_mint.get(mint, (0, dec))
            per_mint[mint] = (cur_d + d, max(cur_dec, dec))
        positives = [(m, d, dec) for m, (d, dec) in per_mint.items() if d > 0]
        negatives = [(m, d, dec) for m, (d, dec) in per_mint.items() if d < 0]
        if not positives or not negatives:
            continue
        inflow  = max(positives, key=lambda x: x[1])
        outflow = min(negatives, key=lambda x: x[1])
        if inflow[0] == outflow[0]:
            continue
        candidates.append({
            "owner": owner,
            "in_mint":  inflow[0],   "in_amount":  inflow[1],       "in_decimals":  inflow[2],
            "out_mint": outflow[0],  "out_amount": abs(outflow[1]), "out_decimals": outflow[2],
        })
    return candidates


# SPL Token programs (SPL Token and Token-2022). Used by extract_transfers_from_tx
# to recognize transfer/transferChecked instructions.
SPL_TOKEN_PROGRAM   = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
SPL_TOKEN_2022_PROG = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
SPL_TOKEN_PROGRAMS  = {SPL_TOKEN_PROGRAM, SPL_TOKEN_2022_PROG}


def extract_transfers_from_tx(tx: dict, slot: int, block_time: int, tx_index: int) -> list[tuple]:
    """Extract SPL Token `transfer` (0x03) and `transferChecked` (0x0c)
    instructions from this tx. One row per transfer; both top-level and
    inner-instruction transfers are captured.

    Resolves the sender/recipient ATAs' owners and mints by looking up
    preTokenBalances/postTokenBalances. Failed txs yield no rows (they
    didn't actually move tokens).

    Row schema matches the `token_transfers` table.
    """
    meta = tx.get("meta") or {}
    if meta.get("err") is not None:
        return []  # failed tx — token program rolled back

    msg = tx.get("transaction", {}).get("message", {})
    sig_list = tx.get("transaction", {}).get("signatures") or []
    if not sig_list:
        return []
    sig = sig_list[0]

    account_keys = msg["accountKeys"]
    signer0 = account_keys[0]

    # Build ATA→(mint, owner, decimals) map from token balances.
    # We use post first (gives final mint/owner for newly-created ATAs).
    ata_info: dict[str, tuple[str, str, int]] = {}
    for b in (meta.get("postTokenBalances") or []):
        idx = b["accountIndex"]
        if idx >= len(account_keys):
            continue
        ata = account_keys[idx]
        ata_info[ata] = (b.get("mint", ""), b.get("owner", ""),
                          (b.get("uiTokenAmount") or {}).get("decimals", 0) or 0)
    for b in (meta.get("preTokenBalances") or []):
        idx = b["accountIndex"]
        if idx >= len(account_keys):
            continue
        ata = account_keys[idx]
        ata_info.setdefault(ata, (b.get("mint", ""), b.get("owner", ""),
                                    (b.get("uiTokenAmount") or {}).get("decimals", 0) or 0))

    rows: list[tuple] = []
    transfer_index = 0

    for prog_id, accs, data_b58, _is_inner in _all_instructions(msg, meta):
        if prog_id not in SPL_TOKEN_PROGRAMS:
            continue
        # Decode instruction data
        if isinstance(data_b58, (bytes, bytearray, memoryview)):
            data = bytes(data_b58)
        elif isinstance(data_b58, str) and data_b58:
            try:
                data = _fast_b58decode(data_b58)
            except Exception:
                continue
        else:
            continue
        if len(data) < 9:  # 1 byte disc + 8 bytes amount
            continue
        disc = data[0]
        if disc not in (0x03, 0x0c):
            continue
        amount = int.from_bytes(data[1:9], "little")
        if amount == 0:
            continue

        if disc == 0x03:
            # transfer: accounts = [source, destination, authority]
            if len(accs) < 3:
                continue
            sender_ata, recipient_ata = accs[0], accs[1]
        else:
            # transferChecked: accounts = [source, mint, destination, authority]
            if len(accs) < 4:
                continue
            sender_ata, recipient_ata = accs[0], accs[2]

        # Look up mint + owners from balance entries
        s_mint, s_owner, dec = ata_info.get(sender_ata, ("", "", 0))
        r_mint, r_owner, r_dec = ata_info.get(recipient_ata, ("", "", 0))
        mint = s_mint or r_mint
        if not mint:
            continue  # can't identify the mint — skip rather than guess
        if not dec:
            dec = r_dec
        human = amount / (10 ** dec) if dec else float(amount)

        rows.append((
            slot, block_time, sig, tx_index, transfer_index,
            mint, float(human),
            sender_ata, recipient_ata,
            s_owner, r_owner, signer0,
        ))
        transfer_index += 1

    return rows


def extract_swaps_from_tx(tx: dict, slot: int, block_time: int, tx_index: int) -> list[tuple]:
    """Parse a transaction into per-pool-per-tx swap rows.

    Schema: one row per (tx_sig, program, pool, token_in, token_out) tuple.
    Amounts are aggregated across all instructions in this tx that touch the
    same pool in the same direction. Rows of failed txs carry failed=TRUE.

    Identification rule: see _find_pool_candidates. Validated on sample slots
    across cpamdp, pAMM v1+v2, raydium clmm/v4/cpmm/launchpad-cpmm,
    orca_whirlpool, meteora_dlmm/pools, solfi.
    """
    sig = tx["transaction"]["signatures"][0]
    meta = tx.get("meta") or {}
    failed = meta.get("err") is not None

    msg = tx.get("transaction", {}).get("message", {})
    account_keys = msg["accountKeys"]
    signer0 = account_keys[0]

    pre_bal  = meta.get("preTokenBalances") or []
    post_bal = meta.get("postTokenBalances") or []
    pre_lam  = meta.get("preBalances") or []
    post_lam = meta.get("postBalances") or []

    # Aggregate per (program, pool_addr, in_mint, out_mint).
    # Different directions on the same pool in one tx land in different keys.
    agg: dict[tuple[str, str, str, str], dict] = {}
    # Extraction:
    #   First pass over ixs identifies multi-party ixs (those where
    #   _find_pool_candidates returns >1 candidate after dropping signer-
    #   owned mirror entries). If ANY ix on a given (program, pool) is
    #   multi-party, the signer's row is computed from the SIGNER's wallet
    #   deltas across the WHOLE tx (scoped to that pool's mints) rather
    #   than from the pool's residual — because matching can split a single
    #   logical swap across multiple ixs.
    #
    #   For multi-party ixs we also emit one row per matched counterparty
    #   (their trader-perspective: outflow = paid, inflow = received).
    pre_idx = {b["accountIndex"]: b for b in pre_bal}
    post_idx = {b["accountIndex"]: b for b in post_bal}

    # First pass: per (program, pool), collect pool_cand, other_cands lists
    # and a list of mints touched by the pool authority across all ixs.
    pool_data: dict = {}
    for prog_id, accs, data_b58, _is_inner in _all_instructions(msg, meta):
        if prog_id not in DEX_NAMES:
            continue
        # Only swap instructions are emitted. A DEX program also moves its
        # vaults on liquidity adds and removes, fee claims and pool creation, so
        # for Anchor programs the discriminator decides. Programs whose pool
        # index comes from POOL_IDX_OVERRIDE (raydium_v4's 1-byte enum) are
        # not gated here.
        if (prog_id in DEX_DISPATCH and prog_id not in POOL_IDX_OVERRIDE
                and lookup_swap_layout(prog_id, data_b58) is None):
            continue
        cands = _find_pool_candidates(
            accs, signer0, account_keys, pre_bal, post_bal, pre_lam, post_lam
        )
        if not cands:
            continue
        pool_addr_from_dispatch = _pool_addr_for_instruction(prog_id, accs, data_b58)
        pool_authority = POOL_AUTHORITY_PDA.get(prog_id, pool_addr_from_dispatch)
        pool_addr = pool_addr_from_dispatch or pool_authority

        # Vault-LP pools: the row comes from the reserve accounts, not from the
        # pool-side residual, and is emitted directly.
        if prog_id in VAULT_LP_POOL_PROGRAMS:
            sw = _vault_lp_swap(accs, account_keys, pre_idx, post_idx, signer0)
            if sw is None:
                continue
            key = (prog_id, pool_addr, sw["trader"], sw["in_mint"], sw["out_mint"])
            a = agg.get(key)
            if a is None:
                a = {"in_amount": 0, "out_amount": 0,
                     "in_decimals": sw["in_decimals"],
                     "out_decimals": sw["out_decimals"]}
                agg[key] = a
            a["in_amount"] += sw["in_amount"]
            a["out_amount"] += sw["out_amount"]
            continue

        # Identify pool-side candidate
        pool_cand = None
        other_cands = []
        for c in cands:
            is_pool = (
                (pool_authority is not None and c["owner"] == pool_authority)
                or (pool_addr_from_dispatch is not None and c["owner"] == pool_addr_from_dispatch)
            )
            if is_pool and pool_cand is None:
                pool_cand = c
            else:
                other_cands.append(c)
        if pool_cand is None:
            def _owner_priority(c):
                try: return accs.index(c["owner"])
                except ValueError: return len(accs) + 1
            pool_cand = min(cands, key=_owner_priority)
            other_cands = [c for c in cands if c is not pool_cand]
            if not pool_addr:
                pool_addr = pool_cand["owner"]

        # Drop signer-owned other_cands (intermediate ATAs owned by signer)
        other_cands = [c for c in other_cands if c["owner"] != signer0]

        key_pp = (prog_id, pool_addr)
        pd = pool_data.setdefault(key_pp, {
            "pool_cand_in_amount": 0,
            "pool_cand_out_amount": 0,
            "pool_cand_in_mint":   pool_cand["in_mint"],
            "pool_cand_out_mint":  pool_cand["out_mint"],
            "pool_cand_in_dec":    pool_cand["in_decimals"],
            "pool_cand_out_dec":   pool_cand["out_decimals"],
            "has_match":           False,
            "other_cands":         [],
            "mints":               set(),
        })
        pd["pool_cand_in_amount"]  += pool_cand["in_amount"]
        pd["pool_cand_out_amount"] += pool_cand["out_amount"]
        pd["mints"].add(pool_cand["in_mint"])
        pd["mints"].add(pool_cand["out_mint"])
        if other_cands:
            pd["has_match"] = True
            pd["other_cands"].extend(other_cands)

    # Second pass: emit rows
    for (prog_id, pool_addr), pd in pool_data.items():
        if not pd["has_match"]:
            # Pure single-trader: pool's residual = signer's swap
            key = (prog_id, pool_addr, signer0,
                   pd["pool_cand_in_mint"], pd["pool_cand_out_mint"])
            a = agg.get(key)
            if a is None:
                a = {"in_amount": 0, "out_amount": 0,
                     "in_decimals": pd["pool_cand_in_dec"],
                     "out_decimals": pd["pool_cand_out_dec"]}
                agg[key] = a
            a["in_amount"]  += pd["pool_cand_in_amount"]
            a["out_amount"] += pd["pool_cand_out_amount"]
        else:
            # Multi-party: compute signer's row from signer's TX-WIDE deltas
            # restricted to this pool's mint set.
            mints = pd["mints"]
            per_mint: dict = {}
            for idx in set(pre_idx) | set(post_idx):
                if idx >= len(account_keys):
                    continue
                p = pre_idx.get(idx); q = post_idx.get(idx)
                ref = p or q
                if ref.get("owner") != signer0:
                    continue
                mint = ref.get("mint")
                if mint not in mints:
                    continue
                try:
                    pa = int((p or {}).get("uiTokenAmount", {}).get("amount", "0") or 0)
                    qa = int((q or {}).get("uiTokenAmount", {}).get("amount", "0") or 0)
                except (KeyError, TypeError, ValueError):
                    continue
                d = qa - pa
                if d == 0:
                    continue
                dec = (ref.get("uiTokenAmount") or {}).get("decimals", 0) or 0
                e = per_mint.setdefault(mint, [0, dec])
                e[0] += d
                e[1] = max(e[1], dec)
            # Native SOL on signer's own pubkey
            if WSOL_MINT in mints:
                sig_idx = account_keys.index(signer0) if signer0 in account_keys else -1
                if 0 <= sig_idx < len(pre_lam) and sig_idx < len(post_lam):
                    d = post_lam[sig_idx] - pre_lam[sig_idx]
                    if d != 0:
                        e = per_mint.setdefault(WSOL_MINT, [0, 9])
                        e[0] += d
            positives = [(m, d, dec) for m, (d, dec) in per_mint.items() if d > 0]
            negatives = [(m, d, dec) for m, (d, dec) in per_mint.items() if d < 0]
            if positives and negatives:
                paid_mint, paid_d, paid_dec = min(negatives, key=lambda x: x[1])
                recv_mint, recv_d, recv_dec = max(positives, key=lambda x: x[1])
                if paid_mint != recv_mint:
                    key = (prog_id, pool_addr, signer0, paid_mint, recv_mint)
                    a = agg.get(key)
                    if a is None:
                        a = {"in_amount": 0, "out_amount": 0,
                             "in_decimals": paid_dec, "out_decimals": recv_dec}
                        agg[key] = a
                    a["in_amount"]  += abs(paid_d)
                    a["out_amount"] += recv_d
            # Each matched counterparty (deduplicated by owner)
            seen_traders = {signer0}
            for c in pd["other_cands"]:
                if c["owner"] in seen_traders:
                    continue
                seen_traders.add(c["owner"])
                trader = c["owner"]
                t_in_mint  = c["out_mint"]
                t_in_amt   = c["out_amount"]
                t_in_dec   = c["out_decimals"]
                t_out_mint = c["in_mint"]
                t_out_amt  = c["in_amount"]
                t_out_dec  = c["in_decimals"]
                key = (prog_id, pool_addr, trader, t_in_mint, t_out_mint)
                a = agg.get(key)
                if a is None:
                    a = {"in_amount": 0, "out_amount": 0,
                         "in_decimals": t_in_dec, "out_decimals": t_out_dec}
                    agg[key] = a
                a["in_amount"]  += t_in_amt
                a["out_amount"] += t_out_amt

    rows = []
    swap_index = 0
    for (prog_id, pool_addr, trader, in_mint, out_mint), a in agg.items():
        ain  = a["in_amount"]  / (10 ** a["in_decimals"])  if a["in_decimals"]  else float(a["in_amount"])
        aout = a["out_amount"] / (10 ** a["out_decimals"]) if a["out_decimals"] else float(a["out_amount"])
        rows.append((
            slot, block_time, sig, tx_index, swap_index,
            DEX_NAMES[prog_id], trader, signer0, pool_addr,
            in_mint, out_mint,
            float(ain), float(aout), failed,
        ))
        swap_index += 1
    return rows


_TX_META_COLS = ["tx_sig", "slot", "fee_lamports", "jito_tip_lamports", "n_signers",
                 "router_program", "entry_program", "router_category", "wallet_signal",
                 "has_jitodontfront", "versioned", "err", "app_fee_lamports"]
_SOL_DELTA_COLS = ["tx_sig", "account_key", "pre_lamports", "post_lamports"]
_TOK_DELTA_COLS = ["tx_sig", "account_key", "mint", "pre_amount", "post_amount"]


def _insert_meta_deltas(con, pending_meta, pending_sol_deltas, pending_tok_deltas):
    """Flush the three native-meta tables with DataFrame INSERT..SELECT, as
    for the swaps insert. Each list is cleared in place. Must be called inside
    an open transaction. All three ingest flush sites call it."""
    if pending_meta:
        mdf = pd.DataFrame(pending_meta, columns=_TX_META_COLS)
        con.execute("INSERT INTO tx_meta_solana SELECT * FROM mdf")
        pending_meta.clear()
        del mdf
    if pending_sol_deltas:
        sdf = pd.DataFrame(pending_sol_deltas, columns=_SOL_DELTA_COLS)
        con.execute("INSERT INTO tx_balance_deltas SELECT * FROM sdf")
        pending_sol_deltas.clear()
        del sdf
    if pending_tok_deltas:
        # token amounts are HUGEINT and CAN exceed int64 (u64 balances up to 2^64-1).
        # DuckDB's pandas scan infers BIGINT from an object/int column and overflows,
        # so carry the two amount columns as strings and let DuckDB cast VARCHAR ->
        # HUGEINT in the INSERT (handles arbitrary magnitude, no precision loss).
        tdf = pd.DataFrame(
            [(s, a, m, str(p0), str(p1)) for (s, a, m, p0, p1) in pending_tok_deltas],
            columns=_TOK_DELTA_COLS)
        con.execute(
            "INSERT INTO tx_token_deltas "
            "SELECT tx_sig, account_key, mint, "
            "CAST(pre_amount AS HUGEINT), CAST(post_amount AS HUGEINT) FROM tdf")
        pending_tok_deltas.clear()
        del tdf


def extract_tx_meta_from_tx(tx: dict, slot: int):
    """Native per-tx fee / Jito-tip / router-app / balance-delta capture.

    Returns (meta_row, sol_delta_rows, tok_delta_rows). No extra RPC —
    everything comes from the meta dict we already hold at ingest.

      meta_row:      tuple matching tx_meta_solana column order.
      sol_delta_rows:[(sig, account_key, pre_lamports, post_lamports), ...] nonzero only.
      tok_delta_rows:[(sig, account_key, mint, pre_amount, post_amount), ...] nonzero only.

    The tx is jsonParsed-shaped (from normalize_b64_tx): accountKeys is the
    combined key list in canonical order (static + loadedAddresses.writable +
    readonly), which is exactly the order pre/postBalances are indexed by.
    """
    meta = tx.get("meta") or {}
    msg = tx.get("transaction", {}).get("message", {})
    sig_list = tx.get("transaction", {}).get("signatures") or []
    if not sig_list:
        return None, [], []
    sig = sig_list[0]

    # Combined account keys, same idiom as extract_transfers_from_tx.
    account_keys = msg["accountKeys"]

    fee_lamports = meta.get("fee")
    pre_lam  = meta.get("preBalances") or []
    post_lam = meta.get("postBalances") or []

    # Jito tip = sum(post-pre) over accounts in the tip set (balances are indexed
    # by the combined account-key array).
    jito_tip_lamports = 0
    m = min(len(pre_lam), len(post_lam), len(account_keys))
    for idx in range(m):
        if account_keys[idx] in _JITO_TIP_B58:
            jito_tip_lamports += post_lam[idx] - pre_lam[idx]

    # jitodontfront sentinel: any account key whose base58 begins with the prefix.
    has_jitodontfront = any(k.startswith("jitodontfront") for k in account_keys)

    # Nonzero SOL deltas. Same loop computes app_fee_lamports: lamports RECEIVED
    # by a known app/bot fee wallet in this tx.
    sol_delta_rows = []
    app_fee_lamports = 0
    for idx in range(m):
        if pre_lam[idx] != post_lam[idx]:
            sol_delta_rows.append((sig, account_keys[idx], pre_lam[idx], post_lam[idx]))
            if post_lam[idx] > pre_lam[idx] and account_keys[idx] in _WALLET_FEE_B58:
                app_fee_lamports += post_lam[idx] - pre_lam[idx]

    # Nonzero SPL token deltas: match pre/post token balances by
    # (accountIndex, mint), because a tx can close a token account and re-init
    # the same index for a different mint, so pre and post carry different mints
    # at that index. Raw integer `amount` (HUGEINT).
    tok_delta_rows = []
    pre_map: dict = {}
    for b in (meta.get("preTokenBalances") or []):
        ai = b.get("accountIndex")
        if ai is None or ai >= len(account_keys):
            continue
        try:
            amt = int((b.get("uiTokenAmount") or {}).get("amount", "0") or 0)
        except (TypeError, ValueError):
            continue
        pre_map[(ai, b.get("mint", ""))] = amt
    post_map: dict = {}
    for b in (meta.get("postTokenBalances") or []):
        ai = b.get("accountIndex")
        if ai is None or ai >= len(account_keys):
            continue
        try:
            amt = int((b.get("uiTokenAmount") or {}).get("amount", "0") or 0)
        except (TypeError, ValueError):
            continue
        post_map[(ai, b.get("mint", ""))] = amt
    for key in set(pre_map) | set(post_map):
        ai, mint = key
        p0 = pre_map.get(key, 0)
        p1 = post_map.get(key, 0)
        if p0 != p1:
            tok_delta_rows.append((sig, account_keys[ai], mint, p0, p1))

    # n_signers: the signature count (== num_required_sigs for a valid tx).
    n_signers = len(sig_list)
    # versioned: normalize_b64_tx passes through `version` (0/"legacy"/None).
    versioned = tx.get("version") not in (None, "legacy")
    err = meta.get("err") is not None

    # Router/app classification. classify_swap wants a `dec` dict of raw-byte
    # program ids (prog_set) + raw-byte account keys (all_keys) + top_instrs.
    # This tx is jsonParsed (base58 strings), so convert with _fast_b58decode to
    # match exactly what classify.py (which pre-decodes its constants) compares
    # against. Program ids = all top-level + inner-instruction programs.
    router_program = entry_program = router_category = wallet_signal = None
    try:
        all_keys_raw = []
        for k in account_keys:
            try:
                all_keys_raw.append(_fast_b58decode(k))
            except Exception:  # noqa: BLE001
                pass
        top_instrs = []
        prog_set = set()
        router_default = None
        for prog_id, _accs, _data, is_inner in _all_instructions(msg, meta):
            if not prog_id:
                continue
            try:
                praw = _fast_b58decode(prog_id)
            except Exception:  # noqa: BLE001
                continue
            prog_set.add(praw)
            if not is_inner:
                # classify reads (prog_b58, prog_raw, accts, data); only the
                # first two fields matter for entry_program selection.
                top_instrs.append((prog_id, praw, None, None))
                # router_program default for the 'unknown' category = first
                # top-level non-infra program.
                if router_default is None and prog_id not in _INFRA_B58:
                    router_default = prog_id
        dec = {"prog_set": prog_set, "all_keys": all_keys_raw,
               "top_instrs": top_instrs, "router_program": router_default}
        cls = _classify_swap(dec)
        router_program = cls.get("router_program")
        entry_program = cls.get("entry_program")
        router_category = cls.get("router_category")
        wallet_signal = cls.get("wallet_signal")
    except Exception as e:  # noqa: BLE001 — a classify exception keeps the meta row
        # The router/app columns of that row stay NULL. The first exception per
        # process is printed, so these rows are not mistaken for unknown ones.
        if not _classify_warned:
            print(f"[warn] classify_swap raised ({type(e).__name__}: {e}); "
                  f"router/app columns of the affected txs are NULL.", file=sys.stderr)
            _classify_warned.append(True)

    meta_row = (sig, slot, fee_lamports, jito_tip_lamports, n_signers,
                router_program, entry_program, router_category, wallet_signal,
                has_jitodontfront, versioned, err, app_fee_lamports)
    return meta_row, sol_delta_rows, tok_delta_rows


# ---------------------------------------------------------------------------
# Multi-process worker pool
# ---------------------------------------------------------------------------
#
# Architecture: N worker processes each fetch + decode their slice of slots.
# Each worker pushes per-slot results to a Queue. The parent process is the
# sole DB writer — it drains the queue and commits in batches. DuckDB only
# tolerates one writer at a time, so this is the safe pattern.
#
# Run order:
#   parent: build to-do list (slots not in ingested_slots), split into chunks,
#           spawn workers, drain queue, write to DB, print progress.
#   worker: run an asyncio event loop that fetches its slot slice and pushes
#           {"slot":S, "status":..., "rows":[...]} to the queue. Workers do
#           NOT touch the DB.

def _worker_process(rpc_url: str, concurrency: int, slot_chunk: list,
                    out_queue: "mp.Queue", worker_id: int):
    """Worker entry-point. Fetches `slot_chunk` and pushes results to `out_queue`.

    Runs an asyncio event loop that fetches and decodes one slot per task. Workers
    are fully independent — they don't share state with each other or the parent
    except via the queue.
    """
    cfg["rpc_url"] = rpc_url

    async def run():
        sem = asyncio.Semaphore(concurrency)
        connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
        async with aiohttp.ClientSession(connector=connector) as session:

            async def process_one(slot: int):
                async with sem:
                    try:
                        resp = await rpc_call(session, "getBlock", [
                            slot, {
                                "encoding": "base64",
                                "transactionDetails": "full",
                                "rewards": True,
                                "maxSupportedTransactionVersion": 0,
                            }
                        ])
                    except RpcFatal:
                        return slot, "skipped", [], [], [], [], [], None
                    except RpcRetriable:
                        return slot, "failed", [], [], [], [], [], None
                block = resp.get("result")
                if block is None:
                    return slot, "skipped", [], [], [], [], [], None
                block_time = block.get("blockTime", 0)
                # Extract block leader from Fee reward (free piggyback on rewards=True)
                leader = None
                for rw in (block.get("rewards") or []):
                    if rw.get("rewardType") == "Fee":
                        leader = rw.get("pubkey")
                        break
                swap_rows: list = []
                transfer_rows: list = []
                meta_rows: list = []
                sol_delta_rows: list = []
                tok_delta_rows: list = []
                for i, tx_b64 in enumerate(block.get("transactions", [])):
                    if not has_dex_program_in_b64_tx(tx_b64):
                        continue
                    try:
                        tx = normalize_b64_tx(tx_b64)
                    except Exception:
                        continue
                    swap_rows.extend(extract_swaps_from_tx(tx, slot, block_time, i))
                    transfer_rows.extend(extract_transfers_from_tx(tx, slot, block_time, i))
                    m_row, sol_d, tok_d = extract_tx_meta_from_tx(tx, slot)
                    if m_row is not None:
                        meta_rows.append(m_row)
                        sol_delta_rows.extend(sol_d)
                        tok_delta_rows.extend(tok_d)
                return slot, "ok", swap_rows, transfer_rows, meta_rows, sol_delta_rows, tok_delta_rows, leader

            # Process in batches of 50 to avoid spawning too many tasks at once
            BATCH = 50
            for i in range(0, len(slot_chunk), BATCH):
                batch = slot_chunk[i:i + BATCH]
                results = await asyncio.gather(*[process_one(s) for s in batch], return_exceptions=True)
                for s, r in zip(batch, results):
                    if isinstance(r, Exception):
                        # An unexpected exception marks the slot failed (parent will retry)
                        r = (s, "failed", [], [], [], [], [], None)
                    slot, status, swap_rows, transfer_rows, meta_rows, sol_d, tok_d, leader = r
                    out_queue.put((slot, status, swap_rows, transfer_rows,
                                   meta_rows, sol_d, tok_d, leader))

    try:
        asyncio.run(run())
    finally:
        # Signal completion to the parent (8-tuple shape, matches the data tuples).
        out_queue.put(("__DONE__", worker_id, None, None, None, None, None, None))


def ingest_multiprocess(start_slot: int, end_slot: int, con,
                         n_workers: int, concurrency_per_worker: int) -> int:
    """Multi-process ingest. Parent owns the DB write lock; workers fetch+decode.

    Splits the slot range across N workers, each running its own asyncio loop
    with its own RPC connection pool. Results flow through a multiprocessing
    Queue back to the parent, which is the sole writer.

    Retries are handled at the parent level: failed slots are collected and
    re-distributed to workers for up to 3 retry rounds.
    """
    all_slots = list(range(start_slot, end_slot + 1))
    done = {r[0] for r in con.execute(
        "SELECT slot FROM ingested_slots WHERE slot >= ? AND slot <= ?",
        [start_slot, end_slot]
    ).fetchall()}
    slots_to_try = [s for s in all_slots if s not in done]
    print(f"  {len(done)} slots already ingested, {len(slots_to_try)} remaining")
    print(f"  multi-process: workers={n_workers}  concurrency/worker={concurrency_per_worker}")

    total_swaps = 0
    n_skipped_slots = 0
    n_failed_total = 0
    retry_round = 0
    t0 = time.time()

    while slots_to_try:
        retry_round += 1
        failed_this_round: list[int] = []

        # Split slots evenly across workers (round-robin so contiguous slot
        # locality is preserved per worker for RPC-side caching).
        chunks = [[] for _ in range(n_workers)]
        for i, s in enumerate(slots_to_try):
            chunks[i % n_workers].append(s)

        # Spawn workers. Use a Queue with bounded size to provide back-pressure
        # so workers don't run far ahead of the DB writer.
        out_queue: mp.Queue = mp.Queue(maxsize=1000)
        workers = []
        for wid, chunk in enumerate(chunks):
            if not chunk:
                continue
            p = mp.Process(
                target=_worker_process,
                args=(cfg["rpc_url"], concurrency_per_worker, chunk, out_queue, wid),
                daemon=False,
            )
            p.start()
            workers.append(p)

        # Parent: drain the queue and commit per-batch
        pending_rows: list = []
        pending_transfers: list = []
        pending_meta: list = []
        pending_sol_deltas: list = []
        pending_tok_deltas: list = []
        pending_ingested: list = []
        pending_leaders: list = []   # (slot, leader_pubkey_or_None)
        BATCH_COMMIT = 50              # commit every N completed slots
        CHECKPOINT_EVERY = 1000        # checkpoint every N completed slots (bounds WAL/memory)
        progress_every = 200           # print rate every N completed slots
        done_slots = 0
        last_commit = 0                # done_slots at last commit
        last_ckpt = 0                  # done_slots at last checkpoint
        workers_done = 0
        while workers_done < len(workers):
            item = out_queue.get()  # blocks
            if item[0] == "__DONE__":
                workers_done += 1
                continue
            slot, status, swap_rows, transfer_rows, meta_rows, sol_d, tok_d, leader = item
            if status == "ok":
                pending_rows.extend(swap_rows)
                pending_transfers.extend(transfer_rows)
                pending_meta.extend(meta_rows)
                pending_sol_deltas.extend(sol_d)
                pending_tok_deltas.extend(tok_d)
                pending_ingested.append((slot,))
                pending_leaders.append((slot, leader))
            elif status == "skipped":
                n_skipped_slots += 1
                pending_ingested.append((slot,))
                # No leader for skipped slots.
            else:  # failed
                failed_this_round.append(slot)
            done_slots += 1

            # Periodic commit — gate on total drained slots, not just ingested
            # ones, so a failed-slot storm can't let pending_rows grow unbounded.
            if done_slots - last_commit >= BATCH_COMMIT:
                last_commit = done_slots
                con.execute("BEGIN")
                if pending_rows:
                    df = pd.DataFrame(pending_rows, columns=[
                        "slot","block_time","tx_sig","tx_index","swap_index","program",
                        "trader","signer","pool","token_in","token_out","amount_in","amount_out","failed"
                    ])
                    con.execute("INSERT INTO swaps SELECT * FROM df")
                    total_swaps += len(pending_rows)
                    pending_rows.clear()
                    del df
                if pending_transfers:
                    tdf = pd.DataFrame(pending_transfers, columns=[
                        "slot","block_time","tx_sig","tx_index","transfer_index",
                        "mint","amount","sender_ata","recipient_ata",
                        "sender_owner","recipient_owner","signer"
                    ])
                    con.execute("INSERT INTO token_transfers SELECT * FROM tdf")
                    pending_transfers.clear()
                    del tdf
                _insert_meta_deltas(con, pending_meta, pending_sol_deltas, pending_tok_deltas)
                if pending_leaders:
                    con.executemany("INSERT OR IGNORE INTO slot_leaders(slot, leader) VALUES (?, ?)",
                                    pending_leaders)
                    pending_leaders.clear()
                # Guard: the commit gate is done_slots-based, so a failed-slot storm
                # (RPC outage) can fire it with pending_ingested empty; duckdb raises
                # InvalidInputException on executemany with an empty list.
                if pending_ingested:
                    con.executemany("INSERT OR IGNORE INTO ingested_slots(slot) VALUES (?)",
                                    pending_ingested)
                    pending_ingested.clear()
                con.execute("COMMIT")
                # Checkpoint on an independent slot counter so it fires reliably
                # every CHECKPOINT_EVERY slots regardless of commit-batch alignment.
                if done_slots - last_ckpt >= CHECKPOINT_EVERY:
                    con.execute("CHECKPOINT")
                    last_ckpt = done_slots

            # Progress
            if done_slots % progress_every == 0:
                elapsed = time.time() - t0
                rate = done_slots / elapsed if elapsed > 0 else 0
                remaining = len(slots_to_try) - done_slots
                eta = int(remaining / rate) if rate > 0 else 0
                print(f"  r{retry_round} {done_slots}/{len(slots_to_try)} slots  "
                      f"swaps={total_swaps:,}  {rate:.1f} slots/s  eta={eta}s",
                      flush=True)

        # Final flush of this round
        if (pending_rows or pending_transfers or pending_meta
                or pending_sol_deltas or pending_tok_deltas
                or pending_ingested or pending_leaders):
            con.execute("BEGIN")
            if pending_rows:
                df = pd.DataFrame(pending_rows, columns=[
                    "slot","block_time","tx_sig","tx_index","swap_index","program",
                    "trader","signer","pool","token_in","token_out","amount_in","amount_out","failed"
                ])
                con.execute("INSERT INTO swaps SELECT * FROM df")
                total_swaps += len(pending_rows)
                pending_rows.clear()
            if pending_transfers:
                tdf = pd.DataFrame(pending_transfers, columns=[
                    "slot","block_time","tx_sig","tx_index","transfer_index",
                    "mint","amount","sender_ata","recipient_ata",
                    "sender_owner","recipient_owner","signer"
                ])
                con.execute("INSERT INTO token_transfers SELECT * FROM tdf")
                pending_transfers.clear()
            _insert_meta_deltas(con, pending_meta, pending_sol_deltas, pending_tok_deltas)
            if pending_leaders:
                con.executemany("INSERT OR IGNORE INTO slot_leaders(slot, leader) VALUES (?, ?)",
                                pending_leaders)
                pending_leaders.clear()
            if pending_ingested:
                con.executemany("INSERT OR IGNORE INTO ingested_slots(slot) VALUES (?)",
                                pending_ingested)
                pending_ingested.clear()
            con.execute("COMMIT")
            con.execute("CHECKPOINT")

        # Reap workers
        for p in workers:
            p.join(timeout=30)
            if p.is_alive():
                print(f"  [warn] worker {p.pid} alive 30 s after join, terminating")
                p.terminate()

        if not failed_this_round:
            break
        if retry_round >= 3:
            n_failed_total = len(failed_this_round)
            print(f"  giving up on {n_failed_total} slots after {retry_round} rounds; "
                  f"they will be retried on next invocation", flush=True)
            break
        print(f"  retry round {retry_round+1}: re-queueing {len(failed_this_round)} failed slots",
              flush=True)
        slots_to_try = failed_this_round
        time.sleep(2.0)

    print(f"\nIngestion finished: total_swaps={total_swaps:,}  "
          f"slots_skipped(leader)={n_skipped_slots}  "
          f"slots_failed(transient)={n_failed_total}")
    return total_swaps


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rpc",        default=cfg["rpc_url"])
    parser.add_argument("--db",         default=cfg["db_path"])
    parser.add_argument("--start-slot", type=int, required=True)
    parser.add_argument("--slots",      type=int, default=1000)
    parser.add_argument("--concurrency",type=int, default=cfg["concurrency"],
                        help="RPC concurrency per worker process")
    parser.add_argument("--workers",    type=int, default=1,
                        help="Number of worker processes that fetch and decode; "
                             "the parent process is the only DB writer.")
    args = parser.parse_args()

    cfg["rpc_url"]     = args.rpc
    cfg["concurrency"] = args.concurrency

    if not cfg["rpc_url"]:
        sys.exit("error: no RPC URL configured — set SOLANA_RPC_URL or pass --rpc")

    end_slot = args.start_slot + args.slots - 1
    print(f"Ingesting slots {args.start_slot}–{end_slot} ({args.slots} slots)")
    print(f"  db={args.db}  workers={args.workers}  concurrency/worker={cfg['concurrency']}")

    con = duckdb.connect(args.db, config={"TimeZone": "UTC"})
    # Hard backstop on the writer's memory: prevents the parent process from
    # ballooning if WAL/version state ever grows faster than CHECKPOINT reclaims.
    con.execute("PRAGMA memory_limit='3GB'")
    init_db(con)

    t0 = time.time()
    # The parent owns the DB; N async workers fetch and decode.
    n = ingest_multiprocess(args.start_slot, end_slot, con,
                            n_workers=args.workers,
                            concurrency_per_worker=args.concurrency)
    elapsed = time.time() - t0

    print(f"\nDone: {n} swaps in {elapsed:.1f}s ({args.slots/elapsed:.0f} slots/s)")
    row = con.execute("SELECT COUNT(*), COUNT(DISTINCT pool), COUNT(DISTINCT trader) FROM swaps").fetchone()
    print(f"DB totals: {row[0]} swaps, {row[1]} pools, {row[2]} traders")
    con.close()


if __name__ == "__main__":
    # Workers start with 'spawn' on macOS and with the platform default elsewhere.
    if sys.platform == "darwin":
        mp.set_start_method("spawn", force=True)
    main()
