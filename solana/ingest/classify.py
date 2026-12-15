#!/usr/bin/env python3
"""Classify a decoded Solana swap tx by router and wallet app.

Program IDs of known apps (Jupiter, DEXes, aggregators) and app fee accounts.
Consumes the minimal `dec` dict built in fetch_swaps_solana.extract_tx_meta_from_tx.

Wallet-vs-aggregator is not a clean partition. A labeled fee account is a
positive signal. Zero-fee integrators (direct Jupiter API, Solflare, Backpack)
look the same on chain, so wallet_signal is set only when there is an on-chain
fingerprint and is None otherwise.
"""
from base58 import b58decode

# ---- aggregators / routers ----
JUPITER = {
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4": "jupiter_v6",
    "JUP4Fb2cqiRUcaTHdrPC8h2gNsA2ETXiPDD33WcGuJB": "jupiter_v4",
    "JUP3c2Uh3WA4Ng34tw6kPd2G4C5BB21Xo36Je1s32Ph": "jupiter_v3",
    "JUP2jxvXaqu7NQY1GmNF4m1vodw12LVXYxbFL2uJvfo": "jupiter_v2",
}
OTHER_AGG = {
    "DF1ow4tspfHX9JwWJsAb9epbkA8hmpSEAtxXy1V27QBH": "dflow",
    "6m2CDdhRgxpH4WjvdzxAYbGxwdGUz5MziiL5jek2kBma": "okx",
}

# ---- DEX / AMM programs (direct-to-DEX) ----
DEX = {
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8": "raydium_amm_v4",
    "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK": "raydium_clmm",
    "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C": "raydium_cpmm",
    "routeUGWgWzqBWFcrCfv8tritsqukccJPu3q5GPP3xS": "raydium_route",
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc": "orca_whirlpool",
    "9W959DqEETiGZocYWCQPaJ6sBmUzgfxXfqGeTEdp3aQP": "orca_v2",
    "DjVE6JNiYqPL2QXyCUUh8rNjHrbz9hXHNYt99MQ59qw1": "orca_v1",
    "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo": "meteora_dlmm",
    "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB": "meteora_pools",
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P": "pumpfun",
    "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA": "pumpswap",
    "2wT8Yq49kHgDzXuPxZSaeLaH1qbmGXtEyPy64bL7aD3c": "lifinity_v2",
    "PhoeNiXZ8ByJGLkxNfZRnkUfjvmuYqLR89jjFHGqdXY": "phoenix",
    "srmqPvymJeFKQ4zGQed1GFppgkRHL9kaELCbyksJtPX": "openbook",
    "opnb2LAfJYbRMAHHvqjCwQxanZn7ReEHp1k81EohpZb": "openbook_v2",
}

# ---- wallet / front-end fee collector fingerprints (labeled accounts) ----
# Published fee-recipient wallets of Solana trading apps / Telegram bots.
# Sources:
#   - Dune spellbook: dbt_subprojects/solana/models/_sector/dex/bot_trades/solana/platforms/*.sql
#   - DefiLlama dimension-adapters: fees/*.ts, dexs/*.ts
WALLET_FEE_ACCOUNTS = {
    # -- Phantom "Swap Fees" collector (Solscan label; also DefiLlama fees/phantom.ts)
    "25mYnjJ2MXHZH6NvTTdA63JvjgRVcuiaj6MRiEQNs1Dq": "phantom",
    # -- DefiLlama fees/phantom.ts (7 further Phantom swap-fee wallets)
    "9yj3zvLS3fDMqi1F8zhkaWfq8TZpZWHe6cz1Sgt7djXf": "phantom",
    "8psNvWTrdNTiVRNzAgsou9kETXNJm2SXZyaKuJraVRtf": "phantom",
    "CnmA6Zb8hLrG33AT4RTzKdGv1vKwRBKQQr8iNckvv8Yg": "phantom",
    "2rQZb9xqQGwoCMDkpabbzDB9wyPTjSPj9WNhJodTaRHm": "phantom",
    "9gnLg6NtVxaASvxtADLFKZ9s8yHft1jXb1Vu6gVKvh1J": "phantom",
    "wtpXRqKLdGc7vpReogsRugv6EFCw4HBHcxm8pFcR84a": "phantom",
    "D1NJy3Qq3RKBG29EDRj28ozbGwnhmM5yBUp8PonSYUnm": "phantom",
    # -- DefiLlama fees/axiom.ts (20 rotating fee wallets, 0.75-1% per-trade fee)
    "7LCZckF6XXGQ1hDY6HFXBKWAtiUgL9QY5vj1C4Bn1Qjj": "axiom",
    "4V65jvcDG9DSQioUVqVPiUcUY9v6sb6HKtMnsxSKEz5S": "axiom",
    "CeA3sPZfWWToFEBmw5n1Y93tnV66Vmp8LacLzsVprgxZ": "axiom",
    "AaG6of1gbj1pbDumvbSiTuJhRCRkkUNaWVxijSbWvTJW": "axiom",
    "7oi1L8U9MRu5zDz5syFahsiLUric47LzvJBQX6r827ws": "axiom",
    "9kPrgLggBJ69tx1czYAbp7fezuUmL337BsqQTKETUEhP": "axiom",
    "DKyUs1xXMDy8Z11zNsLnUg3dy9HZf6hYZidB6WodcaGy": "axiom",
    "4FobGn5ZWYquoJkxMzh2VUAWvV36xMgxQ3M7uG1pGGhd": "axiom",
    "76sxKrPtgoJHDJvxwFHqb3cAXWfRHFLe3VpKcLCAHSEf": "axiom",
    "H2cDR3EkJjtTKDQKk8SJS48du9mhsdzQhy8xJx5UMqQK": "axiom",
    "8m5GkL7nVy95G4YVUbs79z873oVKqg2afgKRmqxsiiRm": "axiom",
    "4kuG6NsAFJNwqEkac8GFDMMheCGKUPEbaRVHHyFHSwWz": "axiom",
    "8vFGAKdwpn4hk7kc1cBgfWZzpyW3MEMDATDzVZhddeQb": "axiom",
    "86Vh4XGLW2b6nvWbRyDs4ScgMXbuvRCHT7WbUT3RFxKG": "axiom",
    "DZfEurFKFtSbdWZsKSDTqpqsQgvXxmESpvRtXkAdgLwM": "axiom",
    "5L2QKqDn5ukJSWGyqR4RPvFvwnBabKWqAqMzH4heaQNB": "axiom",
    "DYVeNgXGLAhZdeLMMYnCw1nPnMxkBN7fJnNpHmizTrrF": "axiom",
    "Hbj6XdxX6eV4nfbYTseysibp4zZJtVRRPn2J3BhGRuK9": "axiom",
    "846ah7iBSu9ApuCyEhA5xpnjHHX7d4QJKetWLbwzmJZ8": "axiom",
    "5BqYhuD4q1YD3DMAYkc1FeTu9vqQVYYdfBAmkZjamyZg": "axiom",
    # -- DefiLlama fees/photon.ts + Solscan label (single aggregator fee wallet)
    "AVUCZyuT35YSuj4RH7fwiyPu82Djn2Hfg7y2ND2XcnZH": "photon",
    # -- DefiLlama fees/bullx.ts (current since 2024-11-16 / pre-2024-11-16)
    "9RYJ3qr5eU5xAooqVcbmdeusjcViL5Nkiq7Gske3tiKq": "bullx",
    "F4hJ3Ee3c5UuaorKAMfELBjYCjiiLH75haZTKqTywRP3": "bullx",
    # -- Dune spellbook trojan + DefiLlama dexs/trojan (main TG-bot wallets)
    "9yMwSPk9mrXSN7yDHUuZurAh1sjbJsfpUqjZ7SvVtdco": "trojan",
    "BBYXdwhqbCxVRVtnuMTTxh8biNisz3ZxsnHfr44jXytR": "trojan",
    # -- DefiLlama dexs/trojan (web-terminal fee wallets)
    "92Med3qeK7duC5iiYsHX38H2f2twJfRsSx93oNrza2VH": "trojan",
    "2jwHNxavSoMZMEDbT1eV9PcPt5dDcayCqM6MkgaPpmWQ": "trojan",
    "65gDv7pZQCZELsNpNYSFEBtNFpWZAbxmRFB6BGMqFkHH": "trojan",
    "BWgb8wR1FEGiu1jCDSKuHKf752W27b4iN6SvoNCiK4qp": "trojan",
    "8jgg7moFJkHyTtAv9M6RBSPMp2oXeXhuiUMKW8YbYCWn": "trojan",
    # -- DefiLlama fees/gmgnai.ts (9 fee wallets; sweep to treasury GbYZ7hHx...)
    "BB5dnY55FXS1e1NXqZDwCzgdYJdMCj3B92PU6Q5Fb6DT": "gmgn",
    "7sHXjs1j7sDJGVSMSPjD1b4v3FD6uRSvRWfhRdfv5BiA": "gmgn",
    "HeZVpHj9jLwTVtMMbzQRf6mLtFPkWNSg11o68qrbUBa3": "gmgn",
    "ByRRgnZenY6W2sddo1VJzX9o4sMU4gPDUkcmgrpGBxRy": "gmgn",
    "DXfkEGoo6WFsdL7x6gLZ7r6Hw2S6HrtrAQVPWYx2A1s9": "gmgn",
    "3t9EKmRiAUcQUYzTZpNojzeGP1KBAVEEbDNmy6wECQpK": "gmgn",
    "DymeoWc5WLNiQBaoLuxrxDnDRvLgGZ1QGsEoCAM7Jsrx": "gmgn",
    "dBhdrmwBkRa66XxBuAK4WZeZnsZ6bHeHCCLXa3a8bTJ": "gmgn",
    "6TxjC5wJzuuZgTtnTMipwwULEbMPx5JPW3QwWkdTGnrn": "gmgn",
    # -- Dune spellbook bloom + DefiLlama fees/bloom.ts (single fee wallet)
    "7HeD6sLLqAnKVRuSfc1Ko3BSPMNKWgGTiWLKXJF31vKM": "bloom",
    # -- Dune spellbook maestro + DefiLlama fees/maestro.ts
    "FRMxAnZgkW58zbYcE7Bxqsg99VWpJh6sMP5xLzAWNabN": "maestro",
    "MaestroUL88UBnZr3wfoN7hqmNWFi3ZYCGqZoJJHE36": "maestro",
    # -- Dune spellbook banana_gun + DefiLlama fees/banana-gun-trading.ts
    "8r2hZoDfk5hDWJ1sDujAi2Qr45ZyZw5EQxAXiMZWLKh2": "bananagun",
    "4BBNEVRgrxVKv9f7pMNE788XM1tt379X9vNjpDH2KCL7": "bananagun",
    "47hEzz83VFR23rLTEeVm9A7eFzjJwjvdupPPmX3cePqF": "bananagun",
    # -- Dune spellbook banana_gun (spellbook-only fee receivers)
    "Cj297UauzMX64FU9dKJZRUBWszJ7tEWpVheasq4CfATV": "bananagun",
    "HKMh8nV3ysSofRi23LsfVGLGQKB415QAEfZT96kCcVj4": "bananagun",
    "7tQiiBdKoScWQkB1RmVuML7DBGnR31cuKPEtMM7Vy5SA": "bananagun",
    "EMbqD9Y9jLXEa3RbCR8AsEW1kVa3EiJgDLVgvKh4qNFP": "bananagun",
    "Lk693UiTzQC4vobasRS1QGcYA9D6RGYLjHp1bWreQtM": "bananagun",
    # -- Dune spellbook pepe_boost + DefiLlama fees/pepeboost (single fee wallet)
    "G9PhF9C9H83mAjjkdJz4MDqkufiTPMJkx7TnKE1kFyCp": "pepeboost",
    # -- Dune spellbook sol_trading_bot + DefiLlama fees/sol-trading-bot
    "HEPL5rTb6n1Ax6jt9z2XMPFJcDe9bSWvWQpsK7AMcbZg": "sol_trading_bot",
    "K1LRSA1DSoKBtC5DkcvnermRQ62YxogWSCZZPWQrdG5": "sol_trading_bot",
    "F34kcgMgCF7mYWkwLN3WN7KrFprr2NbwxuLvXx4fbztj": "sol_trading_bot",
    "96aFQc9qyqpjMfqdUeurZVYRrrwPJG2uPV6pceu4B1yb": "sol_trading_bot",
    # -- DefiLlama fees/sol-trading-bot (4 further wallets)
    "BTQyUXhxiLrFPD5JUANCwg4ViibmNY39McmWk4bVNxLA": "sol_trading_bot",
    "4vfFG2xGZsjXQgA6ZCTzA1PgUGLppFHY9eGnh3ZVGUuz": "sol_trading_bot",
    "A7XTexV13EPnhtH55qhT7qmFkgYCMAMnfXk89VWu9PCJ": "sol_trading_bot",
    "GreGavLfh5sK1BeQ2WYvmk352wbyNNzQdCmqWCV8QSib": "sol_trading_bot",
    # -- Dune spellbook shuriken + DefiLlama fees/shuriken.ts
    "9cSuF94JWPb1HQzWMcifJzkoggwAtfjsojcUqny5XuJy": "shuriken",
    "shuvodtwMMFFB6KmqCDYaiAe1hRokCVwr4LkT1pLAL5": "shuriken",
    "shrknHaCuVXmahvxLER4Qm9vooBzhbYsMP7HnAAS9Hn": "shuriken",
    # -- Dune spellbook nova / DefiLlama fees/nova (two vanity wallets)
    "noVaE91mUL5jTb8e9Vf6dqJdNPzJpEQ3uAdnQ8h4nVz": "nova",
    "noVakKQGTTjpHARvecAUbVnc85AatCLm3ijDFk8JXZB": "nova",
    # -- DefiLlama fees/vectorfun.ts (11 fee wallets)
    "EvMii962PiDkygT6qHWVTDamadqhDyHu4Mco7aNfRsp8": "vector",
    "5Arp4KGGXdobT8LxSBLRLUDYEa3rh77frgEYsvTHTYka": "vector",
    "5W3rMZSgus2mQVb2dYA9qR8Z1YLzcu5fjBNm8P3wmoEw": "vector",
    "GdZJRqonwzeWRneFVrniwU5PeQqJa7bB8G12qdQqhU1H": "vector",
    "7etTJL5WnHidy4AD1JbwBo76BtPtnxAmRRbG7un6QjYX": "vector",
    "66eUcZJT8BNQZoGiLGfv9yBts2uxWQxCy3UuBnDT5rG1": "vector",
    "BtqgEzQDCH3JFjJ6hFRsQB7Aacg9zmV6yDR96vH5vyC5": "vector",
    "s1gnrNn3b3zs1MCAGYzXsBn13v41HP9nq4JZZGpLESL": "vector",
    "9ZeKZdYzVii2a22ajnXSkVrqkwkkyjWpkjT3oVyEqw46": "vector",
    "8YihpEuQnMoRYgRPdWSPbVLXmP8Fwzzbr8YZCYY6Fmf1": "vector",
    "9umoGVjHCM5mm4UTyjq9QstAvg2DxdhgdECBuqkjji6x": "vector",
    # -- DefiLlama fees/jupiter.ts (Ultra fee dest pre-2025-02-17, then 24 collectors)
    "9hdBK7FUzv4NjZbtYfm39F5utJyFsmCwbF9Mow5Pr1sN": "jupiter_ultra",
    "BQ72nSv9f3PRyRKCBnHLVrerrv37CYTHm5h3s9VSGQDV": "jupiter_ultra",
    "2MFoS3MPtvyQ4Wh4M9pdfPjz6UhVoNbFbGJAskCPCj3h": "jupiter_ultra",
    "HU23r7UoZbqTUuh3vA7emAGztFtqwTeVips789vqxxBw": "jupiter_ultra",
    "3CgvbiM3op4vjrrjH2zcrQUwsqh5veNVRjFCB9N6sRoD": "jupiter_ultra",
    "6LXutJvKUw8Q5ue2gCgKHQdAN4suWW8awzFVC6XCguFx": "jupiter_ultra",
    "CapuXNQoDviLvU1PxFiizLgPNQCxrsag1uMeyk6zLVps": "jupiter_ultra",
    "GGztQqQ6pCPaJQnNpXBgELr5cs3WwDakRbh1iEMzjgSJ": "jupiter_ultra",
    "9nnLbotNTcUhvbrsA6Mdkx45Sm82G35zo28AqUvjExn8": "jupiter_ultra",
    "3LoAYHuSd7Gh8d7RTFnhvYtiTiefdZ5ByamU42vkzd76": "jupiter_ultra",
    "DSN3j1ykL3obAVNv7ZX49VsFCPe4LqzxHnmtLiPwY6xg": "jupiter_ultra",
    "69yhtoJR4JYPPABZcSNkzuqbaFbwHsCkja1sP1Q2aVT5": "jupiter_ultra",
    "6U91aKa8pmMxkJwBCfPTmUEfZi6dHe7DcFq2ALvB2tbB": "jupiter_ultra",
    "7iWnBRRhBCiNXXPhqiGzvvBkKrvFSWqqmxRyu9VyYBxE": "jupiter_ultra",
    "4xDsmeTWPNjgSVSS1VTfzFq3iHZhp77ffPkAmkZkdu71": "jupiter_ultra",
    "GP8StUXNYSZjPikyRsvkTbvRV1GBxMErb59cpeCJnDf1": "jupiter_ultra",
    "HFqp6ErWHY6Uzhj8rFyjYuDya2mXUpYEk8VW75K9PSiY": "jupiter_ultra",
    "6zQecXhjYTifDGYxbW7vRTQBrBYsi1Uac6BEJ4WzefWS": "jupiter_ultra",
    "GgY8theL9n9hQPoz2keQM8y6z8T6G6BH9FPLjBtkF9Hd": "jupiter_ultra",
    "G4FUwFD1h4tb4R6jkZXuoyst7YNbYTcJH3MvCUguss6E": "jupiter_ultra",
    "F2Xjd4ZJYz6SfszyUVGzLUzAHRRhfU2iJacCfW5GCJHM": "jupiter_ultra",
    "3cHRcBKWbJeL2qyjgQ8wdSYxmRYW1ZyC2nVqTakAj57G": "jupiter_ultra",
    "6Ugimjtgk7rk5SbZNzcYvZiM3P6ki4Uq3QGtTHWNn8co": "jupiter_ultra",
    "4QKRxAfawktf6szGUP456AqBvaKSnmuGy91QnqdBDSke": "jupiter_ultra",
    "9kiYqGSb1nbYMc5xxZQHhKvJR57LLAHVyDvSQ3FHjDPK": "jupiter_ultra",
    # -- DefiLlama fees/moonshot.ts (DEX Screener Moonshot launchpad)
    "3udvfL24waJcLhskRAsStNMoNUvtyXdxrWQz4hgi953N": "moonshot",
    # -- DefiLlama fees/moonshot-money.ts (Moonshot Money app, separate product)
    "5wkyL2FLEcyUUgc3UeGntHTAfWfzDrVuxMnaMm7792Gk": "moonshot_money",
    # -- Dune spellbook bonkbot
    "ZG98FUCjb8mJ824Gbs6RsgVmr1FhXb2oNiJHa2dwmPd": "bonkbot",
    # -- Dune spellbook padre
    "J5XGHmzrRmnYWbmw45DbYkdZAU2bwERFZ11qCDXPvFB5": "padre",
    # -- Dune spellbook jupbot
    "H2mM9cXi42efgwkSzTRKMVaWHrqJJx1nzNdV1NxWaHjC": "jupbot",
    # -- Dune spellbook mev_x
    "3kxSQybWEeQZsMuNWMRJH4TxrhwoDwfv41TNMLRzFP5A": "mevx",
    "BS3CyJ9rRC4Tp8G7f86r6hGvuu3XdrVGNVpbNM9U5WRZ": "mevx",
    "4Lpvp1q69SHentfYcMBUrkgvppeEx6ovHCSYjg4UYXiq": "mevx",
    # -- Dune spellbook tradewiz
    "97VmzkjX9w8gMFS2RnHTSjtMEDbifGXBq9pgosFdFnM": "tradewiz",
    # -- Dune spellbook unibot
    "8FEE2ghpWPoxsypBLW87yyqmChjUbcZz41V7bzfiJqGF": "unibot",
    "7Yr577ubghnmUTvFgB23iPw3FWReMt18WehCz2b2c9mV": "unibot",
    # -- Dune spellbook soul_sniper
    "6MgcmcZJXfyux7rRSsvjWaG8iegQ29KLxMtWHKoCZ7fn": "soul_sniper",
}

# system/infra programs to ignore when scanning
INFRA = {
    "11111111111111111111111111111111",
    "ComputeBudget111111111111111111111111111111",
    "Vote111111111111111111111111111111111111111",
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL",
    "So11111111111111111111111111111111111111112",  # wSOL mint
}

# precompute raw-byte sets
_JUP_RAW = {b58decode(k): v for k, v in JUPITER.items()}
_OAGG_RAW = {b58decode(k): v for k, v in OTHER_AGG.items()}
_DEX_RAW = {b58decode(k): v for k, v in DEX.items()}
_WALLET_FEE_RAW = {b58decode(k): v for k, v in WALLET_FEE_ACCOUNTS.items()}
_INFRA_RAW = {b58decode(k) for k in INFRA}


def classify_swap(dec):
    """dec: dict of raw-byte program ids / account keys / inner instructions.
    Returns dict: router_category, router_program, entry_program(b58),
    wallet_signal.
    """
    prog_set = dec.get("prog_set", set())
    all_keys = dec.get("all_keys", [])

    # entry_program = first top-level non-infra program (the 'app' entrypoint: bot/router/wallet)
    entry_program = None
    for (b58, praw, _a, _d) in dec.get("top_instrs", []):
        if praw not in _INFRA_RAW:
            entry_program = b58
            break

    # ---- 1. which aggregator/DEX programs are present (top-level + inner CPI) ----
    jup_hits = [(_JUP_RAW[p]) for p in prog_set if p in _JUP_RAW]
    oagg_hits = [(_OAGG_RAW[p]) for p in prog_set if p in _OAGG_RAW]
    dex_hits = [(_DEX_RAW[p]) for p in prog_set if p in _DEX_RAW]

    # ---- 2. wallet fee-account signal (labeled account present in key list) ----
    # Keys are scanned in transaction order so the first match wins.
    wallet_signal = None
    for k in all_keys:
        if k in _WALLET_FEE_RAW:
            wallet_signal = _WALLET_FEE_RAW[k]
            break

    # ---- 3. router category ----
    if jup_hits:
        router_category = "jupiter"
        router_program = sorted(jup_hits)[0]
    elif oagg_hits:
        router_category = "other_aggregator"
        router_program = sorted(oagg_hits)[0]
    elif dex_hits:
        router_category = "direct_dex"
        router_program = sorted(dex_hits)[0]
    else:
        # no known aggregator or DEX program touched
        router_category = "unknown"
        router_program = dec.get("router_program")

    return {
        "router_category": router_category,
        "router_program": router_program,
        "entry_program": entry_program,
        "wallet_signal": wallet_signal,
    }
