#!/usr/bin/env bash

set -Eeuo pipefail

# Fetch Ethereum L1 pool-creation/registration logs with Cryo.
#
# INNER_REQUEST_SIZE uses a conservative 1,000-block default. Cryo groups
# those requests into larger, resumable Parquet chunks.
#
# This collector filters only by event topic, not by emitter contract. Full
# ABI-style signatures produce named `event__...` columns while preserving
# the emitter in Cryo's `address` column. Signatures supported by Cryo are
# passed directly with --event-signature. Cryo 0.3.x cannot safely emit
# arrays/tuples or empty fixed-bytes chunks, so those signatures are decoded
# losslessly from a hidden raw cache by the companion uv script.
#
# The Uniswap V1 NewExchange topic starts at the V1 factory's deployment
# block; all other topics start at the Uniswap V2 factory's deployment block.
#
# Usage:
#   RPC_URL=http://127.0.0.1:8545 \
#   END_BLOCK=25433938 \
#   OUT_DIR=/path/to/output \
#   ./fetch_pool_creation_events.sh
#
# The first run records END_BLOCK in OUT_DIR/.snapshot_end_block. A rerun into
# the same OUT_DIR must use the same end block, which lets Cryo skip completed
# files. A different END_BLOCK needs a new OUT_DIR.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

RPC_URL="${RPC_URL:-http://127.0.0.1:8545}"
V1_START_BLOCK="${V1_START_BLOCK:-6627917}"
START_BLOCK="${START_BLOCK:-10000835}"
END_BLOCK="${END_BLOCK:-}"

OUT_DIR="${OUT_DIR:-${SCRIPT_DIR}/pool_creation_events_decoded}"
CHUNK_SIZE="${CHUNK_SIZE:-250000}"
INNER_REQUEST_SIZE="${INNER_REQUEST_SIZE:-1000}"
MAX_CONCURRENT_REQUESTS="${MAX_CONCURRENT_REQUESTS:-16}"
MAX_CONCURRENT_CHUNKS="${MAX_CONCURRENT_CHUNKS:-2}"
MAX_RETRIES="${MAX_RETRIES:-10}"
INITIAL_BACKOFF_MS="${INITIAL_BACKOFF_MS:-500}"
REQUESTS_PER_SECOND="${REQUESTS_PER_SECOND:-0}"

CRYO_BIN="${CRYO_BIN:-cryo}"
EXPECTED_CRYO_VERSION="${EXPECTED_CRYO_VERSION:-cryo 0.3.2-24-geba6192}"
CURL_BIN="${CURL_BIN:-curl}"
JQ_BIN="${JQ_BIN:-jq}"
UV_BIN="${UV_BIN:-uv}"
SHASUM_BIN="${SHASUM_BIN:-shasum}"
DECODER_PY="${DECODER_PY:-${SCRIPT_DIR}/decode_pool_creation_events.py}"

OVERWRITE="${OVERWRITE:-0}"

usage() {
    sed -n '5,/^$/p' "$0"
}

die() {
    printf 'error: %s\n' "$*" >&2
    exit 1
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

is_uint() {
    [[ "$1" =~ ^[0-9]+$ ]]
}

rpc_result() {
    local method="$1"
    local params="${2:-[]}"
    local response
    local error_message
    local result

    response="$(
        "$CURL_BIN" --fail --silent --show-error \
            --header 'Content-Type: application/json' \
            --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"${method}\",\"params\":${params}}" \
            "$RPC_URL"
    )" || die "JSON-RPC request failed: ${method}"

    error_message="$(
        printf '%s' "$response" |
            "$JQ_BIN" -r '.error.message // empty'
    )" || die "could not parse JSON-RPC response for ${method}"

    [[ -z "$error_message" ]] ||
        die "JSON-RPC ${method} returned an error: ${error_message}"

    result="$(
        printf '%s' "$response" |
            "$JQ_BIN" -er '.result'
    )" || die "JSON-RPC ${method} response did not contain a result"

    printf '%s\n' "$result"
}

file_sha256() {
    local path="$1"
    local output
    local digest

    output="$("$SHASUM_BIN" -a 256 "$path")" ||
        die "could not hash ${path}"
    digest="${output%% *}"
    [[ "$digest" =~ ^[0-9a-fA-F]{64}$ ]] ||
        die "invalid SHA-256 output for ${path}"
    printf '%s\n' "$digest"
}

write_atomic_text() {
    local destination="$1"
    local contents="$2"
    local temporary="${destination}.partial.$$"

    printf '%s' "$contents" > "$temporary"
    mv -f "$temporary" "$destination"
}

hex_quantity_to_uint() {
    local quantity="$1"
    local digits="${quantity#0x}"

    [[ "$quantity" == 0x* && "$digits" =~ ^[0-9a-fA-F]+$ ]] ||
        die "invalid JSON-RPC quantity: ${quantity}"

    printf '%u\n' "$((16#$digits))"
}

requires_python_decoder() {
    local event_signature="$1"
    local event_params="${event_signature#*\(}"
    event_params="${event_params%\)}"

    [[ "$event_params" == *"["* ||
       "$event_params" == *"("* ||
       "$event_params" =~ bytes[0-9]+ ]]
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    usage
    exit 0
fi

require_command "$CRYO_BIN"
require_command "$CURL_BIN"
require_command "$JQ_BIN"
require_command "$UV_BIN"
require_command "$SHASUM_BIN"
[[ -f "$DECODER_PY" ]] || die "decoder script not found: $DECODER_PY"

cryo_version="$("$CRYO_BIN" --version)" ||
    die "could not determine Cryo version"
[[ -n "$cryo_version" && "$cryo_version" != *$'\n'* ]] ||
    die "Cryo returned an invalid version string"
[[ "$cryo_version" == "$EXPECTED_CRYO_VERSION" ]] ||
    die "Cryo version '${cryo_version}' does not match expected '${EXPECTED_CRYO_VERSION}'"

is_uint "$START_BLOCK" || die "START_BLOCK must be a non-negative integer"
is_uint "$V1_START_BLOCK" || die "V1_START_BLOCK must be a non-negative integer"
is_uint "$CHUNK_SIZE" || die "CHUNK_SIZE must be a positive integer"
is_uint "$INNER_REQUEST_SIZE" || die "INNER_REQUEST_SIZE must be a positive integer"
is_uint "$MAX_CONCURRENT_REQUESTS" || die "MAX_CONCURRENT_REQUESTS must be a positive integer"
is_uint "$MAX_CONCURRENT_CHUNKS" || die "MAX_CONCURRENT_CHUNKS must be a positive integer"
is_uint "$MAX_RETRIES" || die "MAX_RETRIES must be a non-negative integer"
is_uint "$INITIAL_BACKOFF_MS" || die "INITIAL_BACKOFF_MS must be a non-negative integer"
is_uint "$REQUESTS_PER_SECOND" || die "REQUESTS_PER_SECOND must be a non-negative integer"

(( CHUNK_SIZE > 0 )) || die "CHUNK_SIZE must be greater than zero"
(( INNER_REQUEST_SIZE > 0 )) || die "INNER_REQUEST_SIZE must be greater than zero"
(( MAX_CONCURRENT_REQUESTS > 0 )) || die "MAX_CONCURRENT_REQUESTS must be greater than zero"
(( MAX_CONCURRENT_CHUNKS > 0 )) || die "MAX_CONCURRENT_CHUNKS must be greater than zero"

chain_id_hex="$(rpc_result eth_chainId)"
chain_id="$(hex_quantity_to_uint "$chain_id_hex")"
[[ "$chain_id" == "1" ]] || die "RPC returned chain id ${chain_id}; expected Ethereum mainnet chain id 1"

snapshot_file="$OUT_DIR/.snapshot_end_block"

if [[ -f "$snapshot_file" ]]; then
    read -r snapshot_end < "$snapshot_file"
    is_uint "$snapshot_end" || die "invalid value in $snapshot_file"

    if [[ -n "$END_BLOCK" && "$END_BLOCK" != "$snapshot_end" ]]; then
        die "END_BLOCK=${END_BLOCK} conflicts with saved snapshot end ${snapshot_end}; use a new OUT_DIR"
    fi

    END_BLOCK="$snapshot_end"
elif [[ -n "$END_BLOCK" ]]; then
    is_uint "$END_BLOCK" || die "END_BLOCK must be a non-negative integer"
else
    die "set END_BLOCK to the last block of the snapshot"
fi

manifest="$OUT_DIR/manifest.tsv"
manifest_data=$'label\tevent_family\tscan_start_block\tend_block\tearliest_known_emitter_start\ttopic0\tevent_signature\tdecoder_backend\tknown_emitters\n'

snapshot_end_hex="$(printf '0x%x' "$END_BLOCK")"
snapshot_block="$(rpc_result eth_getBlockByNumber "[\"${snapshot_end_hex}\",false]")"
snapshot_block_hash="$(
    printf '%s' "$snapshot_block" |
        "$JQ_BIN" -er '.hash'
)" || die "snapshot block ${END_BLOCK} did not contain a hash"
[[ "$snapshot_block_hash" =~ ^0x[0-9a-fA-F]{64}$ ]] ||
    die "invalid hash returned for snapshot block ${END_BLOCK}"

collector_sha256="$(file_sha256 "$0")"
decoder_sha256="$(file_sha256 "$DECODER_PY")"
provenance_file="$OUT_DIR/.fetch_provenance.tsv"
provenance_data="$({
    printf 'key\tvalue\n'
    printf 'chain_id\t%s\n' "$chain_id"
    printf 'snapshot_end_block\t%s\n' "$END_BLOCK"
    printf 'snapshot_end_block_hash\t%s\n' "$snapshot_block_hash"
    printf 'v1_start_block\t%s\n' "$V1_START_BLOCK"
    printf 'start_block\t%s\n' "$START_BLOCK"
    printf 'chunk_size\t%s\n' "$CHUNK_SIZE"
    printf 'inner_request_size\t%s\n' "$INNER_REQUEST_SIZE"
    printf 'cryo_version\t%s\n' "$cryo_version"
    printf 'collector_sha256\t%s\n' "$collector_sha256"
    printf 'decoder_sha256\t%s\n' "$decoder_sha256"
})"
provenance_data+=$'\n'

existing_cached_parquet="$(find "$OUT_DIR/parquet" "$OUT_DIR/.raw_cache" -type f -name '*.parquet' -print -quit 2>/dev/null || true)"
if [[ -f "$provenance_file" ]]; then
    saved_provenance="$(<"$provenance_file")"
    saved_provenance+=$'\n'
    [[ "$saved_provenance" == "$provenance_data" ]] ||
        die "fetch provenance does not match ${provenance_file}; use a new OUT_DIR"
else
    [[ -z "$existing_cached_parquet" ]] ||
        die "existing cache has no fetch provenance; use a new OUT_DIR"
fi

mkdir -p "$OUT_DIR/parquet" "$OUT_DIR/reports"
write_atomic_text "$snapshot_file" "$END_BLOCK"$'\n'
if [[ ! -f "$provenance_file" ]]; then
    write_atomic_text "$provenance_file" "$provenance_data"
fi

FAILURES=()
FAMILY_COUNT=0

run_family_from() {
    local scan_start_block="$1"
    shift
    local label="$1"
    local event_family="$2"
    local earliest_known_emitter_start="$3"
    local topic0="$4"
    local event_signature="$5"
    shift 5
    local known_emitters=("$@")
    local known_emitters_csv
    local family_dir
    local report_dir
    local raw_cache_dir
    local cryo_output_dir
    local block_range
    local cryo_command
    local decode_command
    local decoder_backend
    local manifest_row

    is_uint "$scan_start_block" ||
        die "scan start for ${label} must be a non-negative integer"

    [[ "$topic0" =~ ^0x[0-9a-fA-F]{64}$ ]] ||
        die "invalid topic0 for ${label}: ${topic0}"

    if requires_python_decoder "$event_signature"; then
        decoder_backend="uv_eth_abi"
    else
        decoder_backend="cryo_event_signature"
    fi

    known_emitters_csv="$(IFS=,; printf '%s' "${known_emitters[*]}")"
    printf -v manifest_row '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$label" \
        "$event_family" \
        "$scan_start_block" \
        "$END_BLOCK" \
        "$earliest_known_emitter_start" \
        "$topic0" \
        "$event_signature" \
        "$decoder_backend" \
        "$known_emitters_csv"
    manifest_data+="$manifest_row"

    FAMILY_COUNT=$((FAMILY_COUNT + 1))

    if (( scan_start_block > END_BLOCK )); then
        printf '[skip] %s (scan starts after snapshot end)\n' "$label"
        return 0
    fi

    family_dir="$OUT_DIR/parquet/$label"
    report_dir="$OUT_DIR/reports/$label"
    raw_cache_dir="$OUT_DIR/.raw_cache/$label"
    cryo_output_dir="$family_dir"
    block_range="${scan_start_block}:$((END_BLOCK + 1))"

    if [[ "$decoder_backend" == "uv_eth_abi" ]]; then
        cryo_output_dir="$raw_cache_dir"
        report_dir="$report_dir/raw"
    fi

    mkdir -p "$family_dir" "$report_dir" "$cryo_output_dir"

    cryo_command=(
        "$CRYO_BIN" logs
        --blocks "$block_range"
        --rpc "$RPC_URL"
        --network-name ethereum
        --topic0 "$topic0"
    )

    if [[ "$decoder_backend" == "cryo_event_signature" ]]; then
        cryo_command+=(--event-signature "$event_signature")
    fi

    cryo_command+=(
        --inner-request-size "$INNER_REQUEST_SIZE"
        --chunk-size "$CHUNK_SIZE"
        --max-concurrent-requests "$MAX_CONCURRENT_REQUESTS"
        --max-concurrent-chunks "$MAX_CONCURRENT_CHUNKS"
        --max-retries "$MAX_RETRIES"
        --initial-backoff "$INITIAL_BACKOFF_MS"
        --include-columns block_hash
        --hex
        --sort block_number log_index
        --output-dir "$cryo_output_dir"
        --report-dir "$report_dir"
        --label "$label"
    )

    decode_command=()
    if [[ "$decoder_backend" == "uv_eth_abi" ]]; then
        decode_command=(
            "$UV_BIN" run
            --no-project
            --script "$DECODER_PY"
            --input-dir "$raw_cache_dir"
            --output-dir "$family_dir"
            --event-signature "$event_signature"
        )
    fi

    if (( REQUESTS_PER_SECOND > 0 )); then
        cryo_command+=(--requests-per-second "$REQUESTS_PER_SECOND")
    fi

    if [[ "$OVERWRITE" == "1" ]]; then
        cryo_command+=(--overwrite)
        if (( ${#decode_command[@]} > 0 )); then
            decode_command+=(--overwrite)
        fi
    fi

    printf '\n[%s] %s\n' "$event_family" "$label"
    printf '  blocks:         %s\n' "$block_range"
    printf '  topic0:         %s\n' "$topic0"
    printf '  decoder:        %s\n' "$event_signature"
    printf '  backend:        %s\n' "$decoder_backend"
    printf '  known emitters: %s\n' "$known_emitters_csv"

    if ! "${cryo_command[@]}"; then
        printf '[failed] %s\n' "$label" >&2
        FAILURES+=("$label")
        return 0
    fi

    if (( ${#decode_command[@]} > 0 )) &&
       ! "${decode_command[@]}"; then
        printf '[failed decode] %s\n' "$label" >&2
        FAILURES+=("$label")
    fi
}

run_family() {
    run_family_from "$START_BLOCK" "$@"
}

# Uniswap V1 uses one ERC20/ETH exchange contract per token.
run_family_from "$V1_START_BLOCK" \
    v1_style_new_exchange \
    "V1-style NewExchange" \
    6627917 \
    0x9d42cb017eb05bd8944ab536a8b35bc68085931dd5f4356489801453923953f9 \
    'NewExchange(address indexed token, address indexed exchange)' \
    0xc0a47dFe034B400B47bDaD5FecDa2621de6c4d95

# Shared Uniswap-style event signatures. These topic-only scans also capture
# SushiSwap, PancakeSwap, KyberSwap, and other compatible deployments.
run_family \
    v2_style_pair_created \
    "V2-style PairCreated" \
    10000835 \
    0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9 \
    'PairCreated(address indexed token0, address indexed token1, address pair, uint256 pair_number)' \
    0x5C69bEe701ef814a2B6a3EDD4B1652CB9cc5aA6f

run_family \
    v3_style_pool_created \
    "V3-style PoolCreated" \
    12369621 \
    0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118 \
    'PoolCreated(address indexed token0, address indexed token1, uint24 indexed fee, int24 tick_spacing, address pool)' \
    0x1F98431c8aD98523631AE4a59f267346ea31F984 \
    0xC7a590291e07B9fe9E64b86c58fD8fC764308C4A

run_family \
    uniswap_v4_initialize \
    "Uniswap V4" \
    21688329 \
    0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438 \
    'Initialize(bytes32 indexed id, address indexed currency0, address indexed currency1, uint24 fee, int24 tick_spacing, address hooks, uint160 sqrt_price_x96, int24 tick)' \
    0x000000000004444c5dc75cB358380D2e3dE08A90

# Balancer: pools are canonically registered in the Vault.
run_family \
    balancer_v2_pool_registered \
    "Balancer V2" \
    12272146 \
    0x3c13bc30b8e878c53fd2a36b679409c073afd75950be43d8858768e956fbc20e \
    'PoolRegistered(bytes32 indexed pool_id, address indexed pool_address, uint8 specialization)' \
    0xBA12222222228d8Ba445958a75a0704d566BF2C8

run_family \
    balancer_v3_pool_registered \
    "Balancer V3" \
    21332121 \
    0xbc1561eeab9f40962e2fb827a7ff9c7cdb47a9d7c84caeefa4ed90e043842dad \
    'PoolRegistered(address indexed pool, address indexed factory, (address,uint8,address,bool)[] token_config, uint256 swap_fee_percentage, uint32 pause_window_end_time, (address,address,address) role_accounts, (bool,bool,bool,bool,bool,bool,bool,bool,bool,bool,address) hooks_config, (bool,bool,bool,bool) liquidity_management)' \
    0xbA1333333333a1BA1108E8412f11850A5C319bA9

# Curve. Several factory generations use distinct deployment event ABIs.
run_family \
    curve_factory_plain_pool_deployed \
    "Curve plain-pool factory" \
    12903979 \
    0x5b4a28c940282b5bf183df6a046b8119cf6edeb62859f75e835eb7ba834cce8d \
    'PlainPoolDeployed(address[4] coins, uint256 a, uint256 fee, address deployer)' \
    0xb9fc157394af804a3578134a6585c0dc9cc990d4

run_family \
    curve_stableng_plain_pool_deployed \
    "Curve StableSwap NG / crvUSD" \
    17257971 \
    0xd1d60d4611e4091bb2e5f699eeb79136c21ac2305ad609f3de569afc3471eecc \
    'PlainPoolDeployed(address[] coins, uint256 a, uint256 fee, address deployer)' \
    0x4F8846Ae9380B90d2E71D5e3D042dff3E7ebb40d \
    0x6A8cbed756804B16E05E741eDaBd5cB544AE21bf

run_family \
    curve_meta_pool_deployed \
    "Curve meta pools" \
    12903979 \
    0x01f31cd2abdeb4e5e10ba500f2db0f937d9e8c735ab04681925441b4ea37eda5 \
    'MetaPoolDeployed(address coin, address base_pool, uint256 a, uint256 fee, address deployer)' \
    0xb9fc157394af804a3578134a6585c0dc9cc990d4 \
    0x4F8846Ae9380B90d2E71D5e3D042dff3E7ebb40d \
    0x6A8cbed756804B16E05E741eDaBd5cB544AE21bf

run_family \
    curve_crypto_pool_deployed \
    "Curve CryptoSwap" \
    14005321 \
    0x0394cb40d7dbe28dad1d4ee890bdd35bbb0d89e17924a80a542535e83d54ba14 \
    'CryptoPoolDeployed(address token, address[2] coins, uint256 a, uint256 gamma, uint256 mid_fee, uint256 out_fee, uint256 allowed_extra_profit, uint256 fee_gamma, uint256 adjustment_step, uint256 admin_fee, uint256 ma_half_time, uint256 initial_price, address deployer)' \
    0xF18056Bbd320E96A48e3Fbf8bC061322531aac99

run_family \
    curve_twocrypto_pool_deployed \
    "Curve TwoCrypto NG" \
    18867338 \
    0x8152a3037e3dc54154ad0d2cadb1cf7e1d1b9e2b625faa3dfb4fe03d609102ca \
    'TwocryptoPoolDeployed(address pool, string name, string symbol, address[2] coins, address math, bytes32 salt, uint256[2] precisions, uint256 packed_a_gamma, uint256 packed_fee_params, uint256 packed_rebalancing_params, uint256 packed_prices, address deployer)' \
    0x98EE851a00abeE0d95D08cF4CA2BdCE32aeaAF7F

run_family \
    curve_tricrypto_pool_deployed \
    "Curve TriCrypto NG" \
    17371439 \
    0xa307f5d0802489baddec443058a63ce115756de9020e2b07d3e2cd2f21269e2a \
    'TricryptoPoolDeployed(address pool, string name, string symbol, address weth, address[3] coins, address math, bytes32 salt, uint256 packed_precisions, uint256 packed_a_gamma, uint256 packed_fee_params, uint256 packed_rebalancing_params, uint256 packed_prices, address deployer)' \
    0x0c0e5f2fF0ff18a3be9b835635039256dC4B4963

# DODO
run_family \
    dodo_dvm_new_dvm \
    "DODO DVM" \
    11704651 \
    0xaf5c5f12a80fc937520df6fcaed66262a4cc775e0f3fceaf7a7cfe476d9a751d \
    'NewDVM(address base_token, address quote_token, address creator, address dvm)' \
    0x72d220ce168c4f361dd4dee5d826a01ad8598f6c

run_family \
    dodo_dpp_new_dpp \
    "DODO DPP" \
    11704659 \
    0x8494fe594cd5087021d4b11758a2bbc7be28a430e94f2b268d668e5991ed3b8a \
    'NewDPP(address base_token, address quote_token, address creator, address dpp)' \
    0xb5dc5e183c2acf02ab879a8569ab4edaf147d537 \
    0x6b4fa0bc61eddc928e0df9c7f01e407bfcd3e5ef \
    0x5336ede8f971339f6c0e304c66ba16f1296a2fbe

run_family \
    dodo_dsp_new_dsp \
    "DODO DSP" \
    12269078 \
    0xbc1083a2c1c5ef31e13fb436953d22b47880cf7db279c2c5666b16083afd6b9d \
    'NewDSP(address base_token, address quote_token, address creator, address dsp)' \
    0x6fddb76c93299d985f4d3fc7ac468f9a168577a4

run_family \
    dodo_gsp_new_gsp \
    "DODO GSP" \
    20639986 \
    0x9f20c9f8d79582ed814449029f45414a72f448edaa021dc66ebaa8855dbebf44 \
    'NewGSP(address base_token, address quote_token, address creator, address gsp)' \
    0x710409D2121B7C8EA4aCAdd6803FDE2D85DF6473

# Maverick
run_family \
    maverick_v1_pool_created \
    "Maverick V1" \
    17210221 \
    0x9b3fb3a17b4e94eb4d1217257372dcc712218fcd4bc1c28482bd8a6804a7c775 \
    'PoolCreated(address pool_address, uint256 fee, uint256 tick_spacing, int32 active_tick, int256 lookback, uint64 protocol_fee_ratio, address token_a, address token_b)' \
    0xEb6625D65a0553c9dBc64449e56abFe519bd9c9B

run_family \
    maverick_v2_pool_created \
    "Maverick V2" \
    20027237 \
    0x848331e408557f4b7eb6561ca1c18a3ac43004fbe64b8b5bce613855cfdf22d2 \
    'PoolCreated(address pool_address, uint8 protocol_fee_ratio, uint256 fee_a_in, uint256 fee_b_in, uint256 tick_spacing, uint256 lookback, int32 active_tick, address token_a, address token_b, uint8 kinds, address accessor)' \
    0x0A7e848Aca42d879EF06507Fca0E7b33A0a63c1e

# KyberSwap
run_family \
    kyber_dmm_pool_created \
    "KyberSwap DMM" \
    12178218 \
    0xfc574402c445e75f2b79b67884ff9c662244dce454c5ae68935fcd0bebb7c8ff \
    'PoolCreated(address indexed token0, address indexed token1, address pool, uint32 amp_bps, uint256 total_pool)' \
    0x833e4083B7ae46CeA85695c4f7ed25CDAd8886dE

run_family \
    kyber_static_pool_created \
    "KyberSwap Static Fee" \
    14971899 \
    0xb6bce363b712c921bead4bcc977289440eb6172eb89e258e3a25bd49ca806de6 \
    'PoolCreated(address indexed token0, address indexed token1, address pool, uint32 amp_bps, uint24 fee_units, uint256 total_pool)' \
    0x1c758aF0688502e49140230F6b0EBd376d429be5

# Bancor V3
run_family \
    bancor_v3_pool_created \
    "Bancor V3" \
    14609379 \
    0x4f2ce4e40f623ca765fc0167a25cb7842ceaafb8d82d3dec26ca0d0e0d2d4896 \
    'PoolCreated(address indexed pool, address indexed pool_collection)' \
    0xeEF417e1D5CC832e619ae18D2F140De2999dD4fB

if (( ${#FAILURES[@]} > 0 )); then
    printf 'Failed families:\n' >&2
    printf '  - %s\n' "${FAILURES[@]}" >&2
    exit 1
fi

write_atomic_text "$manifest" "$manifest_data"
printf '\nManifest: %s\n' "$manifest"
printf 'Uniswap V1 scan: blocks %s through %s (inclusive)\n' "$V1_START_BLOCK" "$END_BLOCK"
printf 'Other topic scans: blocks %s through %s (inclusive)\n' "$START_BLOCK" "$END_BLOCK"
printf 'Unique event topics: %s\n' "$FAMILY_COUNT"
printf 'All event topics completed successfully.\n'

