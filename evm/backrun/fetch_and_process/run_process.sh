#!/usr/bin/env bash

set -euo pipefail

: "${RPC_URL:?Set RPC_URL to an Ethereum mainnet archive RPC}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PIPELINE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

INPUT_DIR="${INPUT_DIR:-${PIPELINE_DIR}/data/pool_creation_logs}"
OUTPUT_DIR="${OUTPUT_DIR:-${PIPELINE_DIR}/data/processed}"
RPC_CONCURRENCY="${RPC_CONCURRENCY:-32}"

exec "${UV_BIN:-uv}" run --no-project --script \
    "${SCRIPT_DIR}/build_unified_pool_tables.py" \
    --input-dir "${INPUT_DIR}" \
    --output-dir "${OUTPUT_DIR}" \
    --rpc-concurrency "${RPC_CONCURRENCY}"
