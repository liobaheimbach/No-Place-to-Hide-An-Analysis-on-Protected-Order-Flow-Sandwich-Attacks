#!/usr/bin/env bash

set -euo pipefail

: "${RPC_URL:?Set RPC_URL to an Ethereum mainnet archive RPC}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PIPELINE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

export OUT_DIR="${OUT_DIR:-${PIPELINE_DIR}/data/pool_creation_logs}"
# Last block of the study window: 2026-06-30 23:59:59 UTC.
export END_BLOCK="${END_BLOCK:-25433938}"

exec "${SCRIPT_DIR}/fetch_pool_creation_events.sh"
