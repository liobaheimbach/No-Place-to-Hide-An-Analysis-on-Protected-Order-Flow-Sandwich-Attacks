#!/usr/bin/env bash

set -euo pipefail

: "${RPC_URL:?Set RPC_URL to an Ethereum mainnet archive RPC}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PIPELINE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
PYTHON="${PYTHON:-${PIPELINE_DIR}/.venv/bin/python}"

VICTIM_EVENTS="${VICTIM_EVENTS:-${PIPELINE_DIR}/creation_and_activity_analysis/output/sandwich_victim_events.parquet}"
POOL_ACTIVITY="${POOL_ACTIVITY:-${PIPELINE_DIR}/creation_and_activity_analysis/output/ab_pool_activity_at_victim_previous_block.parquet}"
POOL_COUNTS="${POOL_COUNTS:-${PIPELINE_DIR}/creation_and_activity_analysis/output/pool_count_distributions/event_pool_counts.parquet}"
OUTPUT_DIR="${OUTPUT_DIR:-${SCRIPT_DIR}/output}"

for input in "${VICTIM_EVENTS}" "${POOL_ACTIVITY}" "${POOL_COUNTS}"; do
    if [[ ! -f "${input}" ]]; then
        printf 'Input not found: %s\n' "${input}" >&2
        exit 1
    fi
done
if [[ ! -x "${PYTHON}" ]]; then
    printf 'Python executable not found: %s\n' "${PYTHON}" >&2
    exit 1
fi

OUTPUT_NAME="$(basename "${OUTPUT_DIR}")"
OUTPUT_PARENT="$(dirname "${OUTPUT_DIR}")"
mkdir -p "${OUTPUT_PARENT}"
OUTPUT_PARENT="$(cd "${OUTPUT_PARENT}" && pwd -P)"
OUTPUT_DIR="${OUTPUT_PARENT}/${OUTPUT_NAME}"
STAGING_DIR="$(mktemp -d "${OUTPUT_PARENT}/.${OUTPUT_NAME}.staging.XXXXXX")"
BACKUP_DIR=""

cleanup() {
    local status="$?"
    if [[ -n "${BACKUP_DIR}" && -d "${BACKUP_DIR}" && ! -e "${OUTPUT_DIR}" ]]; then
        mv -- "${BACKUP_DIR}" "${OUTPUT_DIR}" || true
    fi
    if [[ -n "${STAGING_DIR}" && -d "${STAGING_DIR}" ]]; then
        rm -rf -- "${STAGING_DIR}"
    fi
    return "${status}"
}
trap cleanup EXIT

"${PYTHON}" "${SCRIPT_DIR}/analyze_direct_ab_backruns.py" \
    --victim-events "${VICTIM_EVENTS}" \
    --pool-activity "${POOL_ACTIVITY}" \
    --pool-counts "${POOL_COUNTS}" \
    --routes-output "${STAGING_DIR}/direct_ab_backrun_routes.parquet" \
    --events-output "${STAGING_DIR}/direct_ab_backrun_events.parquet" \
    --counts-output "${STAGING_DIR}/direct_ab_backrun_by_active_pool_count.parquet" \
    --summary-output "${STAGING_DIR}/direct_ab_backrun_summary.json"

if [[ -e "${OUTPUT_DIR}" ]]; then
    BACKUP_DIR="$(mktemp -d "${OUTPUT_PARENT}/.${OUTPUT_NAME}.previous.XXXXXX")"
    rmdir "${BACKUP_DIR}"
    mv -- "${OUTPUT_DIR}" "${BACKUP_DIR}"
fi
mv -- "${STAGING_DIR}" "${OUTPUT_DIR}"
STAGING_DIR=""
if [[ -n "${BACKUP_DIR}" ]]; then
    rm -rf -- "${BACKUP_DIR}"
    BACKUP_DIR=""
fi
printf 'Published direct A-B backrun outputs: %s\n' "${OUTPUT_DIR}"
