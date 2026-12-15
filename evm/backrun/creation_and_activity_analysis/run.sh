#!/usr/bin/env bash

set -euo pipefail

: "${RPC_URL:?Set RPC_URL to an Ethereum mainnet archive RPC}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PIPELINE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

PYTHON="${PYTHON:-${PIPELINE_DIR}/.venv/bin/python}"
# The private victims must come from the same export as the sandwiches.
if [[ -n "${SANDWICHES:-}" && -z "${PRIVATE_VICTIMS:-}" ]] \
    || [[ -z "${SANDWICHES:-}" && -n "${PRIVATE_VICTIMS:-}" ]]; then
    printf 'SANDWICHES and PRIVATE_VICTIMS must be given together\n' >&2
    exit 1
fi
SANDWICHES="${SANDWICHES:-${PIPELINE_DIR}/data/ethereum_population_sandwiches.csv}"
PRIVATE_VICTIMS="${PRIVATE_VICTIMS:-${PIPELINE_DIR}/data/ethereum_population_private_victims.csv}"
POOLS="${POOLS:-${PIPELINE_DIR}/data/processed/pool_creation_two_token.parquet}"
CREATION_LOGS="${CREATION_LOGS:-${PIPELINE_DIR}/data/pool_creation_logs/parquet}"
OUTPUT_DIR="${OUTPUT_DIR:-${SCRIPT_DIR}/output}"

for input in "${SANDWICHES}" "${POOLS}" "${PRIVATE_VICTIMS}"; do
    if [[ ! -f "${input}" ]]; then
        printf 'Input file not found: %s\n' "${input}" >&2
        exit 1
    fi
done
if [[ ! -d "${CREATION_LOGS}" ]]; then
    printf 'Decoded creation-log directory not found: %s\n' "${CREATION_LOGS}" >&2
    exit 1
fi
if [[ ! -x "${PYTHON}" ]]; then
    printf 'Python executable not found: %s\n' "${PYTHON}" >&2
    exit 1
fi

OUTPUT_PARENT="$(dirname "${OUTPUT_DIR}")"
OUTPUT_NAME="$(basename "${OUTPUT_DIR}")"
mkdir -p "${OUTPUT_PARENT}"
STAGING_DIR="$(mktemp -d "${OUTPUT_PARENT}/.${OUTPUT_NAME}.staging.XXXXXX")"
PREVIOUS_DIR=""

cleanup() {
    if [[ -n "${PREVIOUS_DIR:-}" && -d "${PREVIOUS_DIR}" && ! -e "${OUTPUT_DIR}" ]]; then
        mv -- "${PREVIOUS_DIR}" "${OUTPUT_DIR}" || true
    fi
    if [[ -n "${STAGING_DIR:-}" && -d "${STAGING_DIR}" ]]; then
        rm -rf -- "${STAGING_DIR}"
    fi
}
trap cleanup EXIT

VICTIM_EVENTS="${STAGING_DIR}/sandwich_victim_events.parquet"

"${PYTHON}" "${SCRIPT_DIR}/build_victim_events.py" \
    --sandwiches "${SANDWICHES}" \
    --private-victims "${PRIVATE_VICTIMS}" \
    --output "${VICTIM_EVENTS}" \
    --report "${STAGING_DIR}/sandwich_victim_events_report.json"

"${PYTHON}" "${SCRIPT_DIR}/count_ab_pools.py" \
    --victims "${VICTIM_EVENTS}" \
    --pools "${POOLS}" \
    --creation-logs "${CREATION_LOGS}" \
    --long-output "${STAGING_DIR}/ab_pool_activity_at_victim_previous_block.parquet" \
    --event-output "${STAGING_DIR}/ab_pool_activity_by_event.parquet" \
    --victim-output "${STAGING_DIR}/victims_with_ab_pool_activity.parquet" \
    --counts-csv "${STAGING_DIR}/ab_pool_activity_counts.csv" \
    --distribution-csv "${STAGING_DIR}/ab_created_vs_active_distribution.csv"

"${PYTHON}" "${SCRIPT_DIR}/count_token_incident_pools.py" \
    --victims "${VICTIM_EVENTS}" \
    --events "${STAGING_DIR}/ab_pool_activity_by_event.parquet" \
    --pools "${POOLS}" \
    --existing-activity "${STAGING_DIR}/ab_pool_activity_at_victim_previous_block.parquet" \
    --long-output "${STAGING_DIR}/token_incident_pool_activity_at_victim_previous_block.parquet" \
    --event-output "${STAGING_DIR}/token_incident_counts_by_event.parquet" \
    --victim-output "${STAGING_DIR}/victims_with_token_incident_counts.parquet" \
    --summary-output "${STAGING_DIR}/token_incident_counts_summary.json"

"${PYTHON}" "${SCRIPT_DIR}/complete_active_minimum.py" \
    --victims "${VICTIM_EVENTS}" \
    --events "${STAGING_DIR}/token_incident_counts_by_event.parquet" \
    --lower-activity "${STAGING_DIR}/token_incident_pool_activity_at_victim_previous_block.parquet" \
    --existing-activity "${STAGING_DIR}/ab_pool_activity_at_victim_previous_block.parquet" \
    --witness-output "${STAGING_DIR}/higher_side_active_pool_witnesses.parquet" \
    --event-output "${STAGING_DIR}/completed_pool_counts_by_event.parquet" \
    --victim-output "${STAGING_DIR}/victims_with_completed_pool_counts.parquet" \
    --summary-output "${STAGING_DIR}/completed_pool_counts_summary.json"

"${PYTHON}" "${SCRIPT_DIR}/build_distributions.py" \
    --victims "${VICTIM_EVENTS}" \
    --events "${STAGING_DIR}/completed_pool_counts_by_event.parquet" \
    --ab-activity "${STAGING_DIR}/ab_pool_activity_at_victim_previous_block.parquet" \
    --output-dir "${STAGING_DIR}/pool_count_distributions"

if [[ -d "${OUTPUT_DIR}" ]]; then
    PREVIOUS_DIR="${OUTPUT_DIR}.previous.$$"
    mv -- "${OUTPUT_DIR}" "${PREVIOUS_DIR}"
fi
if ! mv -- "${STAGING_DIR}" "${OUTPUT_DIR}"; then
    if [[ -n "${PREVIOUS_DIR}" ]]; then
        mv -- "${PREVIOUS_DIR}" "${OUTPUT_DIR}"
    fi
    exit 1
fi
STAGING_DIR=""
if [[ -n "${PREVIOUS_DIR}" ]]; then
    rm -rf -- "${PREVIOUS_DIR}"
    PREVIOUS_DIR=""
fi

printf 'Wrote victim-block-1 pool counts to %s\n' "${OUTPUT_DIR}"
