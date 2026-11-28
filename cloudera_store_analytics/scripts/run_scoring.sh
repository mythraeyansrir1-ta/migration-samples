#!/usr/bin/env bash
# =======================================================================================
# run_scoring.sh - batch scoring for a business date
#
# Usage: run_scoring.sh [--steps LIST] [--run-date YYYY-MM-DD] [--wait-minutes N]
#                       [--allow-stale] [--model-version V] [--no-publish] [--dry-run]
#
#   --steps          churn, propensity, propensity_legacy, demand_forecast, champion_challenger,
#                    publish_scores or "all" (default: churn,propensity,publish_scores)
#   --wait-minutes   poll this long for late feature partitions before failing (default 30)
#   --allow-stale    score even when the features of the run date are missing (warns)
#   --model-version  score a specific churn/propensity model version (shadow tests)
#   --no-publish     leave publish_scores out (scores stay in synth_mart only)
#
# The driver logic (freshness checks, retries, publish gating) is in
# src/store_analytics/jobs/run_scoring.py; this script is the operator entry point and the
# command of the re-score runbook (docs/operations_runbook.md).
#
# Exit codes: 0 ok, 1 scoring failed or inputs stale, 2 usage, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

STEPS="churn,propensity,publish_scores"
RUN_DATE=""
WAIT_MINUTES=30
PUBLISH=true
FLAGS=()

usage() {
  sed -n '3,15p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --steps)         STEPS="$2"; shift 2 ;;
    --run-date)      RUN_DATE="$2"; shift 2 ;;
    --wait-minutes)  WAIT_MINUTES="$2"; shift 2 ;;
    --allow-stale)   FLAGS+=(--param allow_stale=true); shift ;;
    --model-version) FLAGS+=(--param "model_version=$2"); shift 2 ;;
    --no-publish)    PUBLISH=false; shift ;;
    --dry-run)       FLAGS+=(--dry-run); shift ;;
    -h|--help)       usage; exit 0 ;;
    *)               usage >&2; exit 2 ;;
  esac
done

[[ "${WAIT_MINUTES}" =~ ^[0-9]+$ ]] || die "--wait-minutes must be a whole number" 2
[[ "${STEPS}" =~ ^[a-z_,-]+$ ]] || die "invalid --steps '${STEPS}'" 2
if [[ "${PUBLISH}" == false ]]; then
  STEPS="$(echo ",${STEPS}," | sed 's/,publish_scores,/,/g; s/^,//; s/,$//')"
  [[ "${STEPS}" == all ]] && STEPS="all,-publish_scores"
  [[ -n "${STEPS}" ]] || die "nothing left to run after --no-publish" 2
fi
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"

sa_init_log_file "scoring_$(sa_compact_date "${RUN_DATE}")"
sa_ensure_kerberos

job_name=score_churn
[[ ",${STEPS}," == *",demand_forecast,"* ]] && job_name=score_demand_forecast

log_info "scoring ${STEPS} for ${RUN_DATE} (freshness wait ${WAIT_MINUTES} min)"
bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_scoring --job-name "${job_name}" -- \
  --env "${SA_ENV}" --run-date "${RUN_DATE}" --step "${STEPS}" \
  --param "freshness_wait_minutes=${WAIT_MINUTES}" ${FLAGS[@]+"${FLAGS[@]}"}
