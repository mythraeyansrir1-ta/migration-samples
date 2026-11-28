#!/usr/bin/env bash
# =======================================================================================
# run_features.sh - build feature tables for a business date
#
# Usage: run_features.sh [--steps LIST] [--run-date YYYY-MM-DD] [--force] [--ignore-cadence]
#                        [--param k=v ...] [--dry-run]
#
#   --steps   comma list of customer_rfm, customer_behavior, customer_ltv_history, product_demand,
#             store_performance, basket_affinity, price_elasticity, or "all" (default: the
#             features due for the run date - weekly ones on Saturdays, period-end ones on the
#             last day of a fiscal period)
#   --force   pass force=true to the jobs (rebuild a snapshot that already exists)
#
# Operator entry point; wf_features_scoring_daily submits run_features.py itself.  Feature
# runs that are due are printed first with `run_features.py --print-calendar`.
#
# Exit codes: 0 ok, 1 a feature job failed, 2 usage, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

STEPS="all"
RUN_DATE=""
FLAGS=()
KNOWN_STEPS="customer_rfm customer_behavior customer_ltv_history product_demand store_performance basket_affinity price_elasticity all"

usage() {
  sed -n '3,15p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --steps)          STEPS="$2"; shift 2 ;;
    --run-date)       RUN_DATE="$2"; shift 2 ;;
    --force)          FLAGS+=(--param force=true); shift ;;
    --ignore-cadence) FLAGS+=(--ignore-cadence); shift ;;
    --param)          FLAGS+=(--param "$2"); shift 2 ;;
    --dry-run)        FLAGS+=(--dry-run); shift ;;
    -h|--help)        usage; exit 0 ;;
    *)                usage >&2; exit 2 ;;
  esac
done

IFS=',' read -r -a step_list <<< "${STEPS}"
for step in "${step_list[@]}"; do
  [[ " ${KNOWN_STEPS} " == *" ${step#-} "* ]] || die "unknown feature step '${step}'" 2
done
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"

sa_init_log_file "features_$(sa_compact_date "${RUN_DATE}")"
sa_ensure_kerberos

log_info "calendar for ${RUN_DATE}: $(sa_calendar_flags "${RUN_DATE}" | tr '\n' ' ')"

# heavy rolling features get the heavy profile, the daily customer features the large one
job_name=feat_customer_behavior
case ",${STEPS}," in
  *,basket_affinity,*|*,price_elasticity,*) job_name=feat_basket_affinity ;;
esac

bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_features --job-name "${job_name}" -- \
  --env "${SA_ENV}" --run-date "${RUN_DATE}" --step "${STEPS}" ${FLAGS[@]+"${FLAGS[@]}"}
