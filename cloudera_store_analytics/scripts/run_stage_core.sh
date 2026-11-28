#!/usr/bin/env bash
# =======================================================================================
# run_stage_core.sh - run staging and/or core build steps for a business date
#
# Usage: run_stage_core.sh <target> [run_date] [--legacy-hive] [--include-heavy]
#                          [--end-date YYYY-MM-DD] [--param k=v ...] [--dry-run]
#
#   <target>  stage_<step> | build_<step>    one job by its job_name (audit log spelling)
#             staging:<steps>               comma list of staging steps, or "staging:all"
#             core:<steps>                  comma list of core steps, or "core:dims" / "core:facts"
#             daily                         staging:all then core:dims then core:facts
#
# Examples:
#   run_stage_core.sh stage_pos_transactions 2024-01-15
#   run_stage_core.sh core:fact_sales,fact_returns 2024-01-15
#   run_stage_core.sh build_fact_sales 2024-01-10 --end-date 2024-01-15     # replay window
#
# Used by operators and scripts/replay_failed_partitions.py; the Oozie workflow
# wf_stage_core_daily calls the runners directly through spark actions.
#
# Exit codes: 0 ok, 1 a step failed, 2 usage, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

usage() {
  sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
}

[[ $# -ge 1 ]] || { usage >&2; exit 2; }
case "$1" in -h|--help) usage; exit 0 ;; esac

TARGET="$1"; shift
RUN_DATE=""
if [[ $# -gt 0 && "$1" != --* ]]; then
  RUN_DATE="$1"; shift
fi
END_DATE=""
STAGING_FLAGS=()
CORE_FLAGS=()
COMMON_FLAGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --legacy-hive)   STAGING_FLAGS+=(--legacy-hive); shift ;;
    --include-heavy) CORE_FLAGS+=(--include-heavy); shift ;;
    --end-date)      END_DATE="$2"; shift 2 ;;
    --param)         COMMON_FLAGS+=(--param "$2"); shift 2 ;;
    --dry-run)       COMMON_FLAGS+=(--dry-run); shift ;;
    *)               usage >&2; exit 2 ;;
  esac
done

# reject anything that is not a plain identifier list before it reaches spark-submit
[[ "${TARGET}" =~ ^[a-z_]+(:[a-z_,]+)?$ ]] || die "invalid target '${TARGET}'" 2
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"
date_args=(--run-date "${RUN_DATE}")
if [[ -n "${END_DATE}" ]]; then
  END_DATE="$(sa_validate_date "${END_DATE}")"
  date_args=(--run-date "${END_DATE}" --start-date "${RUN_DATE}" --end-date "${END_DATE}")
fi

sa_init_log_file "stage_core_${TARGET//[:,]/_}_$(sa_compact_date "${RUN_DATE}")"
sa_ensure_kerberos

run_group() {
  # run_group <staging|core> <steps> <job_name for the profile> [extra runner flags...]
  local group="$1" steps="$2" job_name="$3"; shift 3
  local runner=run_staging
  [[ "${group}" == core ]] && runner=run_core_build
  log_info "${group}: --step ${steps} for ${RUN_DATE}${END_DATE:+..${END_DATE}}"
  bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner "${runner}" --job-name "${job_name}" -- \
    --env "${SA_ENV}" "${date_args[@]}" --step "${steps}" "$@" ${COMMON_FLAGS[@]+"${COMMON_FLAGS[@]}"}
}

case "${TARGET}" in
  stage_*)
    run_group staging "${TARGET#stage_}" "${TARGET}" ${STAGING_FLAGS[@]+"${STAGING_FLAGS[@]}"} ;;
  build_*)
    run_group core "${TARGET#build_}" "${TARGET}" ${CORE_FLAGS[@]+"${CORE_FLAGS[@]}"} ;;
  staging:*)
    run_group staging "${TARGET#staging:}" stage_pos_line_items ${STAGING_FLAGS[@]+"${STAGING_FLAGS[@]}"} ;;
  core:dims)
    run_group core all build_dim_customer --phase dims ${CORE_FLAGS[@]+"${CORE_FLAGS[@]}"} ;;
  core:facts)
    run_group core all build_fact_sales --phase facts ${CORE_FLAGS[@]+"${CORE_FLAGS[@]}"} ;;
  core:*)
    run_group core "${TARGET#core:}" build_fact_sales ${CORE_FLAGS[@]+"${CORE_FLAGS[@]}"} ;;
  daily)
    run_group staging all stage_pos_line_items ${STAGING_FLAGS[@]+"${STAGING_FLAGS[@]}"}
    run_group core all build_dim_customer --phase dims ${CORE_FLAGS[@]+"${CORE_FLAGS[@]}"}
    run_group core all build_fact_sales --phase facts ${CORE_FLAGS[@]+"${CORE_FLAGS[@]}"} ;;
  *)
    die "unsupported target '${TARGET}' (stage_*, build_*, staging:..., core:..., daily)" 2 ;;
esac
log_info "done: ${TARGET} ${RUN_DATE}${END_DATE:+..${END_DATE}}"
