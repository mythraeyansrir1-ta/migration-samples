#!/usr/bin/env bash
# =======================================================================================
# run_maintenance.sh - warehouse housekeeping actions
#
# Usage: run_maintenance.sh --action LIST [--run-date YYYY-MM-DD] [--tables t1,t2]
#                           [--param k=v ...] [--dry-run]
#
#   --action  compaction | compute_stats | purge_partitions | msck_repair | hive_retention |
#             audit_purge | impala_refresh   (comma separated, executed in the given order)
#   --tables  fully qualified table names (default: per action, see run_maintenance.py)
#
# Shell actions of dags/workflows/wf_maintenance_monthly.xml, e.g.
#   run_maintenance.sh --action compaction --tables synth_core.fact_sales_line
#   run_maintenance.sh --action purge_partitions
#
# Actions that need Spark (compaction, purge_partitions, msck_repair) are submitted through
# spark_submit_wrapper.sh; the beeline / impala-shell ones run run_maintenance.py with the
# local interpreter (no YARN application for a two-minute metadata job).
#
# Exit codes: 0 ok, 1 an action failed, 2 usage, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

ACTIONS=""
RUN_DATE=""
TABLES=""
FLAGS=()
SPARK_ACTIONS="compaction purge_partitions msck_repair"
LOCAL_ACTIONS="compute_stats hive_retention audit_purge impala_refresh"

usage() {
  sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --action)   ACTIONS="$2"; shift 2 ;;
    --run-date) RUN_DATE="$2"; shift 2 ;;
    --tables)   TABLES="$2"; shift 2 ;;
    --param)    FLAGS+=(--param "$2"); shift 2 ;;
    --dry-run)  FLAGS+=(--dry-run); shift ;;
    -h|--help)  usage; exit 0 ;;
    *)          usage >&2; exit 2 ;;
  esac
done

[[ -n "${ACTIONS}" ]] || { usage >&2; exit 2; }
if [[ -n "${TABLES}" ]]; then
  [[ "${TABLES}" =~ ^[a-z_]+\.[a-z0-9_]+(,[a-z_]+\.[a-z0-9_]+)*$ ]] || die "invalid --tables '${TABLES}'" 2
  FLAGS+=(--tables "${TABLES}")
fi
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(date -u +%Y-%m-%d)}")"

needs_spark=false
IFS=',' read -r -a action_list <<< "${ACTIONS}"
for action in "${action_list[@]}"; do
  if [[ " ${SPARK_ACTIONS} " == *" ${action} "* ]]; then
    needs_spark=true
  elif [[ " ${LOCAL_ACTIONS} " != *" ${action} "* ]]; then
    die "unknown action '${action}'" 2
  fi
done

sa_init_log_file "maintenance_${ACTIONS//,/_}_$(sa_compact_date "${RUN_DATE}")"
sa_lock "maintenance"
sa_ensure_kerberos

runner_args=(--env "${SA_ENV}" --run-date "${RUN_DATE}" --action "${ACTIONS}" ${FLAGS[@]+"${FLAGS[@]}"})
log_info "maintenance ${ACTIONS} for ${RUN_DATE}${TABLES:+ (${TABLES})}"
if [[ "${needs_spark}" == true ]]; then
  bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_maintenance --job-name maint_compaction -- \
    "${runner_args[@]}"
else
  sa_python -m store_analytics.jobs.run_maintenance --config-dir "${SA_CONFIG_DIR}" "${runner_args[@]}"
fi
