#!/usr/bin/env bash
# =======================================================================================
# run_marts.sh - build marts: Spark builders or one mart SQL file
#
# Usage: run_marts.sh --steps LIST [--run-date D] [--param k=v ...] [--dry-run]
#        run_marts.sh --sql marts/<file>.hql [--run-date D] [--engine spark|beeline]
#                     [--start-date D --end-date D] [--param name=value ...]
#
#   --steps   customer_360, inventory_health, promo_effectiveness, market_basket, exec_kpi,
#             margin_analysis, cohort_analysis, return_rate_analysis, attribution,
#             replenishment, store_clustering, or "all"
#   --sql     a file under sql/marts/ (finance period re-runs, legacy customer_360 backfill)
#
# Examples:
#   run_marts.sh --sql marts/mart_margin_summary.hql --run-date 2024-02-03
#   run_marts.sh --sql marts/mart_customer_360.hql --run-date 2024-01-15 --engine beeline
#   run_marts.sh --steps exec_kpi --run-date 2024-01-15
#
# Beeline runs go through beeline_runner.sh (retries, log capture); Spark runs through
# spark_submit_wrapper.sh.  hivevars are derived from the run date by run_marts.py.
#
# Exit codes: 0 ok, 1 failure, 2 usage, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

STEPS=""
SQL_FILE=""
ENGINE=""
RUN_DATE=""
START_DATE=""
END_DATE=""
FLAGS=()
PARAMS=()

usage() {
  sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --steps)      STEPS="$2"; shift 2 ;;
    --sql)        SQL_FILE="$2"; shift 2 ;;
    --engine)     ENGINE="$2"; shift 2 ;;
    --run-date)   RUN_DATE="$2"; shift 2 ;;
    --start-date) START_DATE="$2"; shift 2 ;;
    --end-date)   END_DATE="$2"; shift 2 ;;
    --param)      PARAMS+=("$2"); shift 2 ;;
    --dry-run)    FLAGS+=(--dry-run); shift ;;
    -h|--help)    usage; exit 0 ;;
    *)            usage >&2; exit 2 ;;
  esac
done

if [[ -n "${STEPS}" && -n "${SQL_FILE}" ]] || [[ -z "${STEPS}" && -z "${SQL_FILE}" ]]; then
  die "give exactly one of --steps or --sql" 2
fi
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"
date_flags=(--run-date "${RUN_DATE}")
if [[ -n "${START_DATE}" || -n "${END_DATE}" ]]; then
  [[ -n "${START_DATE}" && -n "${END_DATE}" ]] || die "--start-date and --end-date go together" 2
  date_flags+=(--start-date "$(sa_validate_date "${START_DATE}")" --end-date "$(sa_validate_date "${END_DATE}")")
fi
param_flags=()
for p in ${PARAMS[@]+"${PARAMS[@]}"}; do
  [[ "${p}" =~ ^[A-Za-z_][A-Za-z0-9_]*=.*$ ]] || die "invalid --param '${p}'" 2
  param_flags+=(--param "${p}")
done

sa_init_log_file "marts_$(sa_compact_date "${RUN_DATE}")"
sa_ensure_kerberos

if [[ -n "${SQL_FILE}" ]]; then
  SQL_FILE="${SQL_FILE#sql/}"
  [[ "${SQL_FILE}" == marts/* ]] || die "--sql must point to a file under sql/marts/" 2
  [[ -f "${SA_SQL_ROOT}/${SQL_FILE}" ]] || die "SQL file not found: ${SA_SQL_ROOT}/${SQL_FILE}" 2
  if [[ "${ENGINE}" == beeline ]]; then
    # let the runner compute the hivevars, then hand the file to beeline_runner.sh
    hivevars="$(sa_python - "${SQL_FILE}" "${RUN_DATE}" "${START_DATE}" "${END_DATE}" \
                ${PARAMS[@]+"${PARAMS[@]}"} <<'PYEOF'
import sys
from store_analytics.common.config_loader import load_config
from store_analytics.jobs.run_marts import sql_hivevars
path, run_date, start, end = sys.argv[1:5]
overrides = dict(item.split("=", 1) for item in sys.argv[5:])
for key, value in sql_hivevars(path, run_date, load_config(), start or None, end or None, overrides).items():
    print("%s=%s" % (key, value))
PYEOF
)"
    hv_args=()
    while IFS= read -r line; do
      [[ -n "${line}" ]] && hv_args+=("${line}")
    done <<< "${hivevars}"
    exec bash "${SCRIPT_DIR}/beeline_runner.sh" -f "${SQL_FILE}" ${hv_args[@]+"${hv_args[@]}"}
  fi
  engine_flags=()
  [[ -n "${ENGINE}" ]] && engine_flags=(--engine "${ENGINE}")
  bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_marts --job-name mart_customer_360 -- \
    --env "${SA_ENV}" "${date_flags[@]}" --sql "${SQL_FILE}" ${engine_flags[@]+"${engine_flags[@]}"} \
    ${param_flags[@]+"${param_flags[@]}"} ${FLAGS[@]+"${FLAGS[@]}"}
  exit $?
fi

[[ "${STEPS}" =~ ^[a-z_0-9,-]+$ ]] || die "invalid --steps '${STEPS}'" 2
bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_marts --job-name mart_customer_360 -- \
  --env "${SA_ENV}" "${date_flags[@]}" --step "${STEPS}" ${param_flags[@]+"${param_flags[@]}"} ${FLAGS[@]+"${FLAGS[@]}"}
