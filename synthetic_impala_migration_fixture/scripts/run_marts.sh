#!/usr/bin/env bash
# Build the reporting marts, then make them visible in Impala.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"
MONTH_KEY="${RUN_DATE:0:7}"

"${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/analytics/run_marts.py --run-date "${RUN_DATE}"
"${SCRIPT_DIR}/beeline_run_hql.sh" sql/marts/mart_application_funnel.hql "start_date=${MONTH_KEY}-01" "run_date=${RUN_DATE}"
run impala-shell -i "${IMPALA_HOST}" -k --ssl \
    --var=month_key="${MONTH_KEY}" --var=month_start="${MONTH_KEY}-01" --var=month_end="${RUN_DATE}" \
    -f "${SQL_DIR}/marts/mart_agg_monthly_product_perf_impala.sql"
"${SCRIPT_DIR}/impala_refresh_marts.sh" "${RUN_DATE}"
"${SCRIPT_DIR}/impala_compute_stats.sh" "${RUN_DATE}"
