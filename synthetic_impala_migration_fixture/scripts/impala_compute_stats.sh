#!/usr/bin/env bash
# Compute Impala statistics for the marts.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

run impala-shell -i "${IMPALA_HOST}" -k --ssl \
    --var=run_date="${RUN_DATE}" --var=month_key="${RUN_DATE:0:7}" \
    -f "${SQL_DIR}/maintenance/compute_stats_marts_impala.sql"
