#!/usr/bin/env bash
# REFRESH / INVALIDATE METADATA after Spark or Hive wrote the marts.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

run impala-shell -i "${IMPALA_HOST}" -k --ssl \
    --var=run_date="${RUN_DATE}" \
    -f "${SQL_DIR}/maintenance/refresh_marts_impala.sql"
