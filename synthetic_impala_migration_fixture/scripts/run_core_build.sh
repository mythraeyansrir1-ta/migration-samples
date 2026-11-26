#!/usr/bin/env bash
# Build dimensions, facts and snapshots for one business date.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

NUM_EXECUTORS=40 "${SCRIPT_DIR}/spark_submit_wrapper.sh" \
    src/synthmart/data_engineering/run_core_build.py --run-date "${RUN_DATE}"
"${SCRIPT_DIR}/beeline_run_hql.sh" sql/maintenance/audit_row_count_check.hql "run_date=${RUN_DATE}"
"${SCRIPT_DIR}/beeline_run_hql.sh" sql/maintenance/analyze_core_tables.hql "run_date=${RUN_DATE}"
