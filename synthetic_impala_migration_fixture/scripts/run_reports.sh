#!/usr/bin/env bash
# Produce daily (and month-end) report packs.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

"${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/reporting/run_reports.py --run-date "${RUN_DATE}"
NEXT_DAY="$(date -d "${RUN_DATE} + 1 day" +%d 2>/dev/null || echo 00)"
if [[ "${NEXT_DAY}" == "01" ]]; then
    "${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/reporting/monthly_pack.py --run-date "${RUN_DATE}"
fi
