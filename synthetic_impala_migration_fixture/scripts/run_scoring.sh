#!/usr/bin/env bash
# Batch-score the latest features and publish scores.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

"${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/scoring/run_scoring.py --run-date "${RUN_DATE}"
if [[ "${PUBLISH_SCORES:-0}" == "1" ]]; then
    "${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/scoring/score_publisher.py --run-date "${RUN_DATE}"
fi
