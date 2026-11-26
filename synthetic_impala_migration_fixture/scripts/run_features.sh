#!/usr/bin/env bash
# Build the feature tables and the wide feature store for one date.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

"${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/features/run_feature_build.py --run-date "${RUN_DATE}"
"${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/features/feature_validation.py --run-date "${RUN_DATE}"
