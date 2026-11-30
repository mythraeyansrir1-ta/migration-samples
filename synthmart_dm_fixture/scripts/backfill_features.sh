#!/usr/bin/env bash
# Rebuild the monthly feature tables for a list of month-end run dates.
#
# syntax (per module and run date):
#   scripts/spark_submit_job.sh features/<module> <run_date>
#   -> spark-submit ... src/synthmart/features/<module>.py <run_date>
#
# usage:
#   scripts/backfill_features.sh 2025-05-25 2025-06-29 2025-07-27
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export DRY_RUN="${DRY_RUN:-1}"

FEATURE_MODULES=(credit_features deposit_features revenue_features customer_360 txn_behavior)
RUN_DATES=("$@")
if [[ ${#RUN_DATES[@]} -eq 0 ]]; then
    # default: last three month-end run dates
    RUN_DATES=(2025-05-25 2025-06-29 2025-07-27)
fi
# RUN_DATES=(2025-01-26 2025-02-23 2025-03-30 2025-04-27)   # Q1 restatement

for rd in "${RUN_DATES[@]}"; do
    for mod in "${FEATURE_MODULES[@]}"; do
        echo "== ${mod} ${rd}"
        "${HERE}/spark_submit_job.sh" "features/${mod}" "${rd}"
    done
done
