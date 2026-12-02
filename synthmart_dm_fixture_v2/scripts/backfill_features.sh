#!/usr/bin/env bash
# Rebuild monthly features for month-end run dates.
# syntax: scripts/spark_submit_job.sh features/<module> <run_date>
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export DRY_RUN="${DRY_RUN:-1}"
RUN_DATES=("${@:-2025-06-29 2025-07-27}")
# RUN_DATES=(2025-01-26 2025-02-23 2025-03-30)   # Q1 restatement
for rd in ${RUN_DATES[*]}; do
    for mod in credit_features deposit_features revenue_features customer_360 txn_behavior; do
        "${HERE}/spark_submit_job.sh" "features/${mod}" "${rd}"
    done
done
