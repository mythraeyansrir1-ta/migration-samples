#!/usr/bin/env bash
# Daily ingestion: wait for landing markers, register partitions, stage SQL
# reference feeds, then run the PySpark ingestors.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

"${SCRIPT_DIR}/check_landing_success.sh" "${RUN_DATE}" accounts customers transactions
"${SCRIPT_DIR}/hive_cli_msck_repair.sh" "${RUN_DATE}"

for hql in stg_products_load.hql stg_merchants_load.hql; do
    "${SCRIPT_DIR}/beeline_run_hql.sh" "sql/staging/${hql}"
done
"${SCRIPT_DIR}/beeline_run_hql.sh" sql/staging/stg_fx_rates_load.hql "start_date=${RUN_DATE}" "run_date=${RUN_DATE}"

"${SCRIPT_DIR}/spark_submit_wrapper.sh" src/synthmart/ingestion/ingest_runner.py --run-date "${RUN_DATE}"
"${SCRIPT_DIR}/beeline_run_hql.sh" sql/staging/stg_transactions_late_batches.hql "run_date=${RUN_DATE}"
