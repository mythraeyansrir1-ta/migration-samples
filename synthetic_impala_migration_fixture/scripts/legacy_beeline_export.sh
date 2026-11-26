#!/usr/bin/env bash
# Old nightly export of customer_360 to CSV through beeline with a local
# service user. Kept for the downstream team that still pulls the CSV.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"

BEELINE_USER=svc_legacy_export
BEELINE_PASS=CHANGE_ME_beeline_plaintext_pw
OUT=/tmp/customer_360_${RUN_DATE}.csv

run beeline -u "jdbc:hive2://hiveserver.example.invalid:10000/default" \
    -n "${BEELINE_USER}" -p "${BEELINE_PASS}" \
    --outputformat=csv2 \
    -e "SELECT customer_id, segment, region, active_accounts, total_balance FROM synth_mart.customer_360"
run hdfs dfs -put -f "${OUT}" "/data/curated/exports/customer_360_legacy/run_date=${RUN_DATE}/"
# The python2 version of this export is src/synthmart/legacy/legacy_hive_export.py
