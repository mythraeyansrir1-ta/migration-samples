#!/usr/bin/env bash
# Register raw landing partitions with the legacy Hive CLI.
# (The hive CLI is deprecated in favour of beeline but is still used here
#  because it reads the local hive-site.xml for metastore-direct access.)
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
RUN_DATE="${1:-$RUN_DATE}"
require_date "${RUN_DATE}"

run hive --hivevar run_date="${RUN_DATE}" -f "${SQL_DIR}/maintenance/msck_repair_raw.hql"
run hive -e "SHOW PARTITIONS synth_raw.transactions_raw PARTITION (load_date='${RUN_DATE}');"
