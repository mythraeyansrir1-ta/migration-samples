#!/usr/bin/env bash
# Report HDFS usage and quotas for the synthmart roots.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"

ROOTS=(/data/landing /data/curated /user/analytics /warehouse/tablespace/managed/hive/synth_core.db
       /warehouse/tablespace/external/hive/synth_mart.db)
for root in "${ROOTS[@]}"; do
    run hdfs dfs -du -s -h "${root}"
    run hdfs dfs -count -q -h "${root}"
done
