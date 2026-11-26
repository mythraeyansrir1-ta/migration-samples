#!/usr/bin/env bash
# Move processed landing partitions into the archive area and drop old archives.
# Usage: archive_landing.sh <load_date> [retention_days]
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
LOAD_DATE="${1:?usage: $0 <load_date> [retention_days]}"
RETENTION_DAYS="${2:-90}"
require_date "${LOAD_DATE}"

for src in accounts customers transactions applications interactions fx_rates; do
    run hdfs dfs -mkdir -p "/data/landing/_archive/${src}"
    run hdfs dfs -mv "/data/landing/${src}/load_date=${LOAD_DATE}" "/data/landing/_archive/${src}/"
done
CUTOFF="$(date -d "${LOAD_DATE} - ${RETENTION_DAYS} days" +%F 2>/dev/null || echo 1970-01-01)"
log "archives older than ${CUTOFF} are removed by sql/maintenance/drop_expired_partitions.hql + this purge"
run hdfs dfs -rm -r -skipTrash "/data/landing/_archive/*/load_date=${CUTOFF}"
