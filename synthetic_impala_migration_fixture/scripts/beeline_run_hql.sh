#!/usr/bin/env bash
# Run a repo HQL file through beeline with --hivevar substitutions.
# Usage: beeline_run_hql.sh sql/staging/stg_fx_rates_load.hql run_date=2024-03-31 [k=v ...]
set -euo pipefail
source "$(dirname "$0")/common_env.sh"

HQL="${1:?usage: $0 <repo-relative .hql> [k=v ...]}"; shift
if [[ ! -f "${REPO_ROOT}/${HQL}" ]]; then
    log "missing HQL file ${HQL}"
    exit 1
fi
VARS=()
for kv in "$@"; do
    VARS+=(--hivevar "${kv}")
done

run beeline -u "${BEELINE_JDBC_URL}" \
    --silent=true --showHeader=false --outputformat=tsv2 \
    --hiveconf mapreduce.job.queuename="${HIVE_QUEUE:-analytics_batch}" \
    "${VARS[@]+"${VARS[@]}"}" \
    -f "${REPO_ROOT}/${HQL}"
