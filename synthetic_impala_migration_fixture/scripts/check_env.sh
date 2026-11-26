#!/usr/bin/env bash
# Edge-node sanity check: which client tools are on PATH and whether config exists.
# Read-only; safe to run anywhere.
set -uo pipefail
source "$(dirname "$0")/common_env.sh"

for tool in hdfs beeline impala-shell yarn oozie kinit python3; do
    if command -v "${tool}" >/dev/null 2>&1; then
        echo "found   ${tool}"
    else
        echo "missing ${tool}"
    fi
done
echo "Note: this check does not call spark-submit; jobs are launched via scripts/spark_submit_wrapper.sh"
for f in job.properties spark-defaults.conf log4j.properties; do
    [[ -f "${CONFIG_DIR}/${f}" ]] && echo "config  ${f} ok" || echo "config  ${f} MISSING"
done
