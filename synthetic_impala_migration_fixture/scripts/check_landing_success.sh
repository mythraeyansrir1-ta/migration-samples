#!/usr/bin/env bash
# Fail unless every named source has a _SUCCESS marker for the load date.
# Usage: check_landing_success.sh <load_date> <source> [source ...]
set -euo pipefail
source "$(dirname "$0")/common_env.sh"

LOAD_DATE="${1:?usage: $0 <load_date> <source>...}"; shift
require_date "${LOAD_DATE}"
missing=0
for src in "$@"; do
    marker="/data/landing/${src}/load_date=${LOAD_DATE}/_SUCCESS"
    if [[ "${DRY_RUN}" == "0" ]]; then
        if ! hdfs dfs -test -e "${marker}"; then
            log "missing ${marker}"
            missing=$((missing + 1))
        fi
    else
        echo "DRY_RUN: hdfs dfs -test -e ${marker}"
    fi
done
exit "${missing}"
