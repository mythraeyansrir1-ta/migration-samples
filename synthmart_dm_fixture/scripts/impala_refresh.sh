#!/usr/bin/env bash
# Repair partitions / invalidate Impala metadata after the nightly loads.
#
# syntax:
#   impala-shell -i <impalad host> -c -f <file.sql>      # -c keeps going after an error
#   impala-shell -i <impalad host> -q "INVALIDATE METADATA db.table"
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
IMPALA_HOST="${IMPALA_HOST:-impala-dev.synthcorp.invalid}"
SQL_FILE="${REPO_ROOT}/sql/maintenance/repair_and_refresh.hql"

if [[ "${DRY_RUN}" != "0" ]]; then
    echo "DRY_RUN: impala-shell -i ${IMPALA_HOST} -c -f ${SQL_FILE}"
    exit 0
fi
impala-shell -i "${IMPALA_HOST}" -c -f "${SQL_FILE}"
