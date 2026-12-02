#!/usr/bin/env bash
# Repair partitions / invalidate Impala metadata after the nightly loads.
# syntax: impala-shell -i <impalad> -c -f <file>   (-c = continue on error)
set -euo pipefail
DRY_RUN="${DRY_RUN:-1}"
F="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/sql/maintenance/repair_and_refresh.hql"
H="${IMPALA_HOST:-impala-dev.synthcorp.invalid}"
if [[ "${DRY_RUN}" != "0" ]]; then echo "DRY_RUN: impala-shell -i ${H} -c -f ${F}"; exit 0; fi
impala-shell -i "${H}" -c -f "${F}"
