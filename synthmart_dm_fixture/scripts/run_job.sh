#!/usr/bin/env bash
# Run one synthmart job module locally / on the edge node (client mode, no spark-submit wrapper).
#
# syntax:
#   source config/env.sh
#   python -m synthmart.<package>.<module> [args]
#
# usage:
#   scripts/run_job.sh synthmart.insights.deposit_trends 2025-07-27
#   DRY_RUN=0 scripts/run_job.sh synthmart.monitoring.freshness
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../config/env.sh
source "${REPO_ROOT}/config/env.sh"

MODULE="${1:?usage: $0 synthmart.<package>.<module> [args...]}"; shift
MOD_FILE="${REPO_ROOT}/src/$(echo "${MODULE}" | tr '.' '/').py"
[[ -f "${MOD_FILE}" ]] || { echo "no such module: ${MODULE}" >&2; exit 1; }

if [[ "${DRY_RUN}" != "0" ]]; then
    echo "DRY_RUN: (cd ${REPO_ROOT} && PYTHONPATH=${PYTHONPATH} ${PYSPARK_PYTHON} -m ${MODULE} $*)"
    exit 0
fi
cd "${REPO_ROOT}"
"${PYSPARK_PYTHON}" -m "${MODULE}" "$@"
