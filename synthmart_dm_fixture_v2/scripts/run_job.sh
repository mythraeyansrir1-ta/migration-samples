#!/usr/bin/env bash
# Run one job module on the edge node.
# syntax: source config/env.sh; python -m synthmart.<package>.<module> [args]
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${ROOT}/config/env.sh"
DRY_RUN="${DRY_RUN:-1}"
M="${1:?usage: $0 synthmart.<package>.<module> [args]}"; shift
[[ -f "${ROOT}/src/${M//.//}.py" ]] || { echo "no such module: ${M}" >&2; exit 1; }
if [[ "${DRY_RUN}" != "0" ]]; then echo "DRY_RUN: ${PYSPARK_PYTHON} -m ${M} $*"; exit 0; fi
cd "${ROOT}" && "${PYSPARK_PYTHON}" -m "${M}" "$@"
