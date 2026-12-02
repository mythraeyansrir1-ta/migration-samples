#!/usr/bin/env bash
# Submit one module to YARN.
# syntax: spark-submit --master yarn --deploy-mode cluster --py-files dist/synthmart.zip --conf k=v src/synthmart/<pkg>/<module>.py
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
APP="${ROOT}/src/synthmart/${1:?usage: $0 <package/module> [args]}.py"; shift
[[ -f "${APP}" ]] || { echo "no such module: ${APP}" >&2; exit 1; }
CMD=(spark-submit --master yarn --deploy-mode cluster --py-files "${ROOT}/dist/synthmart.zip"
     --conf "spark.executor.memory=${EXECUTOR_MEMORY:-8g}" --conf spark.sql.sources.partitionOverwriteMode=dynamic "${APP}" "$@")
if [[ "${DRY_RUN}" != "0" ]]; then echo "DRY_RUN: ${CMD[*]}"; exit 0; fi
"${CMD[@]}"
