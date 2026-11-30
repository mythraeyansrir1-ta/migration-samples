#!/usr/bin/env bash
# Submit one synthmart module to YARN.
#
# syntax:
#   spark-submit --master yarn --deploy-mode cluster \
#       --py-files dist/synthmart.zip \
#       --conf spark.executor.memory=8g --conf spark.sql.shuffle.partitions=400 \
#       src/synthmart/<package>/<module>.py [module args]
#
# usage:
#   scripts/spark_submit_job.sh features/credit_features 2025-07-27
#   DRY_RUN=0 scripts/spark_submit_job.sh iq_pipelines/run_iq_loads --env dev
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-8g}"
SHUFFLE_PARTITIONS="${SHUFFLE_PARTITIONS:-400}"

if [[ $# -lt 1 ]]; then
    echo "usage: $0 <package/module> [args...]" >&2
    exit 1
fi
MODULE="$1"; shift
APP="${REPO_ROOT}/src/synthmart/${MODULE}.py"
[[ -f "${APP}" ]] || { echo "no such module: ${APP}" >&2; exit 1; }

CMD=(spark-submit --master yarn --deploy-mode cluster
     --py-files "${REPO_ROOT}/dist/synthmart.zip"
     --conf "spark.executor.memory=${EXECUTOR_MEMORY}"
     --conf "spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS}"
     --conf "spark.sql.sources.partitionOverwriteMode=dynamic"
     "${APP}" "$@")

if [[ "${DRY_RUN}" != "0" ]]; then
    echo "DRY_RUN: ${CMD[*]}"
else
    "${CMD[@]}"
fi
