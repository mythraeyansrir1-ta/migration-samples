#!/usr/bin/env bash
# Submit one minimart job to YARN.
#   scripts/spark_submit_job.sh src/minimart/reporting/exports.py 2024-06-30 [--dry-run]
# DRY_RUN=1 (default) only prints the commands.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
JOB="${1:?usage: $0 <path to job .py under src> <run_dt> [job args]}"
RUN_DT="${2:?run date YYYY-MM-DD required}"
shift 2

KEYTAB="${MINI_KEYTAB:-/etc/security/keytabs/CHANGE_ME.keytab}"
PRINCIPAL="${MINI_PRINCIPAL:-svc_minimart@EXAMPLE.INVALID}"
QUEUE="${MINI_QUEUE:-root.analytics.batch}"

run() {
    if [[ "${DRY_RUN}" == "1" ]]; then echo "[dry-run] $*"; else "$@"; fi
}

[[ -f "${REPO_ROOT}/${JOB}" ]] || { echo "no such job: ${JOB}" >&2; exit 1; }

run kinit -kt "${KEYTAB}" "${PRINCIPAL}"
run spark2-submit \
    --master yarn \
    --deploy-mode cluster \
    --queue "${QUEUE}" \
    --name "minimart-$(basename "${JOB}" .py)-${RUN_DT}" \
    --properties-file "${REPO_ROOT}/config/spark-defaults.conf" \
    --files "${REPO_ROOT}/config/log4j.properties" \
    --conf "spark.driver.extraJavaOptions=-Dlog4j.configuration=log4j.properties" \
    --py-files "${REPO_ROOT}/dist/minimart.zip" \
    --keytab "${KEYTAB}" --principal "${PRINCIPAL}" \
    "${REPO_ROOT}/${JOB}" --run-dt "${RUN_DT}" "$@"
