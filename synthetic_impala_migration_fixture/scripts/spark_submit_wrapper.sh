#!/usr/bin/env bash
# Submit a synthmart entry point to YARN.
# Usage: spark_submit_wrapper.sh <src-relative-entry.py> [job args...]
# Example: spark_submit_wrapper.sh src/synthmart/data_engineering/run_core_build.py --run-date 2024-03-31
set -euo pipefail
source "$(dirname "$0")/common_env.sh"

if [[ $# -lt 1 ]]; then
    echo "usage: $0 <entry.py> [args...]" >&2
    exit 1
fi
ENTRY="$1"; shift
if [[ ! -f "${REPO_ROOT}/${ENTRY}" ]]; then
    log "entry point not found: ${ENTRY}"
    exit 1
fi
APP_NAME="synthmart_$(basename "${ENTRY}" .py)"

run "${SPARK_SUBMIT_BIN}" \
    --master yarn \
    --deploy-mode cluster \
    --name "${APP_NAME}" \
    --queue "${SPARK_QUEUE:-analytics_batch}" \
    --principal "${SERVICE_PRINCIPAL}" \
    --keytab "${SERVICE_KEYTAB}" \
    --num-executors "${NUM_EXECUTORS:-20}" \
    --executor-cores 4 \
    --executor-memory 8g \
    --driver-memory 4g \
    --properties-file "${CONFIG_DIR}/spark-defaults.conf" \
    --files "${CONFIG_DIR}/log4j.properties,${CONFIG_DIR}/job.properties" \
    --py-files "${PY_FILES_ZIP}" \
    --packages com.databricks:spark-avro_2.11:4.0.0 \
    --conf spark.yarn.maxAppAttempts=1 \
    --conf spark.yarn.executor.memoryOverhead=2048 \
    --conf "spark.driver.extraJavaOptions=-Dlog4j.configuration=log4j.properties" \
    --conf "spark.executor.extraJavaOptions=-Dlog4j.configuration=log4j.properties" \
    --conf spark.sql.sources.partitionOverwriteMode=dynamic \
    "${REPO_ROOT}/${ENTRY}" --env "${SYNTH_ENV}" "$@"
