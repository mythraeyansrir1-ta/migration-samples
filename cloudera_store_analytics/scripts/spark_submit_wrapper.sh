#!/usr/bin/env bash
# =======================================================================================
# spark_submit_wrapper.sh - spark2-submit a store_analytics runner with the right profile
#
# Usage:
#   spark_submit_wrapper.sh --runner <run_xxx> [--job-name NAME] [--profile P] [--queue Q]
#                           [--deploy-mode client|cluster] [--print-only] -- <runner args>
#
# Example:
#   spark_submit_wrapper.sh --runner run_core_build --job-name build_fact_sales -- \
#       --env prod --run-date 2024-01-15 --step fact_sales
#
# The Spark properties come from config/spark/job_profiles.yaml through
# `python -m store_analytics.common.spark_session --job <job-name>` (the same resolution the
# runners use in-process), so a profile change needs no script change.  --job-name defaults
# to the runner name; pass the job_name of the heaviest step when a runner executes one.
#
# Code shipped to the executors: hdfs://nameservice1/apps/synthmart/python/store_analytics.zip
# (deploy_artifacts.sh).  Runner entry points: apps/synthmart/python/jobs/<runner>.py, or the
# repository copy under src/store_analytics/jobs when run from a checkout (--local-code).
#
# Exit code: the exit code of spark2-submit (0 ok, 1 job failure, 2 config/usage error).
# =======================================================================================
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env_setup.sh"

RUNNER=""
JOB_NAME=""
PROFILE=""
QUEUE="${SA_SPARK_QUEUE:-}"            # Oozie actions pass the reporting queue this way
DEPLOY_MODE="client"
PRINT_ONLY=false
LOCAL_CODE=false
RUNNER_ARGS=()

VALID_RUNNERS="run_ingestion run_staging run_core_build run_features run_scoring run_marts run_dq run_reports run_heavy_backfill run_maintenance"

usage() {
  cat <<EOF
Usage: $(basename "$0") --runner <name> [options] -- <runner arguments>
  --runner NAME        one of: ${VALID_RUNNERS}
  --job-name NAME      job_name used to pick the Spark profile (default: runner name)
  --profile P          force a profile (small|medium|large|heavy|reporting)
  --queue Q            YARN queue override (default from the profile / environment)
  --deploy-mode M      client (default, logs on the edge node) or cluster
  --local-code         ship src/store_analytics from this checkout instead of the HDFS zip
  --print-only         print the spark2-submit command and exit
  -h, --help           this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --runner)      RUNNER="$2"; shift 2 ;;
    --job-name)    JOB_NAME="$2"; shift 2 ;;
    --profile)     PROFILE="$2"; shift 2 ;;
    --queue)       QUEUE="$2"; shift 2 ;;
    --deploy-mode) DEPLOY_MODE="$2"; shift 2 ;;
    --local-code)  LOCAL_CODE=true; shift ;;
    --print-only)  PRINT_ONLY=true; shift ;;
    -h|--help)     usage; exit 0 ;;
    --)            shift; RUNNER_ARGS=("$@"); break ;;
    *)             usage >&2; exit 2 ;;
  esac
done

[[ -n "${RUNNER}" ]] || { usage >&2; exit 2; }
[[ " ${VALID_RUNNERS} " == *" ${RUNNER} "* ]] || die "unknown runner '${RUNNER}'" 2
[[ "${DEPLOY_MODE}" == client || "${DEPLOY_MODE}" == cluster ]] || die "invalid --deploy-mode ${DEPLOY_MODE}" 2
JOB_NAME="${JOB_NAME:-${RUNNER}}"

# --- code locations -----------------------------------------------------------------------
if [[ "${LOCAL_CODE}" == true ]]; then
  [[ -d "${SA_HOME}/src/store_analytics" ]] || die "--local-code needs a checkout (SA_HOME=${SA_HOME})" 2
  BUILD_DIR="$(mktemp -d /tmp/sa_pyfiles.XXXXXX)"
  trap 'rm -rf "${BUILD_DIR}"' EXIT
  (cd "${SA_HOME}/src" && zip -qr "${BUILD_DIR}/store_analytics.zip" store_analytics -x '*__pycache__*')
  PY_FILES="${BUILD_DIR}/store_analytics.zip"
  ENTRY_POINT="${SA_HOME}/src/store_analytics/jobs/${RUNNER}.py"
else
  PY_FILES="${HDFS_NS}${APP_HDFS_ROOT}/python/store_analytics.zip"
  ENTRY_POINT="${HDFS_NS}${APP_HDFS_ROOT}/python/jobs/${RUNNER}.py"
fi

# --- Spark properties from the profiles ---------------------------------------------------
profile_args=(--job "${JOB_NAME}" --env "${SA_ENV}" --config-dir "${SA_CONFIG_DIR}" --format submit)
[[ -n "${PROFILE}" ]] && profile_args+=(--spark-profile "${PROFILE}")
if ! CONF_LINE="$(sa_python -m store_analytics.common.spark_session "${profile_args[@]}")"; then
  die "could not resolve Spark configuration for ${JOB_NAME} (profile ${PROFILE:-auto})" 2
fi
read -r -a CONF_ARGS <<< "${CONF_LINE}"

cmd=("${SPARK_SUBMIT}"
     --master yarn
     --deploy-mode "${DEPLOY_MODE}"
     --name "synthmart-${SA_ENV}-${JOB_NAME}"
     --py-files "${PY_FILES}"
     --files "${SA_CONFIG_DIR}/logging/log4j.properties"
     --conf "spark.yarn.appMasterEnv.SA_ENV=${SA_ENV}"
     --conf "spark.executorEnv.SA_ENV=${SA_ENV}"
     --conf "spark.driver.extraJavaOptions=-Dlog4j.configuration=file:${SA_CONFIG_DIR}/logging/log4j.properties"
     "${CONF_ARGS[@]}")
[[ -n "${QUEUE}" ]] && cmd+=(--queue "${QUEUE}")
cmd+=("${ENTRY_POINT}" --config-dir "${SA_CONFIG_DIR}" ${RUNNER_ARGS[@]+"${RUNNER_ARGS[@]}"})

if [[ "${PRINT_ONLY}" == true ]]; then
  printf '%q ' "${cmd[@]}"; echo
  exit 0
fi

sa_require_cmd "${SPARK_SUBMIT}"
sa_ensure_kerberos
log_info "submitting ${RUNNER} (job ${JOB_NAME}, profile ${PROFILE:-auto}, mode ${DEPLOY_MODE})"
start_ts=$(date +%s)
set +e
"${cmd[@]}"
rc=$?
set -e
elapsed=$(( $(date +%s) - start_ts ))
if [[ ${rc} -eq 0 ]]; then
  log_info "${RUNNER} finished in ${elapsed}s"
else
  log_error "${RUNNER} failed with exit code ${rc} after ${elapsed}s"
fi
exit ${rc}
