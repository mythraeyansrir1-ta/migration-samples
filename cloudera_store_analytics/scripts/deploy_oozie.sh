#!/usr/bin/env bash
# =======================================================================================
# deploy_oozie.sh - validate and upload the Oozie workflows / coordinators, optionally submit
#
# Usage: deploy_oozie.sh --env dev|qa|prod [--only NAME[,NAME]] [--submit daily|hourly|heavy|maintenance]
#                        [--kill-running] [--skip-validate] [--dry-run] [-h]
#
#   dags/workflows/wf_*.xml     -> /apps/synthmart/oozie/wf_*/workflow.xml
#   dags/coordinators/coord_*.xml -> /apps/synthmart/oozie/coord_*/coordinator.xml
#   --submit     starts the coordinator with config/oozie/job-<kind>.properties, rewriting
#                envName / queue for dev and qa
#   --kill-running  kill the running coordinator of the same name first (schedule changes)
#
# Every file is checked with `oozie validate` (schema) before anything is uploaded; one bad
# file aborts the whole deployment so workflows and coordinators never get out of step.
#
# Exit codes: 0 ok, 1 upload/submit failed, 2 usage, 3 missing tools, 4 kerberos,
#             5 validation failed
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

ENV_ARG=""
ONLY=""
SUBMIT=""
KILL_RUNNING=false
VALIDATE=true
DRY_RUN=false
DAGS_DIR="${SA_HOME}/dags"
OOZIE_HDFS="${APP_HDFS_ROOT}/oozie"

usage() {
  sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --env)           ENV_ARG="$2"; shift 2 ;;
    --only)          ONLY="$2"; shift 2 ;;
    --submit)        SUBMIT="$2"; shift 2 ;;
    --kill-running)  KILL_RUNNING=true; shift ;;
    --skip-validate) VALIDATE=false; shift ;;
    --dry-run)       DRY_RUN=true; shift ;;
    -h|--help)       usage; exit 0 ;;
    *)               usage >&2; exit 2 ;;
  esac
done

case "${ENV_ARG}" in dev|qa|prod) ;; *) usage >&2; exit 2 ;; esac
export SA_ENV="${ENV_ARG}"
case "${SA_ENV}" in
  prod) OOZIE_URL="https://oozie.cdh.synthmart.example:11443/oozie" ;;
  qa)   OOZIE_URL="https://oozie-qa.cdh.synthmart.example:11443/oozie" ;;
  dev)  OOZIE_URL="https://oozie-dev.cdh.synthmart.example:11443/oozie" ;;
esac
export OOZIE_URL
if [[ -n "${SUBMIT}" ]]; then
  case "${SUBMIT}" in
    daily)       PROPS="job-daily.properties";               COORD=coord_daily_master ;;
    hourly)      PROPS="job-hourly.properties";              COORD=coord_clickstream_hourly ;;
    heavy)       PROPS="job-heavy-weekly.properties";        COORD=coord_heavy_backfill_weekly ;;
    maintenance) PROPS="job-maintenance-monthly.properties"; COORD=coord_maintenance_monthly ;;
    *) die "--submit must be daily, hourly, heavy or maintenance" 2 ;;
  esac
fi
sa_require_cmd oozie "${HDFS_BIN}"
sa_init_log_file "deploy_oozie_${SA_ENV}"
sa_lock "deploy_oozie_${SA_ENV}"
sa_ensure_kerberos

run() {
  if [[ "${DRY_RUN}" == true ]]; then
    log_info "[dry-run] $*"
    return 0
  fi
  "$@"
}

selected() {
  local name="$1"
  [[ -z "${ONLY}" || ",${ONLY}," == *",${name},"* ]]
}

# --- collect + validate -------------------------------------------------------------------
declare -a sources=() targets=()
for xml in "${DAGS_DIR}"/workflows/wf_*.xml; do
  name="$(basename "${xml}" .xml)"
  selected "${name}" || continue
  sources+=("${xml}"); targets+=("${OOZIE_HDFS}/${name}/workflow.xml")
done
for xml in "${DAGS_DIR}"/coordinators/coord_*.xml; do
  name="$(basename "${xml}" .xml)"
  selected "${name}" || continue
  sources+=("${xml}"); targets+=("${OOZIE_HDFS}/${name}/coordinator.xml")
done
[[ ${#sources[@]} -gt 0 ]] || die "nothing selected (--only ${ONLY})" 2

if [[ "${VALIDATE}" == true ]]; then
  invalid=0
  for xml in "${sources[@]}"; do
    if ! oozie validate -oozie "${OOZIE_URL}" "${xml}" >/dev/null 2>&1; then
      log_error "schema validation failed: ${xml}"
      oozie validate -oozie "${OOZIE_URL}" "${xml}" >&2 || true
      invalid=$((invalid + 1))
    fi
  done
  [[ ${invalid} -eq 0 ]] || die "${invalid} invalid Oozie file(s); nothing deployed" 5
  log_info "validated ${#sources[@]} Oozie file(s)"
fi

# --- upload -------------------------------------------------------------------------------
for i in "${!sources[@]}"; do
  target_dir="$(dirname "${targets[$i]}")"
  run "${HDFS_BIN}" dfs -mkdir -p "${target_dir}"
  run "${HDFS_BIN}" dfs -put -f "${sources[$i]}" "${targets[$i]}"
  log_info "uploaded $(basename "${sources[$i]}") -> ${targets[$i]}"
done
run "${HDFS_BIN}" dfs -chmod -R 750 "${OOZIE_HDFS}"

# --- submit -------------------------------------------------------------------------------
if [[ -n "${SUBMIT}" ]]; then
  props_src="${SA_CONFIG_DIR}/oozie/${PROPS}"
  [[ -f "${props_src}" ]] || die "properties not found: ${props_src}" 2
  props="$(mktemp /tmp/sa_oozie_props.XXXXXX)"
  trap 'rm -f "${props}"' EXIT
  sed -e "s/^envName=.*/envName=${SA_ENV}/" "${props_src}" > "${props}"
  if [[ "${SA_ENV}" != prod ]]; then
    sed -i -e "s/hs2-lb\.cdh/hs2-lb-${SA_ENV}.cdh/; s/hms0\([12]\)\.cdh/hms0\1-${SA_ENV}.cdh/g" \
           -e "s/yarn-rm\.cdh/yarn-rm-${SA_ENV}.cdh/" -e "s/^useLegacyHiveStaging=.*/useLegacyHiveStaging=false/" "${props}"
  fi
  if [[ "${KILL_RUNNING}" == true ]]; then
    running="$(oozie jobs -oozie "${OOZIE_URL}" -jobtype coordinator -filter "name=${COORD};status=RUNNING" 2>/dev/null \
               | awk '/-C$/ {print $1}' || true)"
    for job in ${running}; do
      log_warn "killing running coordinator ${COORD} ${job}"
      run oozie job -oozie "${OOZIE_URL}" -kill "${job}"
    done
  fi
  log_info "submitting ${COORD} with ${PROPS} (${SA_ENV})"
  if [[ "${DRY_RUN}" == true ]]; then
    log_info "[dry-run] oozie job -config ${props} -run"
  else
    job_id="$(oozie job -oozie "${OOZIE_URL}" -config "${props}" -run | awk '{print $2}')"
    [[ -n "${job_id}" ]] || die "coordinator submission returned no job id" 1
    log_info "coordinator ${COORD} started: ${job_id}"
  fi
fi
