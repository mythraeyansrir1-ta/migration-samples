#!/usr/bin/env bash
# =======================================================================================
# deploy_artifacts.sh - publish the application to /apps/synthmart on HDFS
#
# Usage: deploy_artifacts.sh --env dev|qa|prod --zip dist/store_analytics.zip
#                            [--skip-sql] [--skip-config] [--dry-run] [-h]
#
# Uploads (HDFS paths relative to /apps/synthmart):
#   python/store_analytics.zip         the package (make package)          --py-files
#   python/jobs/*.py                   runner entry points                  spark2-submit / Oozie <jar>
#   sql/**                             HiveQL / Impala SQL                  hive2 <script>, SqlRunner
#   scripts/*.sh, scripts/*.py         shell actions, TRANSFORM scripts     Oozie <file>, ADD FILE
#   config/sa_config.zip               config/ directory as an archive      Oozie <archive>#sa_config
#   schemas/*.avsc                     Avro schemas (hdfs_download/schemas) loyalty_events_raw DDL
# Oozie XML is deployed separately by deploy_oozie.sh (make oozie-deploy).
#
# The previous release is kept under /apps/synthmart/releases/<timestamp> for rollback:
#   hdfs dfs -cp -f /apps/synthmart/releases/<ts>/* /apps/synthmart/
#
# Exit codes: 0 ok, 1 upload failed, 2 usage, 3 missing tools, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

ENV_ARG=""
ZIP=""
SKIP_SQL=false
SKIP_CONFIG=false
DRY_RUN=false
APP="${APP_HDFS_ROOT}"
RELEASE_TS="$(date -u +%Y%m%dT%H%M%S)"

usage() {
  sed -n '3,18p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --env)         ENV_ARG="$2"; shift 2 ;;
    --zip)         ZIP="$2"; shift 2 ;;
    --skip-sql)    SKIP_SQL=true; shift ;;
    --skip-config) SKIP_CONFIG=true; shift ;;
    --dry-run)     DRY_RUN=true; shift ;;
    -h|--help)     usage; exit 0 ;;
    *)             usage >&2; exit 2 ;;
  esac
done

case "${ENV_ARG}" in dev|qa|prod) ;; *) usage >&2; exit 2 ;; esac
export SA_ENV="${ENV_ARG}"
[[ -n "${ZIP}" && -f "${ZIP}" ]] || die "package not found: '${ZIP}' (run make package)" 2
[[ -d "${SA_HOME}/src/store_analytics/jobs" ]] || die "run from a repository checkout (SA_HOME=${SA_HOME})" 2
if [[ "${SA_ENV}" == prod && "${CI:-}" != "true" ]]; then
  die "prod deployments run from the Jenkins release pipeline (CI=true)" 2
fi
sa_require_cmd "${HDFS_BIN}" zip unzip
unzip -tq "${ZIP}" >/dev/null || die "${ZIP} is not a valid zip archive" 2

sa_init_log_file "deploy_artifacts_${SA_ENV}"
sa_lock "deploy_${SA_ENV}"
sa_ensure_kerberos

hdfs_cmd() {
  if [[ "${DRY_RUN}" == true ]]; then
    log_info "[dry-run] hdfs dfs $*"
    return 0
  fi
  "${HDFS_BIN}" dfs "$@"
}

STAGE_DIR="$(mktemp -d /tmp/sa_deploy.XXXXXX)"
trap 'rm -rf "${STAGE_DIR}"' EXIT

# --- assemble ------------------------------------------------------------------------------
mkdir -p "${STAGE_DIR}/python/jobs" "${STAGE_DIR}/scripts" "${STAGE_DIR}/config" "${STAGE_DIR}/schemas"
cp "${ZIP}" "${STAGE_DIR}/python/store_analytics.zip"
cp "${SA_HOME}"/src/store_analytics/jobs/run_*.py "${STAGE_DIR}/python/jobs/"
cp "${SA_HOME}"/scripts/*.sh "${SA_HOME}"/scripts/*.py "${STAGE_DIR}/scripts/"
if [[ "${SKIP_SQL}" != true ]]; then
  cp -r "${SA_HOME}/sql" "${STAGE_DIR}/sql"
fi
if [[ "${SKIP_CONFIG}" != true ]]; then
  (cd "${SA_HOME}/config" && zip -qr "${STAGE_DIR}/config/sa_config.zip" . -x '*.pyc')
fi
if compgen -G "${SA_HOME}/hdfs_download/schemas/*.avsc" >/dev/null; then
  cp "${SA_HOME}"/hdfs_download/schemas/*.avsc "${STAGE_DIR}/schemas/"
fi
version="$(sed -n 's/^__version__ = "\(.*\)"/\1/p' "${SA_HOME}/src/store_analytics/version.py")"
printf '{"version": "%s", "env": "%s", "deployed_ts": "%s", "deployed_by": "%s"}\n' \
  "${version}" "${SA_ENV}" "${RELEASE_TS}" "$(id -un)" > "${STAGE_DIR}/RELEASE.json"
file_count=$(find "${STAGE_DIR}" -type f | wc -l)
log_info "assembled release ${version} (${file_count} files) for ${SA_ENV}"

# --- keep the previous release ------------------------------------------------------------
if "${HDFS_BIN}" dfs -test -e "${APP}/python/store_analytics.zip" 2>/dev/null; then
  hdfs_cmd -mkdir -p "${APP}/releases/${RELEASE_TS}"
  for part in python sql scripts config schemas; do
    if "${HDFS_BIN}" dfs -test -d "${APP}/${part}" 2>/dev/null; then
      hdfs_cmd -cp "${APP}/${part}" "${APP}/releases/${RELEASE_TS}/"
    fi
  done
  log_info "previous release kept in ${APP}/releases/${RELEASE_TS}"
fi

# --- upload ---------------------------------------------------------------------------------
hdfs_cmd -mkdir -p "${APP}/python/jobs" "${APP}/scripts" "${APP}/config" "${APP}/schemas" "${APP}/lib" "${APP}/oozie"
hdfs_cmd -put -f "${STAGE_DIR}/python/store_analytics.zip" "${APP}/python/store_analytics.zip"
hdfs_cmd -put -f "${STAGE_DIR}"/python/jobs/*.py "${APP}/python/jobs/"
hdfs_cmd -put -f "${STAGE_DIR}"/scripts/* "${APP}/scripts/"
if [[ "${SKIP_SQL}" != true ]]; then
  hdfs_cmd -rm -r -f -skipTrash "${APP}/sql"
  hdfs_cmd -put -f "${STAGE_DIR}/sql" "${APP}/sql"
fi
if [[ "${SKIP_CONFIG}" != true ]]; then
  hdfs_cmd -put -f "${STAGE_DIR}/config/sa_config.zip" "${APP}/config/sa_config.zip"
fi
if compgen -G "${STAGE_DIR}/schemas/*.avsc" >/dev/null; then
  hdfs_cmd -put -f "${STAGE_DIR}"/schemas/*.avsc "${APP}/schemas/"
fi
hdfs_cmd -put -f "${STAGE_DIR}/RELEASE.json" "${APP}/RELEASE.json"

# owner rwx, group (synthmart-etl, Oozie launchers) r-x, nobody else
hdfs_cmd -chmod -R 750 /apps/synthmart
log_info "deployed ${version} to ${HDFS_NS}${APP} (${SA_ENV})"

# prune releases older than the last five
mapfile -t releases < <("${HDFS_BIN}" dfs -ls "${APP}/releases" 2>/dev/null | awk '$1 ~ /^d/ {print $NF}' | sort)
if [[ ${#releases[@]} -gt 5 ]]; then
  for old in "${releases[@]:0:${#releases[@]}-5}"; do
    hdfs_cmd -rm -r -f -skipTrash "${old}"
  done
fi
