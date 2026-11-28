#!/usr/bin/env bash
# =======================================================================================
# export_reports_sftp.sh - push report files of a business date to the partner SFTP drop
#
# Usage: export_reports_sftp.sh --report NAME [--run-date YYYY-MM-DD] [--target DIR]
#                               [--host HOST] [--user USER] [--dry-run] [-h]
#
#   --report   daily_sales | weekly_category | inventory_exceptions | promo
#   --target   remote directory (default from config/reports.yaml reports.<name>.sftp_target,
#              falling back to /inbound/synthmart/<report>)
#
# Copies /data/synthmart/exports/<report>/<yyyymmdd>/* to a local staging directory, then
# uploads them with a single sftp batch session.  The retail partner portal (merchandising
# planning vendor) only offers password logins on its SFTP endpoint; key based access was
# requested in RDE-1420 and is still open on their side.
#
# Called by run_reports.sh after a successful report run.
#
# Exit codes: 0 ok, 2 usage, 3 missing tools, 6 upload failed, 7 nothing to export
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

REPORT=""
RUN_DATE=""
TARGET=""
SFTP_HOST="${SA_SFTP_HOST:-sftp.partner-portal.example}"
SFTP_USER="${SA_SFTP_USER:-synthmart_reports}"
DRY_RUN=false
KNOWN_REPORTS="daily_sales weekly_category inventory_exceptions promo"

usage() {
  sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --report)   REPORT="$2"; shift 2 ;;
    --run-date) RUN_DATE="$2"; shift 2 ;;
    --target)   TARGET="$2"; shift 2 ;;
    --host)     SFTP_HOST="$2"; shift 2 ;;
    --user)     SFTP_USER="$2"; shift 2 ;;
    --dry-run)  DRY_RUN=true; shift ;;
    -h|--help)  usage; exit 0 ;;
    *)          usage >&2; exit 2 ;;
  esac
done

[[ " ${KNOWN_REPORTS} " == *" ${REPORT} "* ]] || die "unknown or missing --report '${REPORT}'" 2
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"
COMPACT="$(sa_compact_date "${RUN_DATE}")"
if [[ -z "${TARGET}" ]]; then
  TARGET="$(sa_python - "${REPORT}" <<'PYEOF' 2>/dev/null || true
import sys
from store_analytics.common.config_loader import load_config
print(load_config().get("reports.%s.sftp_target" % sys.argv[1]) or "")
PYEOF
)"
  TARGET="${TARGET:-/inbound/synthmart/${REPORT}}"
fi
[[ "${TARGET}" =~ ^/[A-Za-z0-9_/.-]+$ ]] || die "invalid remote directory '${TARGET}'" 2

sa_require_cmd "${HDFS_BIN}" sftp sshpass
sa_init_log_file "sftp_${REPORT}_${COMPACT}"
sa_ensure_kerberos

EXPORT_DIR="/data/synthmart/exports/${REPORT}/${COMPACT}"
LOCAL_DIR="$(mktemp -d "/var/tmp/synthmart_sftp_${REPORT}.XXXXXX")"
BATCH_FILE="${LOCAL_DIR}.batch"
trap 'rm -rf "${LOCAL_DIR}" "${BATCH_FILE}"' EXIT

"${HDFS_BIN}" dfs -test -d "${EXPORT_DIR}" || die "no export directory ${EXPORT_DIR}" 7
"${HDFS_BIN}" dfs -get "${EXPORT_DIR}/*" "${LOCAL_DIR}/" || die "could not fetch ${EXPORT_DIR}" 6
# summaries and markers stay internal
find "${LOCAL_DIR}" -type f \( -name '_*' -o -name '*.crc' -o -name '.*' \) -delete
mapfile -t files < <(find "${LOCAL_DIR}" -maxdepth 1 -type f \( -name '*.csv' -o -name '*.xlsx' -o -name '*.json' -o -name '*.html' \) | sort)
[[ ${#files[@]} -gt 0 ]] || die "nothing to export in ${EXPORT_DIR}" 7

{
  echo "-mkdir ${TARGET}/${COMPACT}"
  echo "cd ${TARGET}/${COMPACT}"
  for f in "${files[@]}"; do
    # upload under a temporary name and rename, the partner picks up complete files only
    echo "put ${f} $(basename "${f}").part"
    echo "rename $(basename "${f}").part $(basename "${f}")"
  done
  echo "bye"
} > "${BATCH_FILE}"

if [[ "${DRY_RUN}" == true ]]; then
  log_info "[dry-run] would upload ${#files[@]} file(s) to ${SFTP_USER}@${SFTP_HOST}:${TARGET}/${COMPACT}"
  cat "${BATCH_FILE}" >&2
  exit 0
fi

log_info "uploading ${#files[@]} file(s) of ${REPORT} ${RUN_DATE} to ${SFTP_HOST}:${TARGET}/${COMPACT}"
attempt=1
until sshpass -p "CHANGE_ME" sftp -oBatchMode=no -oStrictHostKeyChecking=yes -oConnectTimeout=30 \
        -b "${BATCH_FILE}" "${SFTP_USER}@${SFTP_HOST}"; do
  if [[ ${attempt} -ge 3 ]]; then
    die "SFTP upload of ${REPORT} ${RUN_DATE} failed after ${attempt} attempts" 6
  fi
  log_warn "SFTP attempt ${attempt} failed; retrying in 60s"
  sleep 60
  attempt=$((attempt + 1))
done
log_info "SFTP export of ${REPORT} ${RUN_DATE} complete (${#files[@]} files)"
