#!/usr/bin/env bash
# =======================================================================================
# hdfs_landing_housekeeping.sh - landing / archive / reject / tmp retention on HDFS
#
# Usage: hdfs_landing_housekeeping.sh [--landing-days N] [--archive-days N] [--reject-days N]
#                                     [--tmp-days N] [--feeds f1,f2] [--dry-run] [-h]
#
# Deletes dated directories (<root>/<feed>/<yyyymmdd>) older than the retention:
#   /data/synthmart/landing   14 days   files the ingestion did not move (failed drops)
#   /data/synthmart/archive   90 days   original landing files after a successful load
#   /data/synthmart/reject    90 days   rejected records
#   /data/synthmart/tmp        3 days   job scratch directories (<job>/<run_id>)
# and re-creates the shared upload area /data/synthmart/landing/_tmp that the SFTP gateway
# uses for partial uploads.
#
# Cron on the edge node, daily 05:30 UTC (after the ingestion window):
#   30 5 * * * svc_synthmart /opt/synthmart/store_analytics/scripts/hdfs_landing_housekeeping.sh
# Retention values mirror config/base.yaml (retention.*).
#
# Exit codes: 0 ok, 1 some deletions failed, 2 usage, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

LANDING_DAYS=14
ARCHIVE_DAYS=90
REJECT_DAYS=90
TMP_DAYS=3
FEEDS=""
DRY_RUN=false
DATA_ROOT="/data/synthmart"
UPLOAD_TMP="${DATA_ROOT}/landing/_tmp"
FAILURES=0
DELETED=0

usage() {
  sed -n '3,19p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --landing-days) LANDING_DAYS="$2"; shift 2 ;;
    --archive-days) ARCHIVE_DAYS="$2"; shift 2 ;;
    --reject-days)  REJECT_DAYS="$2"; shift 2 ;;
    --tmp-days)     TMP_DAYS="$2"; shift 2 ;;
    --feeds)        FEEDS="$2"; shift 2 ;;
    --dry-run)      DRY_RUN=true; shift ;;
    -h|--help)      usage; exit 0 ;;
    *)              usage >&2; exit 2 ;;
  esac
done

for n in "${LANDING_DAYS}" "${ARCHIVE_DAYS}" "${REJECT_DAYS}" "${TMP_DAYS}"; do
  [[ "${n}" =~ ^[0-9]+$ && "${n}" -ge 1 ]] || die "retention values must be positive integers" 2
done
[[ "${LANDING_DAYS}" -ge 7 ]] || die "--landing-days below 7 would delete drops still inside the late window" 2

sa_init_log_file "hdfs_housekeeping"
sa_lock "hdfs_housekeeping"
sa_ensure_kerberos
sa_require_cmd "${HDFS_BIN}"

hdfs_dirs() {
  # child directories of $1 (full paths), nothing when $1 does not exist
  "${HDFS_BIN}" dfs -ls "$1" 2>/dev/null | awk '$1 ~ /^d/ {print $NF}' || true
}

remove_dir() {
  local path="$1"
  if [[ "${DRY_RUN}" == true ]]; then
    log_info "[dry-run] would delete ${path}"
    return 0
  fi
  if "${HDFS_BIN}" dfs -rm -r -skipTrash "${path}" >/dev/null 2>&1; then
    DELETED=$((DELETED + 1))
  else
    log_error "could not delete ${path}"
    FAILURES=$((FAILURES + 1))
  fi
}

purge_dated() {
  # purge_dated <root> <days> : delete <root>/<feed>/<yyyymmdd> older than <days>
  local root="$1" days="$2"
  local cutoff feed_dir day_dir day feed
  cutoff="$(date -u -d "-${days} days" +%Y%m%d)"
  log_info "purging ${root}/<feed>/<yyyymmdd> before ${cutoff} (${days} days)"
  while read -r feed_dir; do
    [[ -n "${feed_dir}" ]] || continue
    feed="$(basename "${feed_dir}")"
    [[ "${feed}" == _* ]] && continue                       # _tmp, _quarantine
    if [[ -n "${FEEDS}" && ",${FEEDS}," != *",${feed},"* ]]; then
      continue
    fi
    while read -r day_dir; do
      [[ -n "${day_dir}" ]] || continue
      day="$(basename "${day_dir}")"
      [[ "${day}" =~ ^[0-9]{8}$ ]] || continue
      if [[ "${day}" < "${cutoff}" ]]; then
        remove_dir "${day_dir}"
      fi
    done < <(hdfs_dirs "${feed_dir}")
  done < <(hdfs_dirs "${root}")
}

purge_tmp() {
  # job scratch: /data/synthmart/tmp/<job>/<run_id>, by modification date
  local days="$1" cutoff line path mdate
  cutoff="$(date -u -d "-${days} days" +%Y-%m-%d)"
  log_info "purging ${DATA_ROOT}/tmp/<job>/<run_id> modified before ${cutoff}"
  while read -r line; do
    [[ "${line}" == d* ]] || continue
    mdate="$(echo "${line}" | awk '{print $6}')"
    path="$(echo "${line}" | awk '{print $NF}')"
    [[ "$(echo "${path}" | tr -cd '/' | wc -c)" -eq 5 ]] || continue  # depth: /data/synthmart/tmp/<job>/<run>
    if [[ "${mdate}" < "${cutoff}" ]]; then
      remove_dir "${path}"
    fi
  done < <("${HDFS_BIN}" dfs -ls -R "${DATA_ROOT}/tmp" 2>/dev/null || true)
}

reset_upload_area() {
  # The SFTP gateway (user sftpgw) and the vendor push agents (several service users) write
  # partial uploads here and rename them into landing/<feed>/<yyyymmdd> when complete.
  if [[ "${DRY_RUN}" == true ]]; then
    log_info "[dry-run] would recreate ${UPLOAD_TMP}"
    return 0
  fi
  "${HDFS_BIN}" dfs -mkdir -p "${UPLOAD_TMP}"
  # stale partial uploads older than a day are useless (the vendors restart from scratch)
  local cutoff line
  cutoff="$(date -u -d '-1 day' +%Y-%m-%d)"
  while read -r line; do
    [[ -n "${line}" && "${line}" != Found* ]] || continue
    if [[ "$(echo "${line}" | awk '{print $6}')" < "${cutoff}" ]]; then
      remove_dir "$(echo "${line}" | awk '{print $NF}')"
    fi
  done < <("${HDFS_BIN}" dfs -ls "${UPLOAD_TMP}" 2>/dev/null || true)
  # RDE-1188: the gateway user and the push agents are not in a common group, so the upload
  # area has to be writable for everyone or renames from one agent's partial file fail
  "${HDFS_BIN}" dfs -chmod -R 777 /data/synthmart/landing/_tmp
}

purge_dated "${DATA_ROOT}/landing" "${LANDING_DAYS}"
purge_dated "${DATA_ROOT}/archive" "${ARCHIVE_DAYS}"
purge_dated "${DATA_ROOT}/reject" "${REJECT_DAYS}"
purge_tmp "${TMP_DAYS}"
reset_upload_area

log_info "housekeeping finished: ${DELETED} director(y|ies) deleted, ${FAILURES} failure(s)"
[[ ${FAILURES} -eq 0 ]] || exit 1
