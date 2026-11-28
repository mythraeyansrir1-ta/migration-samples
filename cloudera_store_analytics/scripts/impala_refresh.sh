#!/usr/bin/env bash
# =======================================================================================
# impala_refresh.sh - make Impala see what Hive and Spark wrote
#
# Usage: impala_refresh.sh [--run-date YYYY-MM-DD] [--tables t1,t2] [--compute-stats]
#                          [--invalidate-only] [--list FILE] [--dry-run]
#
#   default            REFRESH / INVALIDATE METADATA for the tables in
#                      config/impala/refresh_tables.txt, then
#                      sql/maintenance/invalidate_refresh_impala.sql with --var=run_dt
#   --tables           refresh only these tables (after an ad-hoc fix)
#   --compute-stats    also run sql/maintenance/compute_stats_impala.sql (monthly workflow;
#                      COMPUTE INCREMENTAL STATS + HDFS cache pool assignment)
#   --invalidate-only  only the invalidate entries of the list (after a DDL deploy)
#
# Shell action at the end of wf_stage_core_daily and wf_marts_reporting_daily (refresh) and
# of wf_maintenance_monthly (--compute-stats).  All statements of one phase go through a
# single impala-shell session: one Kerberos handshake instead of forty.
#
# Exit codes: 0 ok, 1 impala-shell failed, 2 usage, 3 impala-shell missing, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

RUN_DATE=""
TABLES=""
COMPUTE_STATS=false
INVALIDATE_ONLY=false
DRY_RUN=false
LIST_FILE="${SA_CONFIG_DIR}/impala/refresh_tables.txt"

usage() {
  sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --run-date)        RUN_DATE="$2"; shift 2 ;;
    --tables)          TABLES="$2"; shift 2 ;;
    --compute-stats)   COMPUTE_STATS=true; shift ;;
    --invalidate-only) INVALIDATE_ONLY=true; shift ;;
    --list)            LIST_FILE="$2"; shift 2 ;;
    --dry-run)         DRY_RUN=true; shift ;;
    -h|--help)         usage; exit 0 ;;
    *)                 usage >&2; exit 2 ;;
  esac
done

RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"
[[ -f "${LIST_FILE}" ]] || die "table list not found: ${LIST_FILE}" 2

impala_cmd=(impala-shell -i "${IMPALAD}" -k --ssl --quiet
            --query_option="REQUEST_POOL=root.synthmart.reporting" --query_option="SYNC_DDL=0")

run_impala() {
  # run_impala <description> <impala-shell args...>
  local what="$1"; shift
  if [[ "${DRY_RUN}" == true ]]; then
    log_info "[dry-run] ${what}: $(printf '%q ' "${impala_cmd[@]}" "$@")"
    return 0
  fi
  log_info "impala: ${what}"
  sa_retry 3 20 "${impala_cmd[@]}" "$@"
}

build_statements() {
  # statements for the selected entries of the table list, one per line
  local table action
  while read -r table action _; do
    [[ -z "${table}" || "${table}" == \#* ]] && continue
    action="${action:-refresh}"
    [[ "${action}" == \#* ]] && action=refresh
    [[ "${table}" =~ ^[a-z_]+\.[a-z0-9_]+$ ]] || die "invalid table '${table}' in ${LIST_FILE}" 2
    case "${action}" in
      invalidate) echo "INVALIDATE METADATA ${table};" ;;
      refresh)    [[ "${INVALIDATE_ONLY}" == true ]] || echo "REFRESH ${table};" ;;
      compute_stats|compute_incremental_stats) ;;              # handled by --compute-stats
      *) die "unknown action '${action}' for ${table} in ${LIST_FILE}" 2 ;;
    esac
  done < "${LIST_FILE}"
}

if [[ "${DRY_RUN}" != true ]]; then
  sa_require_cmd impala-shell
  sa_ensure_kerberos
fi
sa_init_log_file "impala_refresh_$(sa_compact_date "${RUN_DATE}")"

script_file="$(mktemp /tmp/sa_impala_refresh.XXXXXX.sql)"
trap 'rm -f "${script_file}"' EXIT

if [[ -n "${TABLES}" ]]; then
  [[ "${TABLES}" =~ ^[a-z_]+\.[a-z0-9_]+(,[a-z_]+\.[a-z0-9_]+)*$ ]] || die "invalid --tables '${TABLES}'" 2
  IFS=',' read -r -a table_list <<< "${TABLES}"
  for table in "${table_list[@]}"; do
    echo "REFRESH ${table};" >> "${script_file}"
  done
else
  build_statements > "${script_file}"
fi

count=$(grep -c ';' "${script_file}" || true)
if [[ "${count}" -gt 0 ]]; then
  run_impala "${count} refresh/invalidate statement(s)" -f "${script_file}"
fi

if [[ -z "${TABLES}" && "${INVALIDATE_ONLY}" != true ]]; then
  run_impala "invalidate_refresh_impala.sql for ${RUN_DATE}" \
    --var="run_dt=${RUN_DATE}" -f "${SA_SQL_ROOT}/maintenance/invalidate_refresh_impala.sql"
fi

if [[ "${COMPUTE_STATS}" == true ]]; then
  run_impala "compute_stats_impala.sql" -f "${SA_SQL_ROOT}/maintenance/compute_stats_impala.sql"
fi
log_info "Impala metadata up to date for ${RUN_DATE}"
