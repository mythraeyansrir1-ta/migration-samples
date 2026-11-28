#!/usr/bin/env bash
# =======================================================================================
# run_reports.sh - produce the reports of a business date and ship them
#
# Usage: run_reports.sh [run_date] [--steps LIST] [--recipients a@x,b@y] [--no-distribute]
#                       [--no-sftp] [--dry-run]
#
#   --steps          daily_sales, weekly_category, exec_dashboard, tableau_refresh,
#                    finance_margin, inventory_exceptions, promo, customer_insights,
#                    jdbc_publish or "all" (default: everything due for the run date)
#   --recipients     replace the configured distribution lists (re-sends)
#   --no-distribute  build the files only (no e-mail, no SFTP)
#   --no-sftp        e-mail but skip the partner SFTP upload
#
# Shell action of dags/workflows/wf_marts_reporting_daily.xml.  After the reports are
# written to /data/synthmart/exports/<report>/<yyyymmdd>/ the files of the reports with an
# sftp_target in config/reports.yaml are pushed by export_reports_sftp.sh.
#
# Exit codes: 0 ok, 1 a report failed, 2 usage, 4 kerberos, 6 SFTP upload failed
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

RUN_DATE=""
STEPS="all"
SFTP=true
FLAGS=()
# reports with a partner drop (reports.<name>.sftp_target) - exported after a successful run
SFTP_REPORTS="daily_sales weekly_category inventory_exceptions promo"

usage() {
  sed -n '3,16p' "$0" | sed 's/^# \{0,1\}//'
}

if [[ $# -gt 0 && "$1" != --* && "$1" != -h ]]; then
  RUN_DATE="$1"; shift
fi
while [[ $# -gt 0 ]]; do
  case "$1" in
    --steps)         STEPS="$2"; shift 2 ;;
    --recipients)    FLAGS+=(--recipients "$2"); shift 2 ;;
    --no-distribute) FLAGS+=(--no-distribute); SFTP=false; shift ;;
    --no-sftp)       SFTP=false; shift ;;
    --dry-run)       FLAGS+=(--dry-run); SFTP=false; shift ;;
    -h|--help)       usage; exit 0 ;;
    *)               usage >&2; exit 2 ;;
  esac
done

[[ "${STEPS}" =~ ^[a-z_,-]+$ ]] || die "invalid --steps '${STEPS}'" 2
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"
COMPACT="$(sa_compact_date "${RUN_DATE}")"

sa_init_log_file "reports_${COMPACT}"
sa_ensure_kerberos

log_info "reports ${STEPS} for ${RUN_DATE}"
set +e
bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_reports --job-name report_daily_sales -- \
  --env "${SA_ENV}" --run-date "${RUN_DATE}" --step "${STEPS}" ${FLAGS[@]+"${FLAGS[@]}"}
rc=$?
set -e
[[ ${rc} -eq 0 ]] || log_error "run_reports.py exited with ${rc}; exporting what was produced"

if [[ "${SFTP}" == true ]]; then
  exported=0
  for report in ${SFTP_REPORTS}; do
    if [[ "${STEPS}" != all && ",${STEPS}," != *",${report},"* ]]; then
      continue
    fi
    export_dir="/data/synthmart/exports/${report}/${COMPACT}"
    if ! "${HDFS_BIN}" dfs -test -d "${export_dir}" 2>/dev/null; then
      log_info "no export for ${report} on ${RUN_DATE} (not due or failed)"
      continue
    fi
    if ! bash "${SCRIPT_DIR}/export_reports_sftp.sh" --report "${report}" --run-date "${RUN_DATE}"; then
      log_error "SFTP export of ${report} failed"
      [[ ${rc} -eq 0 ]] && rc=6
    else
      exported=$((exported + 1))
    fi
  done
  log_info "SFTP exports done: ${exported}"
fi
exit ${rc}
