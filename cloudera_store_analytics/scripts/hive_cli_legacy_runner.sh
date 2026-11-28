#!/usr/bin/env bash
# =======================================================================================
# hive_cli_legacy_runner.sh - run a staging HQL file with the old Hive CLI (DR only)
#
# Usage: hive_cli_legacy_runner.sh <sql file> [name=value ...] [--engine mr|spark]
#
#   hive_cli_legacy_runner.sh staging/stg_pos_transactions_load.hql \
#       business_dt=2024-01-15 ingest_dt=2024-01-15 late_window_days=7 \
#       reject_dir=/data/synthmart/reject/pos_transactions/20240115/hive_dr
#
# The Hive CLI talks to the metastore directly and bypasses HiveServer2 / Sentry, which is
# exactly why it is still kept: when HiveServer2 is down during an incident the legacy
# staging files can still be loaded from the edge node.  It is deprecated on CDH 6
# (RDE-1011) and must not be used from Oozie; use beeline_runner.sh everywhere else.
#
# Only files under sql/staging/ are accepted.  Variables are passed both as --hivevar and
# --hiveconf because the 2019 versions of the files referenced ${hiveconf:...}.
#
# Exit codes: 0 ok, 1 Hive failed, 2 usage, 3 hive CLI missing, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

usage() {
  sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//'
}

[[ $# -ge 1 ]] || { usage >&2; exit 2; }
case "$1" in -h|--help) usage; exit 0 ;; esac

SQL_FILE="${1#sql/}"; shift
ENGINE=mr
VARS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --engine) ENGINE="$2"; shift 2 ;;
    *=*)      VARS+=("$1"); shift ;;
    *)        usage >&2; exit 2 ;;
  esac
done

[[ "${SQL_FILE}" == staging/*.hql ]] || die "only sql/staging/*.hql files may run through the Hive CLI" 2
[[ -f "${SA_SQL_ROOT}/${SQL_FILE}" ]] || die "SQL file not found: ${SA_SQL_ROOT}/${SQL_FILE}" 2
[[ "${ENGINE}" == mr || "${ENGINE}" == spark ]] || die "--engine must be mr or spark" 2

if [[ "${SA_ENV}" == prod && -z "${SA_ALLOW_HIVE_CLI:-}" ]]; then
  die "the Hive CLI is for incidents only; export SA_ALLOW_HIVE_CLI=<incident ticket> to proceed" 2
fi

sa_require_cmd hive
sa_init_log_file "hive_cli_$(basename "${SQL_FILE}" .hql)"
sa_ensure_kerberos
log_warn "running ${SQL_FILE} through the deprecated Hive CLI (ticket ${SA_ALLOW_HIVE_CLI:-n/a})"

cmd=(hive -S --hiveconf "hive.execution.engine=${ENGINE}" --hiveconf "mapreduce.job.queuename=root.synthmart.etl"
     --hiveconf "hive.exec.dynamic.partition.mode=nonstrict")
for var in ${VARS[@]+"${VARS[@]}"}; do
  name="${var%%=*}"
  [[ "${name}" =~ ^[a-z_][a-z0-9_]*$ ]] || die "invalid variable '${var}'" 2
  cmd+=(--hivevar "${var}" --hiveconf "${var}")
done
# the legacy returns load streams rows through this script (Hive TRANSFORM)
if [[ "${SQL_FILE}" == staging/stg_returns_load.hql ]]; then
  cmd+=(--hivevar "scripts_dir=file://${SCRIPT_DIR}")
fi
cmd+=(-f "${SA_SQL_ROOT}/${SQL_FILE}")

start_ts=$(date +%s)
set +e
"${cmd[@]}"
rc=$?
set -e
log_info "hive CLI finished ${SQL_FILE} with rc=${rc} after $(( $(date +%s) - start_ts ))s"
exit ${rc}
