#!/usr/bin/env bash
# =======================================================================================
# beeline_runner.sh - run a HiveQL file (or statement) through beeline with retries
#
# Usage: beeline_runner.sh -f <sql file> [name=value ...] [--retries N] [--queue Q] [--dry-run]
#        beeline_runner.sh -e "<statement>" [--retries N]
#
#   <sql file>   path relative to sql/ (marts/mart_customer_360.hql) or an absolute path
#   name=value   passed as --hivevar name=value; raw_db, stage_db, core_db, features_db,
#                mart_db, audit_db, udf_jar and env are added unless given
#
# Examples:
#   beeline_runner.sh -f maintenance/msck_repair_raw.hql ingest_dt=2024-01-15
#   beeline_runner.sh -f staging/stg_fx_rates_backfill.hql start_dt=2024-01-01 end_dt=2024-01-15
#
# Retries only on HiveServer2 connection problems (load balancer failover, ZooKeeper session
# expiry); SemanticException / ParseException fail immediately.  Output goes to the log file
# and stdout (tsv2), so callers can parse query results.
#
# Exit codes: 0 ok, 1 query failed, 2 usage, 3 beeline missing, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

SQL_FILE=""
STATEMENT=""
RETRIES=3
QUEUE="${SA_HIVE_QUEUE:-root.synthmart.etl}"
DRY_RUN=false
HIVEVARS=()

usage() {
  sed -n '3,15p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -f)         SQL_FILE="$2"; shift 2 ;;
    -e)         STATEMENT="$2"; shift 2 ;;
    --retries)  RETRIES="$2"; shift 2 ;;
    --queue)    QUEUE="$2"; shift 2 ;;
    --dry-run)  DRY_RUN=true; shift ;;
    -h|--help)  usage; exit 0 ;;
    *=*)        HIVEVARS+=("$1"); shift ;;
    *)          usage >&2; exit 2 ;;
  esac
done

if [[ -n "${SQL_FILE}" && -n "${STATEMENT}" ]] || [[ -z "${SQL_FILE}" && -z "${STATEMENT}" ]]; then
  die "give exactly one of -f or -e" 2
fi
[[ "${RETRIES}" =~ ^[1-9][0-9]*$ ]] || die "--retries must be a positive number" 2

if [[ -n "${SQL_FILE}" ]]; then
  if [[ "${SQL_FILE}" != /* ]]; then
    SQL_FILE="${SA_SQL_ROOT}/${SQL_FILE#sql/}"
  fi
  [[ -f "${SQL_FILE}" ]] || die "SQL file not found: ${SQL_FILE}" 2
fi

# default hivevars (same names SqlRunner provides to Spark runs)
declare -A given=()
for hv in ${HIVEVARS[@]+"${HIVEVARS[@]}"}; do
  name="${hv%%=*}"
  [[ "${name}" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || die "invalid hivevar name in '${hv}'" 2
  given["${name}"]=1
done
for default in raw_db=synth_raw stage_db=synth_stage core_db=synth_core features_db=synth_features \
               mart_db=synth_mart audit_db=synth_audit env="${SA_ENV}" \
               udf_jar="${HDFS_NS}${APP_HDFS_ROOT}/lib/synth-hive-udfs-1.8.2.jar"; do
  [[ -n "${given[${default%%=*}]:-}" ]] || HIVEVARS+=("${default}")
done

cmd=(beeline -u "${HIVE_JDBC_URL}" --silent=true --showHeader=true --outputformat=tsv2
     --hiveconf "mapreduce.job.queuename=${QUEUE}" --hiveconf "hive.exec.parallel=true")
for hv in "${HIVEVARS[@]}"; do
  cmd+=(--hivevar "${hv}")
done
if [[ -n "${SQL_FILE}" ]]; then
  cmd+=(-f "${SQL_FILE}")
  label="$(basename "${SQL_FILE}")"
else
  cmd+=(-e "${STATEMENT}")
  label="inline statement"
fi

if [[ "${DRY_RUN}" == true ]]; then
  printf '%q ' "${cmd[@]}"; echo
  exit 0
fi

sa_require_cmd beeline
sa_init_log_file "beeline_${label%%.*}"
sa_ensure_kerberos

err_file="$(mktemp /tmp/beeline_err.XXXXXX)"
trap 'rm -f "${err_file}"' EXIT
attempt=1
delay=30
while true; do
  log_info "beeline ${label} (attempt ${attempt}/${RETRIES}) hivevars: ${HIVEVARS[*]}"
  set +e
  "${cmd[@]}" 2> "${err_file}"
  rc=$?
  set -e
  [[ -n "${SA_LOG_FILE:-}" ]] && cat "${err_file}" >> "${SA_LOG_FILE}" 2>/dev/null || true
  if [[ ${rc} -eq 0 ]]; then
    log_info "beeline ${label} succeeded"
    exit 0
  fi
  if grep -qE 'SemanticException|ParseException|AnalysisException|Permission denied' "${err_file}"; then
    tail -n 20 "${err_file}" >&2
    die "beeline ${label} failed with a query error (rc=${rc}); not retrying" 1
  fi
  if [[ ${attempt} -ge ${RETRIES} ]]; then
    tail -n 20 "${err_file}" >&2
    die "beeline ${label} failed after ${attempt} attempt(s) (rc=${rc})" 1
  fi
  log_warn "beeline ${label} failed (rc=${rc}), connection problem assumed; retry in ${delay}s"
  sleep "${delay}"
  attempt=$((attempt + 1))
  delay=$((delay * 2))
done
