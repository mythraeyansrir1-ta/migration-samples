#!/usr/bin/env bash
# =======================================================================================
# env_setup.sh - common environment and helpers for the store_analytics shell scripts
#
# Sourced by every scripts/*.sh (edge node checkout /opt/synthmart/store_analytics and the
# Oozie shell actions, where the scripts sit flat in the container working directory):
#
#     source "$(dirname "${BASH_SOURCE[0]}")/env_setup.sh"
#
# Executed directly it offers two small commands used by workflows and operators:
#
#     bash env_setup.sh calendar-flags 2024-01-15   # is_week_end=... (Oozie capture-output)
#     bash env_setup.sh retention-cutoffs 2024-02-04 # hivevars of the retention HQL files
#     bash env_setup.sh print-env                   # resolved settings, for tickets
#
# Exports: SA_HOME SA_ENV SA_CONFIG_DIR SA_SQL_ROOT SA_LOG_DIR APP_HDFS_ROOT HDFS_NS
#          HIVE_JDBC_URL IMPALAD SPARK_SUBMIT PYSPARK_PYTHON PYTHONPATH
# Functions: sa_log/log_info/log_warn/log_error, die, sa_require_cmd, sa_default_run_date,
#            sa_validate_date, sa_compact_date, sa_ensure_kerberos, sa_retry, sa_lock,
#            sa_calendar_flags, sa_retention_cutoffs, sa_python
# Exit codes (direct execution): 0 ok, 2 usage / invalid SA_ENV or date
# =======================================================================================
set -euo pipefail

if [[ -n "${_SA_ENV_SETUP_DONE:-}" ]]; then
  # shellcheck disable=SC2317
  return 0 2>/dev/null || exit 0
fi
_SA_ENV_SETUP_DONE=1

_SA_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SA_SCRIPT_NAME="$(basename "${0:-env_setup.sh}")"

# --- locations ----------------------------------------------------------------------------
if [[ -z "${SA_HOME:-}" ]]; then
  if [[ -d "${_SA_SCRIPT_DIR}/../src/store_analytics" ]]; then
    SA_HOME="$(cd "${_SA_SCRIPT_DIR}/.." && pwd)"           # repository / edge node checkout
  elif [[ -d /opt/synthmart/store_analytics ]]; then
    SA_HOME=/opt/synthmart/store_analytics
  else
    SA_HOME="$(pwd)"                                        # Oozie container working directory
  fi
fi
export SA_HOME
export SA_ENV="${SA_ENV:-dev}"
case "${SA_ENV}" in
  dev|qa|prod) ;;
  *) echo "env_setup.sh: invalid SA_ENV=${SA_ENV} (dev|qa|prod)" >&2; exit 2 ;;
esac

if [[ -z "${SA_CONFIG_DIR:-}" ]]; then
  if [[ -d "${SA_HOME}/config" ]]; then
    SA_CONFIG_DIR="${SA_HOME}/config"
  elif [[ -d "$(pwd)/sa_config" ]]; then
    SA_CONFIG_DIR="$(pwd)/sa_config"                       # <archive>sa_config.zip#sa_config</archive>
  fi
fi
export SA_CONFIG_DIR="${SA_CONFIG_DIR:-${SA_HOME}/config}"
export SA_SQL_ROOT="${SA_SQL_ROOT:-${SA_HOME}/sql}"
export SA_LOG_DIR="${SA_LOG_DIR:-/var/log/synthmart/store_analytics}"
export SA_LOCK_DIR="${SA_LOCK_DIR:-/var/tmp/synthmart/locks}"
export HDFS_NS="${HDFS_NS:-hdfs://nameservice1}"
export APP_HDFS_ROOT="${APP_HDFS_ROOT:-/apps/synthmart}"
export HDFS_BIN="${HDFS_BIN:-hdfs}"

# --- per-environment endpoints (keep in step with config/environments/*.yaml) ------------
case "${SA_ENV}" in
  prod)
    _hs2=hs2-lb.cdh.synthmart.example;      _impalad=impalad-lb.cdh.synthmart.example ;;
  qa)
    _hs2=hs2-lb-qa.cdh.synthmart.example;   _impalad=impalad-lb-qa.cdh.synthmart.example ;;
  dev)
    _hs2=hs2-lb-dev.cdh.synthmart.example;  _impalad=impalad-lb-dev.cdh.synthmart.example ;;
esac
export HIVE_JDBC_URL="${HIVE_JDBC_URL:-jdbc:hive2://${_hs2}:10000/default;principal=hive/_HOST@SYNTHMART.EXAMPLE;ssl=true}"
export IMPALAD="${IMPALAD:-${_impalad}:21000}"
export SPARK_SUBMIT="${SPARK_SUBMIT:-spark2-submit}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-/opt/cloudera/parcels/Anaconda/bin/python}"
if [[ ! -x "${PYSPARK_PYTHON}" ]]; then
  PYSPARK_PYTHON="$(command -v python3 || echo python3)"
fi
# the package itself: repository src/ on the edge node, the shipped zip in Oozie containers
if [[ -d "${SA_HOME}/src/store_analytics" ]]; then
  export PYTHONPATH="${SA_HOME}/src${PYTHONPATH:+:${PYTHONPATH}}"
elif [[ -f "$(pwd)/store_analytics.zip" ]]; then
  export PYTHONPATH="$(pwd)/store_analytics.zip${PYTHONPATH:+:${PYTHONPATH}}"
fi

# --- logging ------------------------------------------------------------------------------
sa_log() {
  local level="$1"; shift
  local line
  line="$(date -u '+%Y-%m-%d %H:%M:%S') ${level} [${SA_SCRIPT_NAME}] [env=${SA_ENV}] $*"
  echo "${line}" >&2
  if [[ -n "${SA_LOG_FILE:-}" ]]; then
    echo "${line}" >> "${SA_LOG_FILE}" 2>/dev/null || true
  fi
}
log_info()  { sa_log INFO "$@"; }
log_warn()  { sa_log WARN "$@"; }
log_error() { sa_log ERROR "$@"; }
die() {
  local message="$1" code="${2:-1}"
  log_error "${message}"
  exit "${code}"
}

sa_init_log_file() {
  # sa_init_log_file <name> : per-run log file when the log directory is writable
  local name="$1"
  if mkdir -p "${SA_LOG_DIR}" 2>/dev/null && [[ -w "${SA_LOG_DIR}" ]]; then
    export SA_LOG_FILE="${SA_LOG_DIR}/${name}_$(date -u +%Y%m%dT%H%M%S)_$$.log"
  fi
}

sa_require_cmd() {
  local cmd
  for cmd in "$@"; do
    command -v "${cmd}" >/dev/null 2>&1 || die "required command not found: ${cmd}" 3
  done
}

# --- dates --------------------------------------------------------------------------------
sa_default_run_date() { date -u -d 'yesterday' +%Y-%m-%d; }

sa_validate_date() {
  # accepts YYYY-MM-DD or YYYYMMDD, prints YYYY-MM-DD
  local value="$1"
  if [[ "${value}" =~ ^[0-9]{8}$ ]]; then
    value="${value:0:4}-${value:4:2}-${value:6:2}"
  fi
  [[ "${value}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "invalid date '${1}' (YYYY-MM-DD or YYYYMMDD)" 2
  date -u -d "${value}" +%Y-%m-%d >/dev/null 2>&1 || die "invalid calendar date '${1}'" 2
  echo "${value}"
}

sa_compact_date() { date -u -d "$1" +%Y%m%d; }

sa_python() { "${PYSPARK_PYTHON}" "$@"; }

sa_calendar_flags() {
  # sa_calendar_flags <YYYY-MM-DD> : key=value lines for an Oozie <capture-output/>
  local run_date
  run_date="$(sa_validate_date "$1")"
  local dow next_month_day
  dow="$(date -u -d "${run_date}" +%u)"                      # 6 = Saturday = fiscal week end
  next_month_day="$(date -u -d "${run_date} +1 day" +%d)"
  echo "run_date=${run_date}"
  echo "run_date_compact=$(sa_compact_date "${run_date}")"
  echo "is_week_end=$([[ "${dow}" == "6" ]] && echo true || echo false)"
  echo "is_month_end=$([[ "${next_month_day}" == "01" ]] && echo true || echo false)"
  echo "is_first_week_of_month=$([[ "$(date -u -d "${run_date}" +%d)" -le 7 ]] && echo true || echo false)"
  echo "week_start_dt=$(date -u -d "${run_date} -$(( $(date -u -d "${run_date}" +%w) )) days" +%Y-%m-%d)"
  # the 4-5-4 calendar lives in the package; fall back to "false" rather than guessing
  sa_python - "${run_date}" <<'PYEOF' || { echo "is_period_end=false"; echo "fiscal_period_id=UNKNOWN"; }
import sys
from store_analytics.common.date_utils import fiscal_period_id, fiscal_period_info, is_fiscal_period_end, parse_date
day = parse_date(sys.argv[1])
period = fiscal_period_info(day)
print("is_period_end=%s" % str(is_fiscal_period_end(day)).lower())
print("fiscal_period_id=%s" % fiscal_period_id(day))
print("period_start_dt=%s" % period.period_start.isoformat())
print("period_end_dt=%s" % period.period_end.isoformat())
PYEOF
}

sa_retention_cutoffs() {
  # sa_retention_cutoffs <YYYY-MM-DD> : hivevars of drop_expired_partitions.hql and
  # audit_retention_purge.hql as key=value lines (from config/base.yaml retention.*)
  local run_date
  run_date="$(sa_validate_date "$1")"
  sa_python - "${run_date}" <<'PYEOF'
import sys
from store_analytics.common.config_loader import load_config
from store_analytics.common.date_utils import parse_date
from store_analytics.jobs.run_maintenance import audit_cutoffs, retention_cutoffs
config = load_config()
day = parse_date(sys.argv[1])
for values in (retention_cutoffs(day, config), audit_cutoffs(day, config)):
    for key, value in values.items():
        print("%s=%s" % (key, value))
PYEOF
}

# --- kerberos -----------------------------------------------------------------------------
sa_ensure_kerberos() {
  if [[ -n "${HADOOP_TOKEN_FILE_LOCATION:-}" ]]; then
    log_info "Oozie delegation tokens present; no kinit needed"
    return 0
  fi
  bash "${_SA_SCRIPT_DIR}/kinit_service_account.sh" --quiet || die "Kerberos login failed" 4
}

# --- retries and locks --------------------------------------------------------------------
sa_retry() {
  # sa_retry <attempts> <delay_seconds> <command...> : exponential back-off
  local attempts="$1" delay="$2"; shift 2
  local n=1 rc=0
  while true; do
    set +e
    "$@"
    rc=$?
    set -e
    [[ ${rc} -eq 0 ]] && return 0
    if [[ ${n} -ge ${attempts} ]]; then
      log_error "command failed after ${n} attempt(s) (rc=${rc}): $*"
      return ${rc}
    fi
    log_warn "attempt ${n}/${attempts} failed (rc=${rc}); retrying in ${delay}s"
    sleep "${delay}"
    n=$((n + 1))
    delay=$((delay * 2))
  done
}

sa_lock() {
  # sa_lock <name> : hold an exclusive flock for the rest of the script (exit 75 if busy)
  local name="$1"
  mkdir -p "${SA_LOCK_DIR}" 2>/dev/null || SA_LOCK_DIR=/tmp
  exec 9>"${SA_LOCK_DIR}/${name}.lock"
  flock -n 9 || die "another ${name} run holds ${SA_LOCK_DIR}/${name}.lock" 75
}

# --- direct execution ---------------------------------------------------------------------
if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  case "${1:-}" in
    calendar-flags)
      sa_calendar_flags "${2:-$(sa_default_run_date)}" ;;
    retention-cutoffs)
      sa_retention_cutoffs "${2:-$(date -u +%Y-%m-%d)}" ;;
    print-env)
      for var in SA_HOME SA_ENV SA_CONFIG_DIR SA_SQL_ROOT SA_LOG_DIR APP_HDFS_ROOT HDFS_NS HIVE_JDBC_URL \
                 IMPALAD SPARK_SUBMIT PYSPARK_PYTHON PYTHONPATH; do
        echo "${var}=${!var:-}"
      done ;;
    *)
      echo "usage: bash env_setup.sh calendar-flags [YYYY-MM-DD] | retention-cutoffs [YYYY-MM-DD] | print-env" >&2
      exit 2 ;;
  esac
fi
