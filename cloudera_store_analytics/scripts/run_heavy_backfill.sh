#!/usr/bin/env bash
# =======================================================================================
# run_heavy_backfill.sh - run (or resume) a heavy backfill from config/heavy_jobs.yaml
#
# Usage: run_heavy_backfill.sh --job NAME --start YYYY-MM-DD --end YYYY-MM-DD [--resume]
#                              [--engine spark|hive] [--max-parallel N] [--plan]
#                              [--max-hours H] [--param k=v ...] [--background]
#        run_heavy_backfill.sh --list
#
#   --job          price_promo_bridge_backfill | price_elasticity_backfill | basket_affinity_history |
#                  customer_ltv_rebuild | web_sessionization_backfill | promo_effectiveness_history
#   --resume       continue at the first unfinished chunk (state in <checkpoint_dir>/_backfill_state)
#   --engine hive  run the Hive alternative of a Spark workload (DR path)
#   --plan         print the chunk plan and the runtime estimate, run nothing
#   --background   detach with nohup; the log file path is printed (edge-node runs over a weekend)
#
# Called by the spark action chain of dags/workflows/wf_heavy_backfill_weekly.xml through
# run_heavy_backfill.py; this wrapper is for operators.  Only one backfill per workload may
# run at a time (flock on /var/tmp/synthmart/locks/heavy_<job>.lock).
#
# Exit codes: 0 all chunks done, 1 a chunk failed (resume later), 2 usage/config,
#             4 kerberos, 75 the workload is already running
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

JOB=""
START=""
END=""
ENGINE=""
BACKGROUND=false
LIST=false
PLAN=false
FLAGS=()

usage() {
  sed -n '3,19p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --job)          JOB="$2"; shift 2 ;;
    --start)        START="$2"; shift 2 ;;
    --end)          END="$2"; shift 2 ;;
    --resume)       FLAGS+=(--resume); shift ;;
    --engine)       ENGINE="$2"; shift 2 ;;
    --max-parallel) FLAGS+=(--max-parallel "$2"); shift 2 ;;
    --max-hours)    FLAGS+=(--param "max_hours=$2"); shift 2 ;;
    --plan)         PLAN=true; shift ;;
    --param)        FLAGS+=(--param "$2"); shift 2 ;;
    --background)   BACKGROUND=true; shift ;;
    --list)         LIST=true; shift ;;
    -h|--help)      usage; exit 0 ;;
    *)              usage >&2; exit 2 ;;
  esac
done

if [[ "${LIST}" == true ]]; then
  sa_python -m store_analytics.jobs.run_heavy_backfill --env "${SA_ENV}" --config-dir "${SA_CONFIG_DIR}" --list
  exit $?
fi
[[ -n "${JOB}" && -n "${START}" && -n "${END}" ]] || { usage >&2; exit 2; }
[[ "${JOB}" =~ ^[a-z_]+$ ]] || die "invalid --job '${JOB}'" 2
START="$(sa_validate_date "${START}")"
END="$(sa_validate_date "${END}")"
[[ "${START}" < "${END}" || "${START}" == "${END}" ]] || die "--start ${START} is after --end ${END}" 2
if [[ -n "${ENGINE}" ]]; then
  [[ "${ENGINE}" == spark || "${ENGINE}" == hive ]] || die "--engine must be spark or hive" 2
  FLAGS+=(--engine "${ENGINE}")
fi
if [[ "${PLAN}" == true ]]; then
  FLAGS+=(--dry-run --param plan_only=true)
fi

runner_args=(--env "${SA_ENV}" --job "${JOB}" --start-date "${START}" --end-date "${END}" --run-date "${END}"
             ${FLAGS[@]+"${FLAGS[@]}"})

if [[ "${BACKGROUND}" == true ]]; then
  mkdir -p "${SA_LOG_DIR}" || die "cannot create ${SA_LOG_DIR}" 2
  log_file="${SA_LOG_DIR}/heavy_${JOB}_$(date -u +%Y%m%dT%H%M%S).log"
  nohup bash "$0" --job "${JOB}" --start "${START}" --end "${END}" ${FLAGS[@]+"${FLAGS[@]}"} \
    > "${log_file}" 2>&1 < /dev/null &
  echo "started ${JOB} in the background (pid $!), log: ${log_file}"
  exit 0
fi

sa_init_log_file "heavy_${JOB}"
sa_lock "heavy_${JOB}"
sa_ensure_kerberos

log_info "heavy backfill ${JOB} ${START}..${END} ${FLAGS[*]:-}"
if [[ "${ENGINE}" == hive ]] || grep -A3 "^  ${JOB}:" "${SA_CONFIG_DIR}/heavy_jobs.yaml" | grep -q "engine: hive"; then
  # beeline chunks: no Spark driver needed, run the runner with the local interpreter
  sa_python -m store_analytics.jobs.run_heavy_backfill --config-dir "${SA_CONFIG_DIR}" "${runner_args[@]}"
else
  bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_heavy_backfill --profile heavy \
    --job-name "heavy_${JOB}" -- "${runner_args[@]}"
fi
