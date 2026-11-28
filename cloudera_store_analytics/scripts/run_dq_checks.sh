#!/usr/bin/env bash
# =======================================================================================
# run_dq_checks.sh - data quality, reconciliation, SLA and audit checks for a business date
#
# Usage: run_dq_checks.sh [run_date] [--steps LIST] [--pipeline NAME] [--blocking|--report-only]
#                         [--dry-run]
#
#   --steps       dq_checks, reconciliation, sla, schema_drift, partition_health, freshness,
#                 model_drift, job_metrics, audit_report or "all" (default all)
#   --pipeline    restrict dq_checks to the rules of one pipeline (config/dq_rules.yaml)
#   --blocking    exit 1 when a CRITICAL check failed (default in prod; the master workflow
#                 then kills the run before reports go out)
#   --report-only never fail; failures are e-mailed/paged by the DQ job
#
# Last action of dags/workflows/wf_daily_master.xml (shell action, capture-output): prints
# dq_status=PASS|FAIL so the workflow decision can route to the kill node or the end.
#
# Exit codes: 0 ok, 1 blocking DQ failure, 2 usage, 4 kerberos
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

RUN_DATE=""
STEPS="all"
PIPELINE=""
MODE=""
FLAGS=()

usage() {
  sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//'
}

if [[ $# -gt 0 && "$1" != --* && "$1" != -h ]]; then
  RUN_DATE="$1"; shift
fi
while [[ $# -gt 0 ]]; do
  case "$1" in
    --steps)       STEPS="$2"; shift 2 ;;
    --pipeline)    PIPELINE="$2"; shift 2 ;;
    --blocking)    MODE=blocking; shift ;;
    --report-only) MODE=report; shift ;;
    --dry-run)     FLAGS+=(--dry-run); shift ;;
    -h|--help)     usage; exit 0 ;;
    *)             usage >&2; exit 2 ;;
  esac
done

if [[ -z "${MODE}" ]]; then
  MODE=report
  [[ "${SA_ENV}" == prod ]] && MODE=blocking
fi
[[ "${STEPS}" =~ ^[a-z_,-]+$ ]] || die "invalid --steps '${STEPS}'" 2
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"

sa_init_log_file "dq_$(sa_compact_date "${RUN_DATE}")"
sa_ensure_kerberos

runner_args=(--env "${SA_ENV}" --run-date "${RUN_DATE}" --step "${STEPS}" --no-fail-fast)
[[ -n "${PIPELINE}" ]] && runner_args+=(--pipeline "${PIPELINE}")
[[ "${MODE}" == report ]] && runner_args+=(--report-only)
runner_args+=(${FLAGS[@]+"${FLAGS[@]}"})

log_info "DQ checks ${STEPS} for ${RUN_DATE} (${MODE})"
set +e
bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_dq --job-name dq_checks -- "${runner_args[@]}"
rc=$?
set -e

# key=value for the Oozie <capture-output/> of the calling shell action
if [[ ${rc} -eq 0 ]]; then
  echo "dq_status=PASS"
else
  echo "dq_status=FAIL"
fi
echo "dq_run_date=${RUN_DATE}"

if [[ ${rc} -ne 0 && "${MODE}" == blocking ]]; then
  log_error "blocking DQ failure for ${RUN_DATE} (rc=${rc}); see synth_audit.v_dq_failures_recent"
  exit 1
fi
[[ ${rc} -eq 0 ]] || log_warn "DQ reported failures for ${RUN_DATE} (rc=${rc}); not blocking (${MODE})"
exit 0
