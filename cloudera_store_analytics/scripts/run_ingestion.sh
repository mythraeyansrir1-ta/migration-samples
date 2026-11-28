#!/usr/bin/env bash
# =======================================================================================
# run_ingestion.sh - ingest one feed (or a feed group) for a business date
#
# Usage: run_ingestion.sh <feed|group> [run_date] [--hour HH] [--validate-only]
#                         [--skip-validation] [--param k=v ...] [--dry-run]
#
#   <feed>   pos_transactions | pos_line_items | ecom_orders | clickstream | customer_master |
#            loyalty_events | product_catalog | price_history | inventory_snapshot | shipments |
#            promotions | returns | store_master | fx_rates | crm_customer_full
#   <group>  daily | all | jdbc | hourly
#
# Called by the shell actions of dags/workflows/wf_ingest_daily.xml (one per feed, in a fork)
# and wf_clickstream_hourly.xml (--hour).  File feeds are pre-checked with
# validate_landing_files.py (control file, record count, file names) before Spark starts, so
# a missing drop fails in seconds with a readable message instead of a Spark stack trace.
#
# Exit codes: 0 ok, 1 ingestion failed, 2 usage, 3 missing tools, 4 kerberos,
#             10 landing validation failed (Oozie retries the action after the retry interval)
# =======================================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/env_setup.sh"

FILE_FEEDS="pos_transactions pos_line_items ecom_orders clickstream customer_master loyalty_events product_catalog price_history inventory_snapshot shipments promotions returns"
JDBC_FEEDS="store_master fx_rates crm_customer_full"
FEED_GROUPS="daily all jdbc hourly"

usage() {
  sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//'
}

[[ $# -ge 1 ]] || { usage >&2; exit 2; }
case "$1" in -h|--help) usage; exit 0 ;; esac

FEED="$1"; shift
RUN_DATE=""
if [[ $# -gt 0 && "$1" != --* ]]; then
  RUN_DATE="$1"; shift
fi
HOUR=""
VALIDATE_ONLY=false
SKIP_VALIDATION=false
EXTRA_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --hour)            HOUR="$2"; shift 2 ;;
    --validate-only)   VALIDATE_ONLY=true; shift ;;
    --skip-validation) SKIP_VALIDATION=true; shift ;;
    --param)           EXTRA_ARGS+=(--param "$2"); shift 2 ;;
    --dry-run)         EXTRA_ARGS+=(--dry-run); shift ;;
    *)                 usage >&2; exit 2 ;;
  esac
done

if [[ " ${FILE_FEEDS} ${JDBC_FEEDS} ${FEED_GROUPS} " != *" ${FEED} "* ]]; then
  die "unknown feed or group '${FEED}'" 2
fi
RUN_DATE="$(sa_validate_date "${RUN_DATE:-$(sa_default_run_date)}")"
if [[ -n "${HOUR}" ]]; then
  [[ "${FEED}" == clickstream || "${FEED}" == hourly ]] || die "--hour only applies to clickstream" 2
  [[ "${HOUR}" =~ ^([01][0-9]|2[0-3])$ ]] || die "--hour must be 00-23" 2
fi

sa_init_log_file "ingest_${FEED}_$(sa_compact_date "${RUN_DATE}")${HOUR:+_${HOUR}}"
sa_ensure_kerberos

# --- landing pre-check (file feeds only) --------------------------------------------------
validate_feeds=()
case "${FEED}" in
  daily)  for f in ${FILE_FEEDS}; do [[ "${f}" != clickstream ]] && validate_feeds+=("${f}"); done ;;
  all)    validate_feeds=(${FILE_FEEDS}) ;;
  hourly) validate_feeds=(clickstream) ;;
  jdbc|store_master|fx_rates|crm_customer_full) ;;
  *)      validate_feeds=("${FEED}") ;;
esac

if [[ "${SKIP_VALIDATION}" != true && ${#validate_feeds[@]} -gt 0 ]]; then
  validate_args=(--env "${SA_ENV}" --run-date "${RUN_DATE}")
  [[ -n "${HOUR}" ]] && validate_args+=(--hour "${HOUR}")
  for f in "${validate_feeds[@]}"; do
    log_info "validating landing files of ${f} for ${RUN_DATE}"
    if ! sa_python "${SCRIPT_DIR}/validate_landing_files.py" --feed "${f}" "${validate_args[@]}"; then
      die "landing validation failed for ${f} ${RUN_DATE}${HOUR:+ hour ${HOUR}}" 10
    fi
  done
fi
if [[ "${VALIDATE_ONLY}" == true ]]; then
  log_info "--validate-only: landing files OK, not ingesting"
  exit 0
fi

# --- ingestion -----------------------------------------------------------------------------
job_name="ingest_${FEED}"
case "${FEED}" in
  store_master|fx_rates|crm_customer_full) job_name="extract_${FEED}" ;;
  daily|all|jdbc|hourly) job_name="ingest_pos_transactions" ;;   # largest feed sizes the session
esac

runner_args=(--env "${SA_ENV}" --run-date "${RUN_DATE}" --feed "${FEED}")
[[ -n "${HOUR}" ]] && runner_args+=(--hour "${HOUR}")
case "${FEED}" in daily|all) runner_args+=(--parallelism 4) ;; esac
runner_args+=(${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"})

log_info "ingesting ${FEED} for ${RUN_DATE}${HOUR:+ hour ${HOUR}}"
bash "${SCRIPT_DIR}/spark_submit_wrapper.sh" --runner run_ingestion --job-name "${job_name}" -- "${runner_args[@]}"
