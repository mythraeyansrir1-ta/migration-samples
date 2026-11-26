#!/usr/bin/env bash
# Operational helpers for the minimart pipelines.
#   ops_checks.sh landing-check <run_dt>      HDFS _SUCCESS markers for the day's feeds
#   ops_checks.sh refresh                     Impala REFRESH + COMPUTE STATS on the marts
#   ops_checks.sh run-impala <file> <run_dt>  run an Impala SQL file with month_id/run_dt vars
#   ops_checks.sh adhoc <table> <filter>      quick beeline query for the support rota
# DRY_RUN=1 (default) prints commands instead of running them.
set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
IMPALA_HOST="${IMPALA_HOST:-impala-lb.example.invalid:21000}"
BEELINE_URL="${BEELINE_URL:-jdbc:hive2://hs2.example.invalid:10000/default}"
FEEDS="acct_master cust_profile txn_events contact_events loan_app"
MARTS="synth_mart.m_daily_channel_kpi synth_mart.m_risk_bands synth_mart.m_monthly_product synth_mart.m_app_funnel"

run() {
    if [[ "${DRY_RUN}" == "1" ]]; then echo "[dry-run] $*"; else "$@"; fi
}

landing_check() {
    local run_dt="$1" missing=0
    for feed in ${FEEDS}; do
        local dir="/data/landing/${feed}/load_dt=${run_dt}"
        if [[ "${DRY_RUN}" == "1" ]]; then
            echo "[dry-run] hdfs dfs -test -e ${dir}/_SUCCESS"
        elif ! hdfs dfs -test -e "${dir}/_SUCCESS"; then
            echo "missing ${dir}/_SUCCESS"; missing=$((missing + 1))
        fi
    done
    echo "missing_feeds=${missing}"
    [[ ${missing} -eq 0 ]]
}

refresh_marts() {
    run kinit -kt "${MINI_KEYTAB:-svc.keytab}" "${MINI_PRINCIPAL:-svc_minimart@EXAMPLE.INVALID}"
    for t in ${MARTS}; do
        run impala-shell -i "${IMPALA_HOST}" -k --ssl -q "REFRESH ${t}; COMPUTE INCREMENTAL STATS ${t};"
    done
}

run_impala_file() {
    local file="$1" run_dt="$2"
    run impala-shell -i "${IMPALA_HOST}" -k --ssl \
        --var=run_dt="${run_dt}" --var=month_id="${run_dt:0:7}" -f "${REPO_ROOT}/${file}"
}

adhoc() {
    local table="$1" filter="$2"
    run beeline -u "${BEELINE_URL}" -n svc_mini_support -p CHANGE_ME_support_pw \
        --outputformat=csv2 -e "SELECT * FROM ${table} WHERE ${filter} LIMIT 500"
}

case "${1:-}" in
    landing-check) landing_check "${2:?run_dt}" ;;
    refresh)       refresh_marts ;;
    run-impala)    run_impala_file "${2:?sql file}" "${3:?run_dt}" ;;
    adhoc)         adhoc "${2:?table}" "${3:?filter}" ;;
    *) echo "usage: $0 landing-check|refresh|run-impala|adhoc ..."
       echo "note: jobs themselves are launched with scripts/spark_submit_job.sh (spark-submit is not called here)"
       exit 2 ;;
esac
