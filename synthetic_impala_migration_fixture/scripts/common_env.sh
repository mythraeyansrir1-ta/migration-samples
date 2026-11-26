#!/usr/bin/env bash
# Shared environment for synthmart operational scripts. Source, do not execute.
# Every cluster-touching command goes through `run`, which only echoes unless
# DRY_RUN=0 is exported explicitly.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONFIG_DIR="${REPO_ROOT}/config"
SQL_DIR="${REPO_ROOT}/sql"
SRC_DIR="${REPO_ROOT}/src"

DRY_RUN="${DRY_RUN:-1}"
SYNTH_ENV="${SYNTH_ENV:-dev}"
RUN_DATE="${RUN_DATE:-$(date -d yesterday +%F 2>/dev/null || echo 2024-03-31)}"

SPARK_SUBMIT_BIN="${SPARK_SUBMIT_BIN:-spark2-submit}"
IMPALA_HOST="${IMPALA_HOST:-impala-coordinator.example.invalid:21000}"
BEELINE_JDBC_URL="${BEELINE_JDBC_URL:-jdbc:hive2://hiveserver.example.invalid:10000/default;ssl=true;principal=hive/_HOST@EXAMPLE.INVALID}"
SERVICE_PRINCIPAL="${SERVICE_PRINCIPAL:-svc_synthmart@EXAMPLE.INVALID}"
SERVICE_KEYTAB="${SERVICE_KEYTAB:-/etc/security/keytabs/CHANGE_ME.keytab}"
HDFS_APP_ROOT="${HDFS_APP_ROOT:-/user/analytics/apps/synthmart}"
PY_FILES_ZIP="${PY_FILES_ZIP:-${REPO_ROOT}/dist/synthmart.zip}"

log() {
    echo "[$(date '+%F %T')] [$(basename "$0")] $*" >&2
}

run() {
    if [[ "${DRY_RUN}" == "0" ]]; then
        log "exec: $*"
        "$@"
    else
        echo "DRY_RUN: $*"
    fi
}

require_date() {
    if [[ ! "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
        log "invalid date: $1"
        exit 2
    fi
}
