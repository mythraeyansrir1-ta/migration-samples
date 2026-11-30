#!/usr/bin/env bash
# Run a Hive DDL/DML file through beeline.
#
# syntax:
#   beeline -u "jdbc:hive2://<host>:10000/default;principal=hive/_HOST@<REALM>" -f <file.hql> -hivevar env=<env>
#
# usage:
#   scripts/beeline_run_ddl.sh sql/ddl/05_create_synth_mart.hql
#   scripts/beeline_run_ddl.sh sql/dml/insert_overwrite_core_monthly.hql period=202507 period_start=2025-07-01 period_next=2025-08-01
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
ENV_NAME="${SQL_ENVIRONMENT:-dev}"
JDBC_URL="jdbc:hive2://hive-dev.synthcorp.invalid:10000/default;principal=hive/_HOST@SYNTHCORP.INVALID"

HQL="${1:-sql/ddl/05_create_synth_mart.hql}"; shift || true
[[ -f "${REPO_ROOT}/${HQL}" ]] || { echo "no such file: ${HQL}" >&2; exit 1; }

HIVEVARS=(-hivevar "env=${ENV_NAME}")
for kv in "$@"; do
    HIVEVARS+=(-hivevar "${kv}")
done

if [[ "${DRY_RUN}" != "0" ]]; then
    echo "DRY_RUN: beeline -u \"${JDBC_URL}\" -f ${REPO_ROOT}/${HQL} ${HIVEVARS[*]}"
else
    beeline -u "${JDBC_URL}" -f "${REPO_ROOT}/${HQL}" "${HIVEVARS[@]}"
fi
