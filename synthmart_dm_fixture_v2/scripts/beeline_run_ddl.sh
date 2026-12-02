#!/usr/bin/env bash
# Run a Hive DML/maintenance file (table DDL comes from config/schemas/*.yml via hive_apply).
# syntax: beeline -u "jdbc:hive2://<host>:10000/default;principal=hive/_HOST@<REALM>" -f <file> -hivevar k=v
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
URL="jdbc:hive2://hive-dev.synthcorp.invalid:10000/default;principal=hive/_HOST@SYNTHCORP.INVALID"
F="${1:-sql/udf/create_udfs.hql}"; shift || true
[[ -f "${ROOT}/${F}" ]] || { echo "no such file: ${F}" >&2; exit 1; }
VARS=(-hivevar "env=${SQL_ENVIRONMENT:-dev}")
for kv in "$@"; do VARS+=(-hivevar "${kv}"); done
if [[ "${DRY_RUN}" != "0" ]]; then echo "DRY_RUN: beeline -u \"${URL}\" -f ${ROOT}/${F} ${VARS[*]}"; exit 0; fi
beeline -u "${URL}" -f "${ROOT}/${F}" "${VARS[@]}"
