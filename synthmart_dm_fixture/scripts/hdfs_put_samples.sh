#!/usr/bin/env bash
# Upload the sample landing CSVs to the SYNTH_RAW landing folders (dev only).
#
# syntax:
#   hdfs dfs -mkdir -p /data/landing/synth_raw/<table>/load_date=<yyyy-mm-dd>
#   hdfs dfs -put -f data/samples/<table>.csv /data/landing/synth_raw/<table>/load_date=<yyyy-mm-dd>/
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
LOAD_DATE="${1:-2025-07-27}"
LANDING="/data/landing/synth_raw"

shopt -s nullglob
files=("${REPO_ROOT}"/data/samples/*.csv)
if [[ ${#files[@]} -eq 0 ]]; then
    echo "no sample files under ${REPO_ROOT}/data/samples" >&2
    exit 0
fi

for f in "${files[@]}"; do
    tbl="$(basename "${f}" .csv)"
    dest="${LANDING}/${tbl}/load_date=${LOAD_DATE}"
    if [[ "${DRY_RUN}" != "0" ]]; then
        echo "DRY_RUN: hdfs dfs -mkdir -p ${dest} && hdfs dfs -put -f ${f} ${dest}/"
    else
        hdfs dfs -mkdir -p "${dest}"
        hdfs dfs -put -f "${f}" "${dest}/"
    fi
done
