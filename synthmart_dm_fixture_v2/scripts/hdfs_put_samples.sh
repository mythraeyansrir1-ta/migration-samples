#!/usr/bin/env bash
# Upload data/samples/*.csv to the SYNTH_RAW landing folders (dev only).
# syntax: hdfs dfs -put -f <file> /data/landing/synth_raw/<table>/load_date=<date>/
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN="${DRY_RUN:-1}"
shopt -s nullglob
for f in "${ROOT}"/data/samples/*.csv; do
    dest="/data/landing/synth_raw/$(basename "${f}" .csv)/load_date=${1:-2025-07-27}"
    if [[ "${DRY_RUN}" != "0" ]]; then echo "DRY_RUN: hdfs dfs -put -f ${f} ${dest}/"; continue; fi
    hdfs dfs -mkdir -p "${dest}" && hdfs dfs -put -f "${f}" "${dest}/"
done
