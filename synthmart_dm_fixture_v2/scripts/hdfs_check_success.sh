#!/usr/bin/env bash
# Check a Spark output folder for its _SUCCESS marker.
# syntax: hdfs dfs -test -e <path>/_SUCCESS && hdfs dfs -ls <path>
set -euo pipefail
DRY_RUN="${DRY_RUN:-1}"
T="${1:?usage: $0 <hdfs folder>}"
if [[ "${DRY_RUN}" != "0" ]]; then echo "DRY_RUN: hdfs dfs -test -e ${T}/_SUCCESS && hdfs dfs -ls ${T}"; exit 0; fi
hdfs dfs -test -e "${T}/_SUCCESS" || { echo "MISSING _SUCCESS under ${T}" >&2; exit 2; }
hdfs dfs -ls "${T}"
