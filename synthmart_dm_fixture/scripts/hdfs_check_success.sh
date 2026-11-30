#!/usr/bin/env bash
# Check that a parquet output folder has its _SUCCESS marker (written by the Spark jobs).
#
# syntax:
#   hdfs dfs -test -e <path>/_SUCCESS     # exit 0 if it exists
#   hdfs dfs -ls <path>
#
# usage:
#   scripts/hdfs_check_success.sh /tables/SYNTH_MART/NBS/FD_NBS_2025-07-27/202507.parquet
set -euo pipefail

DRY_RUN="${DRY_RUN:-1}"
TARGET="${1:?usage: $0 <hdfs folder>}"

if [[ "${DRY_RUN}" != "0" ]]; then
    echo "DRY_RUN: hdfs dfs -test -e ${TARGET}/_SUCCESS && hdfs dfs -ls ${TARGET}"
    exit 0
fi

if hdfs dfs -test -e "${TARGET}/_SUCCESS"; then
    hdfs dfs -ls "${TARGET}"
    echo "OK: ${TARGET}"
else
    echo "MISSING _SUCCESS under ${TARGET}" >&2
    exit 2
fi
