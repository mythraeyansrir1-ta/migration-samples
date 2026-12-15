#!/usr/bin/env bash
# Environment for the synthmart wrappers. Source it, don't execute it:
#   source config/env.sh
# Everything here is a placeholder for the synthetic fixture.

_CFG_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export SYNTHMART_HOME="${SYNTHMART_HOME:-$(cd "${_CFG_DIR}/.." && pwd)}"

# dev | sit | prod  (read by lakeio.get_config and every job's main)
export SQL_ENVIRONMENT="${SQL_ENVIRONMENT:-dev}"

# 1 = print commands only (default), 0 = really run them
export DRY_RUN="${DRY_RUN:-1}"

# src/ layout: synthmart, sparkprofile, lakeio and hive_apply live under src/
export PYTHONPATH="${SYNTHMART_HOME}/src${PYTHONPATH:+:${PYTHONPATH}}"

# placeholder, set by the edge node profile on the real cluster
export SPARK_HOME="${SPARK_HOME:-/opt/CHANGE_ME/spark}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"

export SYNTH_RUN_DATE="${SYNTH_RUN_DATE:-2025-07-27}"
export HIVE_JDBC_URL="${HIVE_JDBC_URL:-jdbc:hive2://hive-dev.synthcorp.invalid:10000/default;principal=hive/_HOST@SYNTHCORP.INVALID}"
export IMPALA_HOST="${IMPALA_HOST:-impala-dev.synthcorp.invalid}"
