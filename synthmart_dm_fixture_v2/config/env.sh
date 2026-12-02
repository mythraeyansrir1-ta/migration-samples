#!/usr/bin/env bash
# Environment for the wrappers; source it:  source config/env.sh
_D="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export SQL_ENVIRONMENT="${SQL_ENVIRONMENT:-dev}"   # dev | sit | prod
export DRY_RUN="${DRY_RUN:-1}"                     # 1 = print only
export PYTHONPATH="${_D}/src${PYTHONPATH:+:${PYTHONPATH}}"
export SPARK_HOME="${SPARK_HOME:-/opt/CHANGE_ME/spark}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export IMPALA_HOST="${IMPALA_HOST:-impala-dev.synthcorp.invalid}"
