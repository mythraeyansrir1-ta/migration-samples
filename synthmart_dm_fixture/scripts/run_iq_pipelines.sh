#!/usr/bin/env bash
# Nightly IQ load: every SQL Server extract in dependency order (iq_pipelines/run_all_iq.py).
#
# syntax:
#   scripts/run_job.sh synthmart.iq_pipelines.run_all_iq --env <dev|prod> [--continue-on-error]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_NAME="${SQL_ENVIRONMENT:-dev}"

# DRY_RUN is passed through to run_job.sh (default 1 = print only)
export DRY_RUN="${DRY_RUN:-1}"
"${HERE}/run_job.sh" synthmart.iq_pipelines.run_all_iq --env "${ENV_NAME}" "$@"
