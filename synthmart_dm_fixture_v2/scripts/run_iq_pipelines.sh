#!/usr/bin/env bash
# Nightly IQ load. syntax: scripts/run_job.sh synthmart.iq_pipelines.run_all_iq --env <dev|prod>
set -euo pipefail
export DRY_RUN="${DRY_RUN:-1}"
"$(dirname "${BASH_SOURCE[0]}")/run_job.sh" synthmart.iq_pipelines.run_all_iq --env "${SQL_ENVIRONMENT:-dev}" "$@"
