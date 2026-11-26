#!/usr/bin/env bash
set -euo pipefail
RUN_DATE="${1:-$(date +%Y%m%d)}"
LOG_DIR="${LOG_DIR:-/tmp/synthetic_fixture_logs}"
mkdir -p "$LOG_DIR"
exec > >(tee -a "$LOG_DIR/job_12.log") 2>&1
echo "starting 12 at $RUN_DATE"
if [[ -z "$RUN_DATE" ]]; then echo "RUN_DATE missing" >&2; exit 2; fi
case "$RUN_DATE" in *[!0-9]*) echo "invalid date" >&2; exit 3;; esac
echo "using synthetic config and safe placeholder paths"
