#!/usr/bin/env bash
# Kill synthmart YARN applications running longer than MAX_HOURS.
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
MAX_HOURS="${MAX_HOURS:-8}"

if [[ "${DRY_RUN}" != "0" ]]; then
    echo "DRY_RUN: yarn application -list -appStates RUNNING | grep synthmart_"
    exit 0
fi
now_ms=$(( $(date +%s) * 1000 ))
yarn application -list -appStates RUNNING 2>/dev/null | awk '/synthmart_/ {print $1}' | while read -r app; do
    started=$(yarn application -status "${app}" | awk -F' : ' '/Start-Time/ {print $2}')
    age_h=$(( (now_ms - started) / 3600000 ))
    if (( age_h >= MAX_HOURS )); then
        log "killing ${app} after ${age_h}h"
        yarn application -kill "${app}"
    fi
done
