#!/usr/bin/env bash
# Quick lookup helper for support analysts.
# Usage: run_adhoc_impala.sh <customer_id> [mart_table]
set -eo pipefail
source "$(dirname "$0")/common_env.sh"

CUSTOMER=$1
TABLE=${2:-customer_360}
QUERY="SELECT * FROM synth_mart.$TABLE WHERE customer_id = '$CUSTOMER' LIMIT 100"

run impala-shell -i "${IMPALA_HOST}" -k --ssl -B -q "$QUERY"
