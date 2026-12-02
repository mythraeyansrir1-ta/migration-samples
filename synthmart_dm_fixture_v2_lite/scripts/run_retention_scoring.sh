#!/usr/bin/env bash
# Manual scoring rerun (6-9 h); prints only unless DRY_RUN=0
set -euo pipefail
cd "$(dirname "$0")/.." && (cd src && zip -qr ../retention.zip .)
CMD="spark-submit --master yarn --deploy-mode cluster --py-files retention.zip src/synthmart/retention_model/model_scoring_rfc_shap.py"
if [ "${DRY_RUN:-1}" = "0" ]; then $CMD; else echo "DRY_RUN: $CMD"; fi
