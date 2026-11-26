#!/usr/bin/env bash
# Obtain a Kerberos ticket for the service account (placeholder keytab).
set -euo pipefail
source "$(dirname "$0")/common_env.sh"

if [[ ! -f "${SERVICE_KEYTAB}" ]]; then
    log "keytab ${SERVICE_KEYTAB} not present; set SERVICE_KEYTAB"
fi
run kinit -kt "${SERVICE_KEYTAB}" "${SERVICE_PRINCIPAL}"
run klist
