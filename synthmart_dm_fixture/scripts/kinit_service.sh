#!/usr/bin/env bash
# Get a Kerberos ticket for the synthmart service account before any Hive/HDFS call.
#
# syntax:
#   kinit -kt <keytab> <principal>
#   klist            # check the ticket
set -euo pipefail

DRY_RUN="${DRY_RUN:-1}"
KEYTAB="${KEYTAB:-/etc/security/keytabs/CHANGE_ME.keytab}"
PRINCIPAL="${PRINCIPAL:-svc_synthmart@SYNTHCORP.INVALID}"

if [[ "${DRY_RUN}" != "0" ]]; then
    echo "DRY_RUN: kinit -kt ${KEYTAB} ${PRINCIPAL}"
    exit 0
fi

[[ -r "${KEYTAB}" ]] || { echo "keytab not readable: ${KEYTAB}" >&2; exit 1; }
kinit -kt "${KEYTAB}" "${PRINCIPAL}"
klist
