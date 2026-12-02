#!/usr/bin/env bash
# Kerberos ticket for the service account before any Hive/HDFS call.
# syntax: kinit -kt <keytab> <principal>
set -euo pipefail
DRY_RUN="${DRY_RUN:-1}"
KEYTAB="${KEYTAB:-/etc/security/keytabs/CHANGE_ME.keytab}"
P="${PRINCIPAL:-svc_synthmart@SYNTHCORP.INVALID}"
if [[ "${DRY_RUN}" != "0" ]]; then echo "DRY_RUN: kinit -kt ${KEYTAB} ${P}"; exit 0; fi
kinit -kt "${KEYTAB}" "${P}" && klist
