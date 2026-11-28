#!/usr/bin/env bash
# =======================================================================================
# kinit_service_account.sh - obtain / renew the Kerberos ticket of the service account
#
# Usage: kinit_service_account.sh [--principal P] [--keytab FILE] [--min-lifetime MIN]
#                                 [--force] [--quiet] [-h]
#
# Keytab based login only: the keytab is provisioned by the platform team (Puppet) at
# /etc/security/keytabs/svc_synthmart.keytab, mode 0400, owner svc_synthmart.  No password
# is ever typed, stored or passed on the command line.  The ticket cache is per user
# (KRB5CCNAME, default /tmp/krb5cc_<uid>).
#
# A valid ticket with more than --min-lifetime minutes left (default 120) is kept, so the
# script is cheap to call at the start of every wrapper.  Cron on the edge node runs it
# every 4 hours with --force to keep long beeline sessions alive.
#
# Exit codes: 0 ticket valid, 2 usage, 3 missing tools, 4 keytab problem, 5 kinit failed
# =======================================================================================
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env_setup.sh"

PRINCIPAL="${SA_KRB_PRINCIPAL:-svc_synthmart@SYNTHMART.EXAMPLE}"
KEYTAB="${SA_KRB_KEYTAB:-/etc/security/keytabs/svc_synthmart.keytab}"
MIN_LIFETIME_MIN=120
FORCE=false
QUIET=false

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]
  --principal P       Kerberos principal (default ${PRINCIPAL})
  --keytab FILE       keytab file (default ${KEYTAB})
  --min-lifetime MIN  renew when less than MIN minutes are left (default ${MIN_LIFETIME_MIN})
  --force             always run kinit
  --quiet             only log problems
  -h, --help          this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --principal)    PRINCIPAL="$2"; shift 2 ;;
    --keytab)       KEYTAB="$2"; shift 2 ;;
    --min-lifetime) MIN_LIFETIME_MIN="$2"; shift 2 ;;
    --force)        FORCE=true; shift ;;
    --quiet)        QUIET=true; shift ;;
    -h|--help)      usage; exit 0 ;;
    *)              usage >&2; exit 2 ;;
  esac
done

[[ "${MIN_LIFETIME_MIN}" =~ ^[0-9]+$ ]] || die "--min-lifetime must be a number of minutes" 2
sa_require_cmd kinit klist

info() { [[ "${QUIET}" == true ]] || log_info "$@"; }

ticket_minutes_left() {
  # prints the minutes until the TGT of PRINCIPAL expires, or -1 without a usable ticket
  local expiry line
  klist -s 2>/dev/null || { echo -1; return; }
  klist 2>/dev/null | grep -q "Default principal: ${PRINCIPAL}" || { echo -1; return; }
  line="$(klist 2>/dev/null | grep -m1 'krbtgt/' || true)"
  [[ -n "${line}" ]] || { echo -1; return; }
  # "01/15/24 02:00:01  01/16/24 02:00:01  krbtgt/SYNTHMART.EXAMPLE@SYNTHMART.EXAMPLE"
  expiry="$(echo "${line}" | awk '{print $3" "$4}')"
  local expiry_epoch now_epoch
  expiry_epoch="$(date -d "${expiry}" +%s 2>/dev/null || echo 0)"
  now_epoch="$(date +%s)"
  echo $(( (expiry_epoch - now_epoch) / 60 ))
}

check_keytab() {
  [[ -f "${KEYTAB}" ]] || die "keytab ${KEYTAB} not found (ask the platform team to provision it)" 4
  [[ -r "${KEYTAB}" ]] || die "keytab ${KEYTAB} is not readable by $(id -un)" 4
  local mode
  mode="$(stat -c '%a' "${KEYTAB}" 2>/dev/null || echo 400)"
  if [[ "${mode}" != "400" && "${mode}" != "600" ]]; then
    log_warn "keytab ${KEYTAB} has mode ${mode}; expected 400"
  fi
  if command -v klist >/dev/null && ! klist -k "${KEYTAB}" 2>/dev/null | grep -q "${PRINCIPAL%@*}"; then
    die "keytab ${KEYTAB} has no entry for ${PRINCIPAL}" 4
  fi
}

left="$(ticket_minutes_left)"
if [[ "${FORCE}" != true && "${left}" -gt "${MIN_LIFETIME_MIN}" ]]; then
  info "ticket for ${PRINCIPAL} valid for another ${left} minute(s)"
  exit 0
fi

check_keytab
info "obtaining a ticket for ${PRINCIPAL} from ${KEYTAB} (left: ${left} min)"
if ! sa_retry 3 5 kinit -kt "${KEYTAB}" "${PRINCIPAL}"; then
  die "kinit -kt ${KEYTAB} ${PRINCIPAL} failed (KDC reachable? clock skew?)" 5
fi
left="$(ticket_minutes_left)"
[[ "${left}" -gt 0 ]] || die "kinit returned 0 but no ticket is visible in the cache" 5
info "ticket for ${PRINCIPAL} obtained, valid for ${left} minute(s)"
