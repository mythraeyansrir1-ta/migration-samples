"""Kerberos helpers. Builds kinit commands; never runs them unless asked."""

import subprocess

from synthmart.common.secrets import get_secret

DEFAULT_PRINCIPAL = "svc_synthmart@EXAMPLE.INVALID"
DEFAULT_KEYTAB = "/etc/security/keytabs/CHANGE_ME.keytab"


def kinit_cmd(principal=None, keytab=None):
    principal = principal or get_secret("SYNTH_KRB_PRINCIPAL", DEFAULT_PRINCIPAL)
    keytab = keytab or get_secret("SYNTH_KRB_KEYTAB", DEFAULT_KEYTAB)
    return ["kinit", "-kt", keytab, principal]


def kinit(principal=None, keytab=None, dry_run=True):
    cmd = kinit_cmd(principal, keytab)
    if dry_run:
        return " ".join(cmd)
    return subprocess.check_call(cmd)
