from synthmart.common import kerberos


def test_default_command_uses_placeholders(monkeypatch):
    monkeypatch.delenv("SYNTH_KRB_PRINCIPAL", raising=False)
    monkeypatch.delenv("SYNTH_KRB_KEYTAB", raising=False)
    cmd = kerberos.kinit_cmd()
    assert cmd == ["kinit", "-kt", kerberos.DEFAULT_KEYTAB, kerberos.DEFAULT_PRINCIPAL]
    assert "CHANGE_ME" in cmd[2]
    assert cmd[3].endswith("@EXAMPLE.INVALID")


def test_explicit_principal_and_keytab_win(monkeypatch):
    monkeypatch.setenv("SYNTH_KRB_PRINCIPAL", "from_env@EXAMPLE.INVALID")
    cmd = kerberos.kinit_cmd("svc_test@EXAMPLE.INVALID", "/tmp/test.keytab")
    assert cmd[-2:] == ["/tmp/test.keytab", "svc_test@EXAMPLE.INVALID"]


def test_kinit_is_dry_run_by_default():
    out = kerberos.kinit("svc_test@EXAMPLE.INVALID", "/tmp/test.keytab")
    assert out == "kinit -kt /tmp/test.keytab svc_test@EXAMPLE.INVALID"
