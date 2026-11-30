import json
import subprocess

import pytest

pytest.importorskip("pyspark")  # alerting -> job_tracker -> pyspark types

from synthmart.monitoring import alerting


def test_password_placeholder():
    assert alerting.SMTP_PASSWORD.startswith("CHANGE_ME")
    assert alerting.SMTP_HOST.endswith(".invalid")
    assert alerting.ALERT_TO.endswith(".invalid")


def test_load_alerts_missing_file(tmp_path):
    assert alerting.load_alerts(str(tmp_path / "nope.json")) == []


def test_load_alerts(tmp_path):
    p = tmp_path / "alerts.json"
    p.write_text(json.dumps([{"job_nm": "run_rm_book", "msg": "boom", "ts": "2025-07-27 06:00:00"}]))
    assert alerting.load_alerts(str(p))[0]["job_nm"] == "run_rm_book"


def test_format_alerts():
    txt = alerting.format_alerts([{"ts": "t1", "job_nm": "a", "msg": "m1"}, {"job_nm": "b"}])
    assert txt.splitlines() == ["t1  a  m1", "None  b  None"]


def test_send_dry_run(monkeypatch, capsys, dry_run):
    def _boom(*a, **k):
        raise AssertionError("mailx must not run")

    monkeypatch.setattr(subprocess, "Popen", _boom)
    assert alerting.send("[synthmart] 1 failed job(s)", "body text") == 0
    out = capsys.readouterr().out
    assert "DRY_RUN: mailx -s" in out
    assert "body text" in out


def test_send_real_path_stubbed(monkeypatch):
    sent = {}

    class _P(object):
        returncode = 0

        def __init__(self, cmd, stdin=None):
            sent["cmd"] = cmd

        def communicate(self, data):
            sent["body"] = data

    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setattr(alerting.subprocess, "Popen", _P)
    assert alerting.send("subj", "hello", to="x@synthcorp.invalid") == 0
    assert sent["cmd"][0] == "mailx"
    assert sent["body"] == b"hello"


def test_alert_round_trip(tmp_path):
    # job_tracker.AlertQueue writes the file, alerting.load_alerts reads it back
    from synthmart.monitoring.job_tracker import AlertQueue
    path = str(tmp_path / "pending.json")
    q = AlertQueue(path=path)
    q.push("run_psi_csi", "no rows for 202507")
    q.persist()
    alerts = alerting.load_alerts(path)
    assert alerts[0]["msg"] == "no rows for 202507"
    assert "run_psi_csi" in alerting.format_alerts(alerts)
