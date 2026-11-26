import json

import pytest

from synthmart.monitoring import alerting


def test_build_alert_and_body():
    alert = alerting.build_alert("Core build late", "WARNING", {"run_core_build": 42}, "2024-03-31")
    assert alert["title"] == "[WARNING] Core build late"
    body = alerting.email_body(alert)
    assert "Run date: 2024-03-31" in body and "- run_core_build: 42" in body


def test_unknown_severity():
    with pytest.raises(ValueError):
        alerting.build_alert("x", "PANIC", {}, "2024-03-31")


def test_severity_for():
    assert alerting.severity_for(["a"], {}) == "CRITICAL"
    assert alerting.severity_for([], {"t": 1}) == "WARNING"
    assert alerting.severity_for([], {}) == "INFO"


def test_send_dry_run_returns_payload():
    alert = alerting.build_alert("x", "INFO", "all good", "2024-03-31")
    assert json.loads(alerting.send(alert))["details"] == "all good"
    assert alerting.WEBHOOK_URL.startswith("https://alerts.example.invalid/")
