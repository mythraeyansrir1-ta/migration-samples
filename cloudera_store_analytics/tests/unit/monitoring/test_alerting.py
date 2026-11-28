"""Tests for store_analytics.monitoring.alerting (SMTP, PagerDuty and webhook are faked)."""
import json

import pytest

from sa_testkit.fakes import FakeRequestsSession, FakeResponse, FakeSmtp
from store_analytics.monitoring import alerting
from store_analytics.monitoring.alerting import AlertManager

PD_URL = "https://events.pagerduty.example/v2/enqueue"
HOOK_URL = "https://chat-hooks.synthmart.example/hooks/retail-data-dev"


@pytest.fixture(autouse=True)
def _reset_throttle():
    alerting.reset_throttle()
    yield
    alerting.reset_throttle()


@pytest.fixture
def enabled_config(job_config):
    return job_config.with_overrides({
        "alerting.enabled": True, "alerting.throttle_minutes": 30,
        "alerting.default_recipients": ["retail-data-eng@synthmart.example"],
        "alerting.critical_recipients": ["retail-data-oncall@synthmart.example"],
    })


@pytest.fixture
def smtp(monkeypatch):
    return FakeSmtp.install(monkeypatch)


@pytest.fixture
def http(monkeypatch):
    session = FakeRequestsSession()
    session.add_response("POST", PD_URL, status_code=202, json_data={"status": "success"})
    session.add_response("POST", HOOK_URL, status_code=200, text="ok")
    return session.install(monkeypatch)


@pytest.fixture(autouse=True)
def _routing_key(monkeypatch):
    monkeypatch.setenv("SA_SECRET_PAGERDUTY_ROUTING_KEY", "rk-test-routing-key-0001")


def test_send_email_builds_html_and_text_parts(enabled_config, smtp):
    manager = AlertManager(enabled_config)
    assert manager.send_email("Daily sales ready", "<p>Net sales <b>up</b> 3.1%</p>", ["ava.testerson@example.com"])
    sent = smtp.outbox[-1]
    assert sent.to_addrs == ["ava.testerson@example.com"]
    assert sent.subject.startswith("[store-analytics dev]") and "Daily sales ready" in sent.subject
    assert "Net sales up 3.1%" in sent.body
    assert sent.host == "smtp-relay.synthmart.example"
    assert manager.sent[-1]["channel"] == "email"


def test_send_email_defaults_to_configured_recipients_and_attaches_files(enabled_config, smtp, tmp_path):
    csv_file = tmp_path / "daily_sales_20240115.csv"
    csv_file.write_text("store_id,net_amt\nS0101,1520.10\n")
    manager = AlertManager(enabled_config)
    attachments = [str(csv_file), ("summary.json", json.dumps({"stores": 4})), {"filename": "x.txt", "content": "x"}]
    assert manager.send_email("Report", "<p>see attached</p>", attachments=attachments)
    message = smtp.outbox[-1].message
    names = sorted(part.get_filename() for part in message.walk() if part.get_filename())
    assert names == ["daily_sales_20240115.csv", "summary.json", "x.txt"]
    assert smtp.outbox[-1].to_addrs == ["retail-data-eng@synthmart.example"]


def test_oversized_attachment_is_skipped(enabled_config, smtp):
    manager = AlertManager(enabled_config.with_overrides({"alerting.max_attachment_mb": 0.0001}))
    assert manager.send_email("Big", "<p>x</p>", attachments=[("big.csv", "a" * 1000)])
    assert not [p for p in smtp.outbox[-1].message.walk() if p.get_filename()]


def test_disabled_alerting_sends_nothing(job_config, smtp, http):
    manager = AlertManager(job_config)
    assert manager.send_email("x", "<p>x</p>") is False
    assert manager.send_pagerduty("x", "critical") is False
    assert manager.send_webhook("x") is False
    assert manager.notify("CRITICAL", "x", "<p>x</p>") is False
    assert smtp.outbox == [] and http.calls == []


def test_dry_run_logs_but_reports_success(enabled_config, smtp, http):
    manager = AlertManager(enabled_config, dry_run=True)
    assert manager.send_email("x", "<p>x</p>")
    assert manager.send_pagerduty("summary", "critical")
    assert manager.send_webhook("hello")
    assert smtp.outbox == [] and http.calls == []
    assert [s["channel"] for s in manager.sent] == ["email", "pagerduty", "webhook"]


def test_smtp_failure_returns_false(enabled_config, monkeypatch):
    FakeSmtp.install(monkeypatch, fail_send=True)
    assert AlertManager(enabled_config).send_email("x", "<p>x</p>") is False


def test_pagerduty_event_payload(enabled_config, http):
    manager = AlertManager(enabled_config)
    assert manager.send_pagerduty("DQ blocking failures 2024-01-15", "CRIT", {"rules": 2})
    call = http.last_call
    payload = json.loads(call.kwargs["data"])
    assert payload["routing_key"] == "rk-test-routing-key-0001"
    assert payload["event_action"] == "trigger"
    assert payload["payload"]["severity"] == "critical"
    assert payload["payload"]["custom_details"] == {"rules": 2}
    assert payload["dedup_key"].startswith("sa-dev-")


def test_pagerduty_rejection_returns_false(enabled_config, monkeypatch):
    session = FakeRequestsSession()
    session.add_response("POST", PD_URL, response=FakeResponse(400, text="invalid routing key"))
    session.install(monkeypatch)
    assert AlertManager(enabled_config).send_pagerduty("x", "critical") is False


def test_webhook_truncates_long_text(enabled_config, http):
    assert AlertManager(enabled_config).send_webhook("line\n" * 2000)
    text = http.last_call.kwargs["json"]["text"]
    assert len(text) <= alerting.MAX_WEBHOOK_CHARS and text.endswith("(truncated)")


def test_notify_routes_by_severity(enabled_config, smtp, http):
    manager = AlertManager(enabled_config)
    assert manager.notify("CRITICAL", "fact_sales_line blocked", "<p>details</p>")
    critical_mail = smtp.outbox[-1]
    assert set(critical_mail.to_addrs) == {"retail-data-oncall@synthmart.example", "retail-data-eng@synthmart.example"}
    assert "CRITICAL:" in critical_mail.subject
    assert [c.url for c in http.calls] == [PD_URL]

    assert manager.notify("warning", "stockout share high", "<p>x</p>")
    assert smtp.outbox[-1].to_addrs == ["retail-data-eng@synthmart.example"]
    assert len(http.calls) == 1

    assert manager.notify("INFO", "runtime regressions", "<p>build_fact_sales slow</p>")
    assert http.calls[-1].url == HOOK_URL
    assert "build_fact_sales slow" in http.calls[-1].kwargs["json"]["text"]


def test_notify_throttles_identical_alerts(enabled_config, smtp):
    manager = AlertManager(enabled_config)
    assert manager.notify("WARN", "DQ warnings 2024-01-15", "<p>a</p>")
    assert manager.notify("WARN", "DQ  warnings 2024-01-15", "<p>b</p>") is False
    assert manager.notify("WARN", "DQ warnings 2024-01-16", "<p>c</p>")
    assert len(smtp.outbox) == 2


def test_severity_helpers():
    assert alerting.normalize_severity("warning") == "WARN"
    assert alerting.normalize_severity("fatal") == "CRITICAL"
    assert alerting.normalize_severity("info") == "INFO"
    assert alerting.normalize_severity("odd") == "WARN"
    assert alerting.pagerduty_severity("WARN") == "warning"
    assert alerting.pagerduty_severity("error") == "error"


def test_html_helpers_escape_and_highlight():
    table = alerting.render_html_table([{"rule": "<x>", "status": "FAIL"}, {"rule": "ok", "status": "WARN"}])
    assert "&lt;x&gt;" in table and "#f8d7da" in table and "#fff3cd" in table
    assert "No rows" in alerting.render_html_table([])
    body = alerting.format_alert_body("Title & more", "summary", [("Section", table)])
    text = alerting.html_to_text(body)
    assert "Title & more" in text and "summary" in text
