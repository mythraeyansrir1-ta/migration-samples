"""Build alert messages for the operations channel.

Alerts are only *built* here. Delivery is a single POST to a placeholder
webhook and happens only when ``send(..., dry_run=False)`` is called.
"""

import json

from synthmart.common.secrets import get_secret

WEBHOOK_URL = "https://alerts.example.invalid/hooks/CHANGE_ME"
SEVERITIES = ("INFO", "WARNING", "CRITICAL")
OPS_MAILBOX = "data-ops@example.invalid"


def build_alert(title, severity, details, run_date, source="synthmart"):
    if severity not in SEVERITIES:
        raise ValueError("unknown severity %s" % severity)
    return {
        "title": "[%s] %s" % (severity, title),
        "severity": severity,
        "source": source,
        "run_date": run_date,
        "details": details,
    }


def email_body(alert):
    lines = [alert["title"], "", "Run date: %s" % alert["run_date"], ""]
    if isinstance(alert["details"], dict):
        lines += ["- %s: %s" % (k, v) for k, v in sorted(alert["details"].items())]
    else:
        lines.append(str(alert["details"]))
    return "\n".join(lines)


def severity_for(failed_jobs, stale_tables):
    if failed_jobs:
        return "CRITICAL"
    if stale_tables:
        return "WARNING"
    return "INFO"


def send(alert, dry_run=True):
    payload = json.dumps(alert, sort_keys=True)
    if dry_run:
        return payload
    from urllib.request import Request, urlopen

    url = get_secret("SYNTH_ALERT_WEBHOOK", WEBHOOK_URL)
    req = Request(url, data=payload.encode("utf-8"), headers={"Content-Type": "application/json"})
    return urlopen(req, timeout=10).getcode()
