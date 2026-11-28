"""
Alert delivery: SMTP e-mail, PagerDuty Events API v2 and the team chat webhook.

``AlertManager`` is the single way the jobs notify people.  Monitoring jobs call
:meth:`AlertManager.notify` with a severity and let the routing decide::

    CRITICAL -> e-mail to alerting.critical_recipients + default_recipients, PagerDuty page
    WARN     -> e-mail to alerting.default_recipients
    INFO     -> chat webhook only

The reporting package uses :meth:`AlertManager.send_email` directly to distribute reports
(HTML body plus CSV/XLSX attachments).

Configuration (``alerting`` section of base.yaml)::

    enabled, smtp_host, smtp_port, from_addr, default_recipients, critical_recipients,
    pagerduty_url, pagerduty_routing_key_alias, webhook_url, throttle_minutes, subject_prefix
    optional: smtp_starttls (false), smtp_user + smtp_password_alias, smtp_timeout_seconds (30),
              http_timeout_seconds (15), max_attachment_mb (20)

The SMTP relay inside the cluster network accepts unauthenticated mail from the edge nodes,
so ``smtp_user`` is normally unset.  The PagerDuty routing key is resolved through
``common.secrets`` from the jceks store, never from the config file.

With ``alerting.enabled: false`` (dev) nothing is sent and every method returns False; with
``dry_run`` messages are logged and the methods return True so callers behave as in prod.
"""
import hashlib
import json
import logging
import mimetypes
import os
import smtplib
import socket
import threading
import time
from collections import OrderedDict
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import formatdate, make_msgid

try:  # html.escape is Python 3 only; the 2019 version of this module ran on Python 2.7
    from html import escape as _html_escape
except ImportError:  # pragma: no cover
    from cgi import escape as _html_escape

from store_analytics.common.date_utils import utc_now
from store_analytics.common.secrets import get_password, is_placeholder

LOG = logging.getLogger(__name__)

SEVERITY_CRITICAL = "CRITICAL"
SEVERITY_WARN = "WARN"
SEVERITY_INFO = "INFO"
SEVERITIES = (SEVERITY_INFO, SEVERITY_WARN, SEVERITY_CRITICAL)

#: PagerDuty Events v2 severities
PAGERDUTY_SEVERITIES = ("critical", "error", "warning", "info")
_PAGERDUTY_ALIASES = {"crit": "critical", "fatal": "critical", "fail": "error", "failed": "error",
                      "warn": "warning", "notice": "info", "debug": "info"}

DEFAULT_SMTP_PORT = 25
DEFAULT_SMTP_TIMEOUT = 30
DEFAULT_HTTP_TIMEOUT = 15
DEFAULT_MAX_ATTACHMENT_MB = 20
DEFAULT_THROTTLE_MINUTES = 30
MAX_WEBHOOK_CHARS = 3500

#: (severity, subject) -> epoch seconds of the last delivery; shared by all instances of the
#: process so a job that builds several managers is still throttled
_THROTTLE_STATE = {}
_THROTTLE_LOCK = threading.Lock()


def html_escape(value):
    """HTML-escape ``value`` (``None`` -> empty string)."""
    if value is None:
        return ""
    return _html_escape(str(value), quote=True)


def normalize_severity(severity):
    """``"warning"`` -> ``"WARN"``; unknown values are treated as WARN."""
    text = str(severity or "").strip().upper()
    if text in ("WARNING", "AMBER", "MEDIUM"):
        return SEVERITY_WARN
    if text in ("CRIT", "FATAL", "ERROR", "FAIL", "FAILED", "RED", "HIGH"):
        return SEVERITY_CRITICAL
    if text in ("INFORMATION", "OK", "PASS", "GREEN", "LOW", "DEBUG"):
        return SEVERITY_INFO
    if text in SEVERITIES:
        return text
    LOG.debug("Unknown alert severity %r, routing as WARN", severity)
    return SEVERITY_WARN


def pagerduty_severity(severity):
    """Map an alert severity onto the PagerDuty Events v2 vocabulary."""
    text = str(severity or "").strip().lower()
    if text in PAGERDUTY_SEVERITIES:
        return text
    if text in _PAGERDUTY_ALIASES:
        return _PAGERDUTY_ALIASES[text]
    return {"critical": "critical", "warn": "warning", "info": "info"}.get(normalize_severity(text).lower(),
                                                                         "warning")


def render_html_table(rows, columns=None, max_rows=200, empty_text="No rows."):
    """Render a list of dicts as a small inline-styled HTML table (Outlook ignores <style>).

    ``columns`` defaults to the keys of the first row.  Cells with values ``FAIL``/``RED``/
    ``FAILED`` are highlighted, which is what the on-call engineers scan for.
    """
    rows = list(rows or [])
    if not rows:
        return "<p><i>%s</i></p>" % html_escape(empty_text)
    columns = list(columns or rows[0].keys())
    header = "".join('<th style="text-align:left;padding:4px 8px;background:#e8eef4;border:1px solid #c6d2de">'
                     '%s</th>' % html_escape(col) for col in columns)
    body = []
    for row in rows[:max_rows]:
        cells = []
        for col in columns:
            value = row.get(col) if isinstance(row, dict) else getattr(row, col, None)
            text = "" if value is None else str(value)
            style = "padding:3px 8px;border:1px solid #dde4ea"
            if text.upper() in ("FAIL", "FAILED", "RED", "ERROR", "CRITICAL"):
                style += ";background:#f8d7da;font-weight:bold"
            elif text.upper() in ("WARN", "AMBER", "PARTIAL"):
                style += ";background:#fff3cd"
            cells.append('<td style="%s">%s</td>' % (style, html_escape(text)))
        body.append("<tr>%s</tr>" % "".join(cells))
    more = ""
    if len(rows) > max_rows:
        more = "<p><i>%d more row(s) not shown.</i></p>" % (len(rows) - max_rows)
    return ('<table style="border-collapse:collapse;font-family:Arial,sans-serif;font-size:12px">'
            "<tr>%s</tr>%s</table>%s" % (header, "".join(body), more))


def format_alert_body(title, summary=None, sections=None, footer=None):
    """Standard HTML alert layout: title, summary paragraph, ``[(heading, html)]`` sections."""
    parts = ['<div style="font-family:Arial,sans-serif;font-size:13px">',
             "<h3 style=\"margin:0 0 8px 0\">%s</h3>" % html_escape(title)]
    if summary:
        parts.append("<p>%s</p>" % html_escape(summary))
    for heading, content in sections or []:
        parts.append("<h4 style=\"margin:12px 0 4px 0\">%s</h4>" % html_escape(heading))
        parts.append(content if content else "<p><i>none</i></p>")
    parts.append('<p style="color:#777;font-size:11px">%s</p>' % html_escape(
        footer or "Sent by synthmart-store-analytics on %s at %s UTC" % (
            socket.gethostname(), utc_now().strftime("%Y-%m-%d %H:%M:%S"))))
    parts.append("</div>")
    return "\n".join(parts)


def html_to_text(html_body):
    """Very small HTML -> plain text conversion for the text/plain alternative part."""
    import re
    text = re.sub(r"(?is)<(script|style).*?</\1>", "", html_body or "")
    text = re.sub(r"(?i)<br\s*/?>|</p>|</tr>|</h[1-6]>|</div>", "\n", text)
    text = re.sub(r"(?i)</t[dh]>", "\t", text)
    text = re.sub(r"<[^>]+>", "", text)
    for entity, char in (("&lt;", "<"), ("&gt;", ">"), ("&quot;", '"'), ("&#x27;", "'"), ("&amp;", "&")):
        text = text.replace(entity, char)
    lines = [line.rstrip() for line in text.splitlines()]
    return "\n".join(line for line in lines if line.strip())


def _as_list(value):
    if value is None:
        return []
    if isinstance(value, str):
        return [item.strip() for item in value.replace(";", ",").split(",") if item.strip()]
    return [str(item).strip() for item in value if str(item).strip()]


class AlertManager(object):
    """Sends alerts and report e-mails; see the module docstring for routing and config."""

    def __init__(self, config, dry_run=False):
        self.config = config
        self.dry_run = bool(dry_run)
        section = (config.get("alerting") if config is not None else None) or {}
        self.settings = dict(section)
        self.enabled = bool(section.get("enabled", False))
        self.smtp_host = section.get("smtp_host") or "localhost"
        self.smtp_port = int(section.get("smtp_port") or DEFAULT_SMTP_PORT)
        self.smtp_timeout = float(section.get("smtp_timeout_seconds") or DEFAULT_SMTP_TIMEOUT)
        self.http_timeout = float(section.get("http_timeout_seconds") or DEFAULT_HTTP_TIMEOUT)
        self.from_addr = section.get("from_addr") or "dataplatform-alerts@synthmart.example"
        self.default_recipients = _as_list(section.get("default_recipients"))
        self.critical_recipients = _as_list(section.get("critical_recipients"))
        self.pagerduty_url = section.get("pagerduty_url")
        self.pagerduty_key_alias = section.get("pagerduty_routing_key_alias")
        self.webhook_url = section.get("webhook_url")
        self.throttle_minutes = float(section.get("throttle_minutes", DEFAULT_THROTTLE_MINUTES) or 0)
        self.subject_prefix = section.get("subject_prefix") or "[store-analytics %s]" % getattr(config, "env", "dev")
        self.max_attachment_bytes = int(float(section.get("max_attachment_mb") or DEFAULT_MAX_ATTACHMENT_MB)
                                        * 1024 * 1024)
        self.sent = []

    # ------------------------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------------------------
    def _subject(self, subject):
        subject = " ".join(str(subject or "(no subject)").split())
        if self.subject_prefix and not subject.startswith(self.subject_prefix):
            subject = "%s %s" % (self.subject_prefix, subject)
        return subject[:250]

    def _record(self, channel, target, subject):
        self.sent.append({"channel": channel, "target": target, "subject": subject,
                          "ts": utc_now()})

    def _skip_reason(self, channel):
        if not self.enabled:
            return "alerting disabled for env %s" % getattr(self.config, "env", "?")
        if channel == "pagerduty" and not self.pagerduty_url:
            return "alerting.pagerduty_url not configured"
        if channel == "webhook" and not self.webhook_url:
            return "alerting.webhook_url not configured"
        return None

    def _attachment_parts(self, attachments):
        """MIME parts for ``attachments``: paths, ``(file_name, bytes|str)`` tuples or dicts."""
        parts = []
        for item in attachments or []:
            if isinstance(item, dict):
                name, payload = item.get("filename") or item.get("name"), item.get("content")
                if payload is None and item.get("path"):
                    name, payload = name or os.path.basename(item["path"]), self._read_file(item["path"])
            elif isinstance(item, (tuple, list)) and len(item) == 2:
                name, payload = item
            else:
                name, payload = os.path.basename(str(item)), self._read_file(str(item))
            if payload is None:
                continue
            if isinstance(payload, str):
                payload = payload.encode("utf-8")
            if len(payload) > self.max_attachment_bytes:
                LOG.warning("Attachment %s is %.1f MB, above alerting.max_attachment_mb; not attached",
                            name, len(payload) / 1048576.0)
                continue
            ctype = mimetypes.guess_type(name or "")[0] or "application/octet-stream"
            part = MIMEApplication(payload, _subtype=ctype.split("/", 1)[1])
            part.add_header("Content-Disposition", "attachment", filename=name or "attachment.bin")
            parts.append(part)
        return parts

    @staticmethod
    def _read_file(path):
        try:
            with open(path, "rb") as handle:
                return handle.read()
        except (IOError, OSError) as exc:
            LOG.warning("Cannot attach %s: %s", path, exc)
            return None

    def build_message(self, subject, html_body, recipients, attachments=None):
        """The ``MIMEMultipart`` message :meth:`send_email` would send."""
        message = MIMEMultipart("mixed")
        message["Subject"] = self._subject(subject)
        message["From"] = self.from_addr
        message["To"] = ", ".join(recipients)
        message["Date"] = formatdate(localtime=False)
        message["Message-ID"] = make_msgid(domain="synthmart.example")
        message["X-SynthMart-Source"] = "store_analytics"
        alternative = MIMEMultipart("alternative")
        alternative.attach(MIMEText(html_to_text(html_body), "plain", "utf-8"))
        alternative.attach(MIMEText(html_body or "", "html", "utf-8"))
        message.attach(alternative)
        for part in self._attachment_parts(attachments):
            message.attach(part)
        return message

    # ------------------------------------------------------------------------------------
    # channels
    # ------------------------------------------------------------------------------------
    def send_email(self, subject, html_body, recipients=None, attachments=None):
        """Send an HTML e-mail; returns True when the relay accepted it.

        ``recipients`` defaults to ``alerting.default_recipients``.  Delivery problems are
        logged, not raised: a failed alert must never fail the load that raised it.
        """
        recipients = _as_list(recipients) or list(self.default_recipients)
        if not recipients:
            LOG.warning("No recipients for e-mail %r; configure alerting.default_recipients", subject)
            return False
        reason = self._skip_reason("email")
        if reason:
            LOG.info("Not sending e-mail %r to %s: %s", subject, ", ".join(recipients), reason)
            return False
        message = self.build_message(subject, html_body, recipients, attachments)
        if self.dry_run:
            LOG.info("[dry-run] e-mail %r to %s (%d attachment(s))", message["Subject"], ", ".join(recipients),
                     len(attachments or []))
            self._record("email", recipients, message["Subject"])
            return True
        server = None
        try:
            server = smtplib.SMTP(self.smtp_host, self.smtp_port, timeout=self.smtp_timeout)
            server.ehlo()
            if self.settings.get("smtp_starttls"):
                server.starttls()
                server.ehlo()
            user = self.settings.get("smtp_user")
            if user:
                password = get_password(self.settings.get("smtp_password_alias") or "smtp.relay.password",
                                        config=self.config)
                server.login(user, password)
            server.sendmail(self.from_addr, recipients, message.as_string())
        except (smtplib.SMTPException, socket.error, OSError) as exc:
            LOG.error("E-mail %r to %s failed via %s:%s: %s", message["Subject"], ", ".join(recipients),
                      self.smtp_host, self.smtp_port, exc)
            return False
        finally:
            if server is not None:
                try:
                    server.quit()
                except (smtplib.SMTPException, socket.error, OSError):
                    LOG.debug("SMTP quit failed", exc_info=True)
        LOG.info("Sent e-mail %r to %s", message["Subject"], ", ".join(recipients))
        self._record("email", recipients, message["Subject"])
        return True

    def _routing_key(self):
        key = get_password(self.pagerduty_key_alias or "pagerduty.routing.key", config=self.config)
        if is_placeholder(key):
            LOG.warning("PagerDuty routing key alias %s resolves to a placeholder", self.pagerduty_key_alias)
        return key

    def build_pagerduty_event(self, summary, severity, details=None, dedup_key=None):
        """Events API v2 ``trigger`` payload (without the routing key)."""
        env = getattr(self.config, "env", "dev")
        summary = " ".join(str(summary or "").split())[:1000]
        if dedup_key is None:
            dedup_key = "sa-%s-%s" % (env, hashlib.sha1(summary.encode("utf-8")).hexdigest()[:16])
        custom = OrderedDict((str(k), v if isinstance(v, (int, float, bool)) else str(v))
                             for k, v in (details or {}).items())
        return OrderedDict([
            ("event_action", "trigger"),
            ("dedup_key", dedup_key),
            ("payload", OrderedDict([
                ("summary", summary),
                ("source", socket.gethostname()),
                ("severity", pagerduty_severity(severity)),
                ("component", "store_analytics"),
                ("group", "retail-data-%s" % env),
                ("class", custom.get("class", "data_pipeline")),
                ("custom_details", custom),
            ])),
        ])

    def send_pagerduty(self, summary, severity, details=None):
        """Trigger a PagerDuty incident; returns True when the event was accepted (HTTP 202)."""
        reason = self._skip_reason("pagerduty")
        if reason:
            LOG.info("Not paging %r: %s", summary, reason)
            return False
        event = self.build_pagerduty_event(summary, severity, details)
        if self.dry_run:
            LOG.info("[dry-run] PagerDuty %s: %s", event["payload"]["severity"], event["payload"]["summary"])
            self._record("pagerduty", self.pagerduty_url, summary)
            return True
        event["routing_key"] = self._routing_key()
        import requests
        try:
            response = requests.post(self.pagerduty_url, data=json.dumps(event),
                                     headers={"Content-Type": "application/json"}, timeout=self.http_timeout)
        except requests.RequestException as exc:
            LOG.error("PagerDuty event %r failed: %s", summary, exc)
            return False
        if response.status_code not in (200, 201, 202):
            LOG.error("PagerDuty rejected event %r: HTTP %s %s", summary, response.status_code,
                      (response.text or "")[:300])
            return False
        LOG.warning("Paged on-call (%s): %s", event["payload"]["severity"], summary)
        self._record("pagerduty", self.pagerduty_url, summary)
        return True

    def send_webhook(self, text):
        """Post ``text`` to the team chat webhook; returns True on HTTP 2xx."""
        reason = self._skip_reason("webhook")
        if reason:
            LOG.info("Not posting to webhook: %s", reason)
            return False
        text = str(text or "")
        if len(text) > MAX_WEBHOOK_CHARS:
            text = text[:MAX_WEBHOOK_CHARS - 20] + "\n... (truncated)"
        if self.dry_run:
            LOG.info("[dry-run] webhook: %s", text.splitlines()[0] if text else "")
            self._record("webhook", self.webhook_url, text[:80])
            return True
        import requests
        try:
            response = requests.post(self.webhook_url, json={"text": text}, timeout=self.http_timeout)
        except requests.RequestException as exc:
            LOG.error("Webhook post failed: %s", exc)
            return False
        if not 200 <= response.status_code < 300:
            LOG.error("Webhook returned HTTP %s: %s", response.status_code, (response.text or "")[:200])
            return False
        self._record("webhook", self.webhook_url, text[:80])
        return True

    # ------------------------------------------------------------------------------------
    # routing
    # ------------------------------------------------------------------------------------
    def _throttled(self, severity, subject):
        if self.throttle_minutes <= 0:
            return False
        key = (severity, " ".join(str(subject).split()).lower())
        now = time.time()
        with _THROTTLE_LOCK:
            last = _THROTTLE_STATE.get(key)
            if last is not None and now - last < self.throttle_minutes * 60:
                return True
            _THROTTLE_STATE[key] = now
        return False

    def notify(self, severity, subject, body):
        """Route an alert by severity (see module docstring); returns True if anything was sent.

        ``body`` is HTML for the e-mail channels; the webhook gets a plain text rendering.
        Identical (severity, subject) pairs are suppressed for ``alerting.throttle_minutes``.
        """
        level = normalize_severity(severity)
        if self._throttled(level, subject):
            LOG.info("Alert %r (%s) suppressed: already sent within %s minutes", subject, level,
                     self.throttle_minutes)
            return False
        LOG.log(logging.ERROR if level == SEVERITY_CRITICAL else logging.WARNING if level == SEVERITY_WARN
                else logging.INFO, "Alert %s: %s", level, subject)
        delivered = []
        if level == SEVERITY_CRITICAL:
            recipients = list(OrderedDict.fromkeys(self.critical_recipients + self.default_recipients))
            delivered.append(self.send_email("CRITICAL: %s" % subject, body, recipients))
            delivered.append(self.send_pagerduty(subject, "critical", {"body": html_to_text(body)[:2000]}))
        elif level == SEVERITY_WARN:
            delivered.append(self.send_email("WARNING: %s" % subject, body, self.default_recipients))
        else:
            delivered.append(self.send_webhook("%s\n%s" % (subject, html_to_text(body))))
        return any(delivered)


def reset_throttle():
    """Forget throttling state (tests, long-running drivers that alert per batch)."""
    with _THROTTLE_LOCK:
        _THROTTLE_STATE.clear()
