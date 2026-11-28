"""
Delivery of rendered reports: e-mail (through monitoring.alerting) and SFTP drops.

E-mail
------
The HTML rendering is the message body; attachments are picked from the rendered files in the
order ``reports.distribution.attachment_formats`` (default xlsx, csv) until
``max_total_attachment_mb`` is reached -- the Exchange relay rejects messages above 25 MB and
the store managers read the body on their phones anyway.  Outside prod every recipient list is
replaced by ``reports.distribution.non_prod_recipients`` so a qa rerun never mails the regional
VPs (that happened once, RDE-1517).

Recipients must belong to ``reports.distribution.allowed_domains``; anything else is dropped
with a warning rather than failing the report.

SFTP
----
Finance (``fin-share``) and merchandising (``merch-share``) pick reports up from SFTP drop
boxes defined under ``reports.sftp_targets``.  Uploads use OpenSSH ``sftp -b <batch file>``
with key authentication (``BatchMode=yes``, so a missing key fails instead of prompting) and
are executed from an argument list without a shell.  Each file is uploaded under a ``.part``
name and renamed afterwards: the downstream pollers pick up anything that does not end in
``.part``.
"""
import logging
import os
import re
import subprocess
import tempfile
import time
from collections import namedtuple

from store_analytics.common.exceptions import ConfigError, ExternalCommandError
from store_analytics.common.date_utils import compact, parse_date
from store_analytics.reporting.report_formatter import render_html

LOG = logging.getLogger(__name__)

DEFAULT_ALLOWED_DOMAINS = ("synthmart.example", "example.com")
DEFAULT_ATTACHMENT_FORMATS = ("xlsx", "csv")
DEFAULT_MAX_TOTAL_ATTACHMENT_MB = 18.0
DEFAULT_SFTP_BIN = "/usr/bin/sftp"
DEFAULT_SFTP_TIMEOUT_SECONDS = 600
DEFAULT_SFTP_ATTEMPTS = 3
SFTP_RETRY_DELAY_SECONDS = 30

_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@([A-Za-z0-9\-]+\.)+[A-Za-z]{2,}$")
_HOST_RE = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9\-.]*[A-Za-z0-9])?$")
_USER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.\-]*$")
_REMOTE_DIR_RE = re.compile(r"^/?[A-Za-z0-9_.\-/{}]+$")
_TRANSIENT_SFTP = ("Connection timed out", "Connection reset", "Connection closed", "No route to host",
                   "Temporary failure in name resolution")

DistributionResult = namedtuple("DistributionResult", "emailed email_recipients attachments sftp_files errors")


def _as_list(value):
    if value is None:
        return []
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return [str(v).strip() for v in value if str(v).strip()]


class ReportDistributor(object):
    """Send a rendered report to its recipients and SFTP drop box."""

    def __init__(self, config, dry_run=False, alert_manager=None):
        self.config = config
        self.dry_run = bool(dry_run)
        self._alert_manager = alert_manager
        self.settings = dict(config.get("reports.distribution") or {})
        self.sftp_targets = dict(config.get("reports.sftp_targets") or {})
        self.env = getattr(config, "env", None) or config.get("env") or "dev"

    # -- e-mail ---------------------------------------------------------------------------
    @property
    def alert_manager(self):
        if self._alert_manager is None:
            from store_analytics.monitoring.alerting import AlertManager
            self._alert_manager = AlertManager(self.config, dry_run=self.dry_run)
        return self._alert_manager

    @property
    def allowed_domains(self):
        return tuple(d.lower() for d in _as_list(self.settings.get("allowed_domains"))) or DEFAULT_ALLOWED_DOMAINS

    def resolve_recipients(self, spec):
        """Validated, de-duplicated recipients (non-prod environments get the redirect list)."""
        if self.env != "prod":
            redirect = _as_list(self.settings.get("non_prod_recipients"))
            if redirect:
                LOG.info("env %s: redirecting %s to %s", self.env, spec.name, ", ".join(redirect))
                candidates = redirect
            else:
                candidates = list(spec.recipients) + list(spec.cc)
        else:
            candidates = list(spec.recipients) + list(spec.cc)
        accepted, seen = [], set()
        for address in candidates:
            lowered = address.lower()
            if lowered in seen:
                continue
            seen.add(lowered)
            if not _EMAIL_RE.match(address):
                LOG.warning("Report %s: dropping malformed recipient %r", spec.name, address)
                continue
            domain = lowered.rsplit("@", 1)[1]
            if not any(domain == d or domain.endswith("." + d) for d in self.allowed_domains):
                LOG.warning("Report %s: recipient domain %s not in allowed_domains; dropped", spec.name, domain)
                continue
            accepted.append(address)
        return accepted

    def select_attachments(self, outputs):
        """Rendered files to attach, by format preference, within the size budget."""
        formats = _as_list(self.settings.get("attachment_formats")) or list(DEFAULT_ATTACHMENT_FORMATS)
        budget = float(self.settings.get("max_total_attachment_mb") or DEFAULT_MAX_TOTAL_ATTACHMENT_MB) * 1048576
        chosen, used = [], 0
        for fmt in formats:
            for path in outputs.get(fmt) or []:
                try:
                    size = os.path.getsize(path)
                except OSError:
                    LOG.warning("Rendered file %s disappeared; not attached", path)
                    continue
                if used + size > budget:
                    LOG.warning("Attachment budget of %.0f MB reached; %s only on HDFS/SFTP",
                                budget / 1048576, os.path.basename(path))
                    continue
                chosen.append(path)
                used += size
        return chosen

    def subject_for(self, subject):
        if self.env != "prod":
            return "[%s] %s" % (self.env.upper(), subject)
        return subject

    def send_report_email(self, spec, subject, html_body, attachments):
        recipients = self.resolve_recipients(spec)
        if not recipients:
            LOG.warning("Report %s has no deliverable recipients; e-mail skipped", spec.name)
            return False, []
        sent = self.alert_manager.send_email(self.subject_for(subject), html_body, recipients=recipients,
                                             attachments=attachments)
        return bool(sent), recipients

    # -- SFTP -----------------------------------------------------------------------------
    def sftp_target(self, name):
        target = self.sftp_targets.get(name)
        if not target:
            raise ConfigError("unknown SFTP target %r (configured: %s)" % (name, ", ".join(sorted(self.sftp_targets))),
                              key="reports.sftp_targets.%s" % name)
        host, user = str(target.get("host") or ""), str(target.get("user") or "")
        remote_dir = str(target.get("remote_dir") or "")
        if not _HOST_RE.match(host) or not _USER_RE.match(user) or not _REMOTE_DIR_RE.match(remote_dir):
            raise ConfigError("SFTP target %s needs a valid host, user and remote_dir" % name,
                              key="reports.sftp_targets.%s" % name)
        return dict(target)

    @staticmethod
    def remote_dir_for(target, report_name, run_date):
        template = str(target.get("remote_dir"))
        return template.format(report=report_name, yyyymmdd=compact(parse_date(run_date)))

    @staticmethod
    def build_sftp_batch(files, remote_dir):
        """sftp batch commands: create the dir (ignore 'exists'), upload as .part, rename."""
        lines = ["-mkdir %s" % remote_dir, "cd %s" % remote_dir]
        for path in files:
            name = os.path.basename(path)
            if '"' in path or '"' in name:
                raise ValueError("unsupported character in file name %r" % path)
            lines.append('put "%s" "%s.part"' % (path, name))
            lines.append('-rm "%s"' % name)
            lines.append('rename "%s.part" "%s"' % (name, name))
        lines.append("bye")
        return "\n".join(lines) + "\n"

    def build_sftp_command(self, target, batch_path):
        cmd = [str(self.settings.get("sftp_bin") or DEFAULT_SFTP_BIN), "-b", batch_path,
               "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
               "-o", "ConnectTimeout=%d" % int(target.get("connect_timeout") or 30)]
        if target.get("port"):
            cmd.extend(["-P", str(int(target["port"]))])
        if target.get("identity_file"):
            cmd.extend(["-i", str(target["identity_file"])])
        if target.get("known_hosts_file"):
            cmd.extend(["-o", "UserKnownHostsFile=%s" % target["known_hosts_file"]])
        cmd.append("%s@%s" % (target["user"], target["host"]))
        return cmd

    def _run_sftp(self, cmd, timeout):
        attempts = int(self.settings.get("sftp_attempts") or DEFAULT_SFTP_ATTEMPTS)
        last_error = None
        for attempt in range(1, attempts + 1):
            try:
                proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=False,
                                      timeout=timeout, universal_newlines=True)
            except subprocess.TimeoutExpired:
                last_error = ExternalCommandError("sftp timed out after %ss" % timeout, cmd=cmd)
            except OSError as exc:
                raise ExternalCommandError("cannot start sftp: %s" % exc, cmd=cmd, stderr=str(exc))
            else:
                if proc.returncode == 0:
                    return proc
                last_error = ExternalCommandError("sftp exited with %d" % proc.returncode, cmd=cmd,
                                                  returncode=proc.returncode, stderr=(proc.stderr or "")[-2000:])
                if not any(marker in (proc.stderr or "") for marker in _TRANSIENT_SFTP):
                    break
            if attempt < attempts:
                LOG.warning("sftp attempt %d/%d failed (%s); retrying in %ds", attempt, attempts, last_error,
                            SFTP_RETRY_DELAY_SECONDS * attempt)
                time.sleep(SFTP_RETRY_DELAY_SECONDS * attempt)
        raise last_error

    def sftp_upload(self, target_name, files, report_name, run_date):
        """Upload ``files`` to the target; returns the remote paths."""
        files = [f for f in files if f]
        if not files:
            return []
        target = self.sftp_target(target_name)
        remote_dir = self.remote_dir_for(target, report_name, run_date)
        batch = self.build_sftp_batch(files, remote_dir)
        remote_paths = ["%s/%s" % (remote_dir.rstrip("/"), os.path.basename(f)) for f in files]
        if self.dry_run:
            LOG.info("[dry-run] sftp %d file(s) to %s@%s:%s", len(files), target["user"], target["host"], remote_dir)
            return remote_paths
        handle, batch_path = tempfile.mkstemp(prefix="sa_sftp_", suffix=".batch")
        try:
            with os.fdopen(handle, "w") as out:
                out.write(batch)
            timeout = float(target.get("timeout_seconds") or DEFAULT_SFTP_TIMEOUT_SECONDS)
            self._run_sftp(self.build_sftp_command(target, batch_path), timeout)
        finally:
            try:
                os.remove(batch_path)
            except OSError:
                pass
        LOG.info("Uploaded %d file(s) to %s:%s", len(files), target["host"], remote_dir)
        return remote_paths

    # -- orchestration --------------------------------------------------------------------
    def distribute(self, spec, document, outputs, subject=None, run_date=None):
        """E-mail and/or SFTP per the spec; problems are collected, not raised."""
        errors, emailed, recipients, sftp_files = [], False, [], []
        attachments = self.select_attachments(outputs)
        html_body = render_html(document)
        if spec.recipients or self.settings.get("non_prod_recipients"):
            try:
                emailed, recipients = self.send_report_email(spec, subject or document.title, html_body, attachments)
                if not emailed and recipients:
                    errors.append("e-mail to %d recipient(s) not accepted" % len(recipients))
            except Exception as exc:  # pylint: disable=broad-except
                LOG.exception("E-mail of report %s failed", spec.name)
                errors.append("e-mail failed: %s" % exc)
        if spec.sftp_target:
            files = [p for fmt in spec.formats if fmt != "html" for p in outputs.get(fmt) or []]
            try:
                sftp_files = self.sftp_upload(spec.sftp_target, files, spec.name, run_date or document.run_date)
            except (ConfigError, ExternalCommandError, ValueError) as exc:
                LOG.error("SFTP delivery of %s to %s failed: %s", spec.name, spec.sftp_target, exc)
                errors.append("sftp %s failed: %s" % (spec.sftp_target, exc))
        if errors:
            self.notify_failure(spec, errors)
        return DistributionResult(emailed, recipients, attachments, sftp_files, errors)

    def notify_failure(self, spec, errors):
        try:
            self.alert_manager.notify("WARN", "Report %s delivery problems" % spec.name,
                                      "<br>".join(str(e) for e in errors))
        except Exception:  # pylint: disable=broad-except
            LOG.exception("Could not raise the delivery alert for %s", spec.name)
