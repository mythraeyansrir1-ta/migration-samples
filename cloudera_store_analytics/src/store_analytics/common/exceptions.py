"""
Exception hierarchy for store_analytics.

All project exceptions derive from :class:`StoreAnalyticsError` so job runners can tell
"expected" pipeline failures (bad landing file, DQ breach, missing partition, failed
beeline call) apart from programming errors.  Each exception carries a small ``context``
dict that monitoring.alerting renders into the e-mail / PagerDuty payload and that ends
up in ``synth_audit.job_run_log.error_message`` -- keep the values short and never put
customer data in them.

Constructors only take keyword context in addition to the message, which keeps the
exceptions picklable (``args`` is always ``(message,)``).
"""

_MAX_CONTEXT_VALUE = 300


def _short(value, limit=_MAX_CONTEXT_VALUE):
    text = value if isinstance(value, str) else repr(value)
    if len(text) > limit:
        return text[: limit - 3] + "..."
    return text


class StoreAnalyticsError(Exception):
    """Base class for all errors raised by store_analytics code."""

    #: short code used in alert subjects and dashboards
    error_code = "SA_ERROR"

    def __init__(self, message="", **context):
        super(StoreAnalyticsError, self).__init__(message)
        self.message = message
        self.context = dict((key, value) for key, value in context.items() if value is not None)

    def __str__(self):
        if not self.context:
            return str(self.message)
        details = ", ".join("{}={}".format(key, _short(value)) for key, value in sorted(self.context.items()))
        return "{} ({})".format(self.message, details)

    def to_dict(self):
        """Serializable representation used by alerting and the audit log."""
        payload = {
            "error_type": type(self).__name__,
            "error_code": self.error_code,
            "message": str(self.message),
        }
        for key, value in self.context.items():
            payload[key] = value if isinstance(value, (int, float, bool)) else _short(value)
        return payload


class ConfigError(StoreAnalyticsError):
    """Missing or invalid configuration (YAML, properties, CLI parameters)."""

    error_code = "SA_CONFIG"

    def __init__(self, message, key=None):
        super(ConfigError, self).__init__(message, key=key)
        self.key = key


class DataQualityError(StoreAnalyticsError):
    """A blocking data quality rule failed (CRITICAL severity with dq.fail_on_critical)."""

    error_code = "SA_DQ"

    def __init__(self, message, rule_id=None, details=None):
        super(DataQualityError, self).__init__(message, rule_id=rule_id)
        self.rule_id = rule_id
        self.details = dict(details or {})


class SchemaMismatchError(StoreAnalyticsError):
    """A DataFrame or landing file does not match the registered table schema."""

    error_code = "SA_SCHEMA"

    def __init__(self, message, table=None, differences=None):
        super(SchemaMismatchError, self).__init__(message, table=table)
        self.table = table
        self.differences = list(differences or [])


class LandingFileError(StoreAnalyticsError):
    """A landing file is missing, misnamed, truncated or fails its control-file check."""

    error_code = "SA_LANDING"

    def __init__(self, message, feed=None, path=None):
        super(LandingFileError, self).__init__(message, feed=feed, path=path)
        self.feed = feed
        self.path = path


class JobExecutionError(StoreAnalyticsError):
    """A job failed while running (wraps the underlying exception via ``__cause__``)."""

    error_code = "SA_JOB"

    def __init__(self, message, job_name=None, run_id=None):
        super(JobExecutionError, self).__init__(message, job_name=job_name, run_id=run_id)
        self.job_name = job_name
        self.run_id = run_id


class ExternalCommandError(StoreAnalyticsError):
    """An external command (beeline, impala-shell, hdfs, kinit, sftp) returned non-zero."""

    error_code = "SA_COMMAND"

    def __init__(self, message, cmd=None, returncode=None, stderr=None):
        display_cmd = " ".join(str(part) for part in cmd) if isinstance(cmd, (list, tuple)) else cmd
        tail = stderr[-2000:] if isinstance(stderr, str) else stderr
        super(ExternalCommandError, self).__init__(message, cmd=display_cmd, returncode=returncode)
        self.cmd = cmd
        self.returncode = returncode
        self.stderr = tail


class HdfsCommandError(ExternalCommandError):
    """``hdfs dfs`` returned non-zero."""

    error_code = "SA_HDFS"


class ModelLoadError(StoreAnalyticsError):
    """A model artifact or manifest could not be located, downloaded or parsed."""

    error_code = "SA_MODEL"

    def __init__(self, message, model_name=None, version=None, path=None):
        super(ModelLoadError, self).__init__(message, model_name=model_name, version=version, path=path)
        self.model_name = model_name
        self.version = version
        self.path = path


class SlaBreachError(StoreAnalyticsError):
    """A pipeline or job missed its SLA window (raised only when the SLA job is told to fail)."""

    error_code = "SA_SLA"

    def __init__(self, message, pipeline=None, job_name=None, delay_minutes=None):
        super(SlaBreachError, self).__init__(message, pipeline=pipeline, job_name=job_name,
                                             delay_minutes=delay_minutes)
        self.pipeline = pipeline
        self.job_name = job_name
        self.delay_minutes = delay_minutes


class PartitionNotFoundError(StoreAnalyticsError):
    """An expected input partition does not exist or is empty."""

    error_code = "SA_PARTITION"

    def __init__(self, message, table=None, partition=None):
        super(PartitionNotFoundError, self).__init__(message, table=table, partition=partition)
        self.table = table
        self.partition = partition


def describe_exception(exc, max_length=4000):
    """One-line ``Type: message`` description, truncated for the audit table.

    Py4J errors carry the whole Java stack trace in their message; only the first
    line is useful in an audit row (the full trace is in the driver log).
    """
    if exc is None:
        return None
    text = str(exc).strip()
    if type(exc).__name__ in ("Py4JJavaError", "AnalysisException", "ParseException") and "\n" in text:
        text = text.splitlines()[0]
    description = "{}: {}".format(type(exc).__name__, text) if text else type(exc).__name__
    if len(description) > max_length:
        description = description[: max_length - 3] + "..."
    return description
