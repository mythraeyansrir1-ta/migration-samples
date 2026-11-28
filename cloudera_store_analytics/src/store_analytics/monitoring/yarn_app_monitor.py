"""
Read-only client for the YARN ResourceManager REST API (``/ws/v1/cluster``).

Used by the job metrics collector (resource usage of each Spark application recorded in
``synth_audit.job_run_log.yarn_app_id``), by run_heavy_backfill.py to check queue headroom
before submitting a chunk, and by on-call engineers from a pyspark shell::

    from store_analytics.monitoring.yarn_app_monitor import YarnAppMonitor
    monitor = YarnAppMonitor(cfg)
    monitor.long_running_apps(queue="root.synthmart.heavy", threshold_minutes=600)

Configuration (``yarn`` section): ``rm_url``, ``verify_ssl``, ``ca_bundle``,
``allow_insecure_fallback``, ``request_timeout_seconds``, optional ``use_spnego``.

TLS: requests are verified against the SynthMart CA bundle.  The dev ResourceManager still
serves a self-signed certificate (INFRA-2291); with ``allow_insecure_fallback: true`` (dev
only) a failed verification is retried without verification and logged.
"""
import datetime
import logging
from collections import OrderedDict

LOG = logging.getLogger(__name__)

DEFAULT_RM_URL = "https://yarn-rm.cdh.synthmart.example:8090"
DEFAULT_TIMEOUT_SECONDS = 30
EPOCH = datetime.datetime(1970, 1, 1)
ACTIVE_STATES = ("NEW", "NEW_SAVING", "SUBMITTED", "ACCEPTED", "RUNNING")
FINAL_STATES = ("FINISHED", "FAILED", "KILLED")
APP_FIELDS = ("id", "name", "user", "queue", "state", "finalStatus", "progress", "applicationType",
              "startedTime", "finishedTime", "elapsedTime", "allocatedMB", "allocatedVCores",
              "runningContainers", "memorySeconds", "vcoreSeconds", "queueUsagePercentage",
              "clusterUsagePercentage", "diagnostics", "trackingUrl")


class YarnApiError(Exception):
    """The ResourceManager answered with an error or could not be reached."""


def epoch_ms_to_datetime(value):
    """YARN timestamps are epoch milliseconds; 0 means "not set"."""
    if not value:
        return None
    return EPOCH + datetime.timedelta(milliseconds=int(value))


def summarize_app(app):
    """Flatten one ``app`` JSON object into the fields the monitoring jobs use."""
    summary = OrderedDict((field, app.get(field)) for field in APP_FIELDS)
    summary["started_ts"] = epoch_ms_to_datetime(app.get("startedTime"))
    summary["finished_ts"] = epoch_ms_to_datetime(app.get("finishedTime"))
    summary["elapsed_minutes"] = round((app.get("elapsedTime") or 0) / 60000.0, 1)
    summary["memory_gb_hours"] = round((app.get("memorySeconds") or 0) / 1024.0 / 3600.0, 2)
    summary["vcore_hours"] = round((app.get("vcoreSeconds") or 0) / 3600.0, 2)
    return summary


class YarnAppMonitor(object):
    """Queries applications and queues from the ResourceManager."""

    def __init__(self, config=None, session=None):
        section = (config.get("yarn") if config is not None else None) or {}
        self.rm_url = str(section.get("rm_url") or DEFAULT_RM_URL).rstrip("/")
        self.verify_ssl = bool(section.get("verify_ssl", True))
        # True = system CA store; the edge nodes carry the SynthMart bundle in /etc/pki
        self.ca_bundle = section.get("ca_bundle") or True
        if not self.verify_ssl:
            LOG.warning("yarn.verify_ssl=false is no longer honoured (RDE-1544); use allow_insecure_fallback "
                        "for hosts with self-signed certificates")
        self.allow_insecure_fallback = bool(section.get("allow_insecure_fallback", False))
        self.timeout = float(section.get("request_timeout_seconds") or DEFAULT_TIMEOUT_SECONDS)
        self.use_spnego = bool(section.get("use_spnego", False))
        self.session = session
        self._insecure_used = False

    # ------------------------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------------------------
    def _auth(self):
        if not self.use_spnego:
            return None
        try:
            from requests_kerberos import HTTPKerberosAuth, OPTIONAL
        except ImportError:
            LOG.warning("yarn.use_spnego is set but requests_kerberos is not installed; calling without auth")
            return None
        return HTTPKerberosAuth(mutual_authentication=OPTIONAL)

    def _http_get(self, url, params):
        import requests
        if self.session is not None:
            return self.session.get(url, params=params, verify=self.ca_bundle, timeout=self.timeout,
                                    auth=self._auth(), headers={"Accept": "application/json"})
        return requests.get(url, params=params, verify=self.ca_bundle, timeout=self.timeout, auth=self._auth(),
                            headers={"Accept": "application/json"})

    def get_json(self, path, params=None):
        """GET ``<rm_url>/ws/v1/cluster/<path>`` and return the decoded JSON."""
        import requests
        url = "%s/ws/v1/cluster/%s" % (self.rm_url, path.lstrip("/"))
        try:
            response = self._http_get(url, params)
        except requests.exceptions.SSLError as exc:
            if not self.allow_insecure_fallback:
                raise YarnApiError("TLS verification failed for %s: %s" % (url, exc))
            LOG.warning("TLS verification failed for %s (%s); retrying without verification "
                        "(yarn.allow_insecure_fallback)", self.rm_url, exc)
            self._insecure_used = True
            try:
                response = requests.get(url, params=params, verify=False, timeout=self.timeout,
                                        headers={"Accept": "application/json"})
            except requests.RequestException as retry_exc:
                raise YarnApiError("GET %s failed: %s" % (url, retry_exc))
        except requests.RequestException as exc:
            raise YarnApiError("GET %s failed: %s" % (url, exc))
        if response.status_code == 404:
            return None
        if response.status_code >= 400:
            raise YarnApiError("GET %s returned HTTP %s: %s" % (url, response.status_code,
                                                               (response.text or "")[:300]))
        try:
            return response.json()
        except ValueError as exc:
            # standby RMs answer with an HTML redirect page instead of JSON
            raise YarnApiError("GET %s did not return JSON (standby ResourceManager?): %s" % (url, exc))

    @property
    def insecure_fallback_used(self):
        return self._insecure_used

    # ------------------------------------------------------------------------------------
    # applications
    # ------------------------------------------------------------------------------------
    def get_app(self, app_id):
        """Summary of one application or ``None`` when the RM no longer knows it."""
        if not app_id:
            return None
        payload = self.get_json("apps/%s" % app_id)
        if not payload or "app" not in payload:
            return None
        return summarize_app(payload["app"])

    def list_apps(self, queue=None, states=None, started_after=None, user=None, application_types="SPARK",
                  limit=None):
        """Applications matching the filters (RM side filtering), newest first."""
        params = OrderedDict()
        if queue:
            params["queue"] = queue
        if states:
            params["states"] = ",".join(states)
        if user:
            params["user"] = user
        if application_types:
            params["applicationTypes"] = application_types
        if started_after is not None:
            if isinstance(started_after, datetime.datetime):
                params["startedTimeBegin"] = int((started_after - EPOCH).total_seconds() * 1000)
            else:
                params["startedTimeBegin"] = int(started_after)
        if limit:
            params["limit"] = int(limit)
        payload = self.get_json("apps", params) or {}
        apps = ((payload.get("apps") or {}).get("app")) or []
        summaries = [summarize_app(app) for app in apps]
        summaries.sort(key=lambda a: a.get("startedTime") or 0, reverse=True)
        return summaries

    def running_apps(self, queue=None):
        return self.list_apps(queue=queue, states=["RUNNING"])

    def long_running_apps(self, queue=None, threshold_minutes=240):
        """Running applications older than ``threshold_minutes``."""
        return [app for app in self.running_apps(queue) if app["elapsed_minutes"] >= threshold_minutes]

    def app_resource_usage(self, app_id):
        """``{"memory_gb_hours", "vcore_hours", "elapsed_minutes", "state", "final_status"}`` or None."""
        app = self.get_app(app_id)
        if app is None:
            return None
        return OrderedDict([("app_id", app_id), ("state", app["state"]), ("final_status", app["finalStatus"]),
                            ("elapsed_minutes", app["elapsed_minutes"]),
                            ("memory_gb_hours", app["memory_gb_hours"]), ("vcore_hours", app["vcore_hours"]),
                            ("queue", app["queue"])])

    def find_apps_by_name(self, name_prefix, states=None, queue=None):
        """Applications whose name starts with ``name_prefix`` (e.g. ``synthmart-prod-build_fact_sales``)."""
        return [app for app in self.list_apps(queue=queue, states=states)
                if str(app.get("name") or "").startswith(name_prefix)]

    # ------------------------------------------------------------------------------------
    # queues
    # ------------------------------------------------------------------------------------
    def queue_metrics(self):
        """``{queue path: {capacity, used_capacity, max_capacity, num_applications, pending}}``.

        Works for the Fair Scheduler (CDH default) and the Capacity Scheduler layouts.
        """
        payload = self.get_json("scheduler") or {}
        info = (payload.get("scheduler") or {}).get("schedulerInfo") or {}
        queues = OrderedDict()

        def walk(node):
            name = node.get("queueName")
            if name:
                used = node.get("usedResources") or {}
                max_res = node.get("maxResources") or {}
                if "absoluteCapacity" in node:   # capacity scheduler
                    capacity = node.get("absoluteCapacity")
                    used_capacity = node.get("absoluteUsedCapacity")
                    max_capacity = node.get("absoluteMaxCapacity")
                else:                            # fair scheduler
                    max_memory = float(max_res.get("memory") or 0)
                    used_memory = float(used.get("memory") or 0)
                    capacity = node.get("steadyFairResources", {}).get("memory")
                    used_capacity = round(100.0 * used_memory / max_memory, 2) if max_memory else None
                    max_capacity = max_memory or None
                queues[name] = OrderedDict([
                    ("capacity", capacity), ("used_capacity", used_capacity), ("max_capacity", max_capacity),
                    ("num_applications", node.get("numActiveApps", node.get("numApplications"))),
                    ("pending", node.get("numPendingApps", node.get("numPendingApplications"))),
                ])
            children = node.get("childQueues") or node.get("queues") or {}
            if isinstance(children, dict):
                children = children.get("queue") or []
            for child in children:
                walk(child)

        walk(info.get("rootQueue") or info)
        return queues

    def queue_headroom_pct(self, queue):
        """Unused share of ``queue`` in percent (None when unknown)."""
        metrics = self.queue_metrics().get(queue)
        if not metrics or metrics.get("used_capacity") is None:
            return None
        return round(max(0.0, 100.0 - float(metrics["used_capacity"])), 2)

    def cluster_metrics(self):
        payload = self.get_json("metrics") or {}
        return payload.get("clusterMetrics") or {}
