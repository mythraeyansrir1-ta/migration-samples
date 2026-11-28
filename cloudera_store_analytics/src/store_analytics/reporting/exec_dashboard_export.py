"""
Executive KPI dashboard export (``report_exec_dashboard``) and Tableau extract refresh
(``report_tableau_refresh``).

ExecDashboardExportJob
----------------------
Reads the KPI scorecard of the latest report date, publishes it as a JSON snapshot to the
dashboard API (``dashboard.api_url``, bearer token resolved from ``dashboard.token_alias``),
keeps a copy under ``/data/synthmart/exports/exec_dashboard/<yyyymmdd>/`` and mails the
leadership scorecard.

The scorecard rows come from the Impala view ``synth_mart.v_exec_kpi_latest`` (RED-first
``status_sort`` for the tiles).  Impala cannot return complex types, so the view has no
``kpi_detail`` map: the detail is always read from ``synth_mart.exec_kpi_dashboard`` itself,
partition ``report_dt`` = the view's report date, and joined on
(kpi_group, kpi_name, region_cd, channel).  With ``engine: spark`` (dev) the scorecard is also
taken from the table and ``status_sort`` computed here.

TableauExtractRefreshJob
------------------------
Triggers the extract refresh of the Tableau data sources built on the KPI mart once the day's
partition exists: personal-access-token sign-in, data source lookup by name, refresh job,
polling until the job finishes.  The token secret comes from ``tableau.token_alias`` through
common.secrets; the session token Tableau returns travels in the ``X-Tableau-Auth`` header.
"""
import json
import time
from collections import OrderedDict

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import compact, parse_date, utc_now
from store_analytics.common.exceptions import ConfigError, ExternalCommandError, JobExecutionError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.secrets import get_password, is_placeholder
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.report_base import ReportJob
from store_analytics.reporting.report_formatter import json_value, table_from_records

#: Name of the HTTP header carrying the Tableau REST session token.
API_KEY_HEADER_NAME = "X-Tableau-Auth"
DASHBOARD_SNAPSHOT_PATH = "/kpi-snapshots"
KPI_KEY = ("kpi_group", "kpi_name", "region_cd", "channel")
SCORECARD_COLUMNS = ("kpi_group", "kpi_name", "region_cd", "channel", "kpi_value", "kpi_value_ly", "kpi_target",
                     "variance_to_target_pct", "yoy_change_pct", "status_rag", "status_sort", "report_dt")
NUMERIC_COLUMNS = ("kpi_value", "kpi_value_ly", "kpi_target", "variance_to_target_pct", "yoy_change_pct",
                   "status_sort")
STATUS_SORT = {"RED": 1, "AMBER": 2, "GREEN": 3}
DEFAULT_HTTP_TIMEOUT = 30
DEFAULT_HTTP_ATTEMPTS = 3
TABLEAU_POLL_SECONDS = 20
TABLEAU_MAX_WAIT_SECONDS = 2700
TABLEAU_FINISH_CODES = {0: "SUCCESS", 1: "FAILED", 2: "CANCELLED"}


def _number(value):
    if value in (None, "", "NULL"):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _http_session():
    import requests
    return requests.Session()


class ExecDashboardExportJob(ReportJob):
    """Publish the executive KPI scorecard to the dashboard API, HDFS and e-mail."""

    job_name = "report_exec_dashboard"
    pipeline = "exec_kpi"
    report_name = "exec_dashboard"
    input_tables = (Tables.V_EXEC_KPI_LATEST, Tables.MART_EXEC_KPI_DASHBOARD)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/exec_dashboard", "https://dash-api.synthmart.example/v1/kpi-snapshots")

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(ExecDashboardExportJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.http = None
        self.snapshot = None

    # ------------------------------------------------------------------------------------
    # scorecard
    # ------------------------------------------------------------------------------------
    def scorecard_rows(self):
        """Latest scorecard rows (dicts with SCORECARD_COLUMNS), RED first."""
        if self.engine == "impala":
            rows = self.query_impala(Tables.V_EXEC_KPI_LATEST, SCORECARD_COLUMNS,
                                     order_by=["status_sort", "kpi_group", "kpi_name", "region_cd", "channel"])
            for row in rows:
                for column in NUMERIC_COLUMNS:
                    row[column] = _number(row.get(column))
                row["status_sort"] = int(row["status_sort"]) if row.get("status_sort") is not None else 9
            return rows
        report_dt = self.latest_partition_value(Tables.MART_EXEC_KPI_DASHBOARD, "report_dt")
        if report_dt is None:
            return []
        frame = self.read_table(Tables.MART_EXEC_KPI_DASHBOARD, self.partition_filter("report_dt", report_dt))
        rows = []
        for row in frame.drop("kpi_detail", "load_ts").collect():
            record = row.asDict()
            record["status_sort"] = STATUS_SORT.get(record.get("status_rag"), 9)
            rows.append(dict((c, record.get(c)) for c in SCORECARD_COLUMNS))
        rows.sort(key=lambda r: (r["status_sort"], r["kpi_group"] or "", r["kpi_name"] or "", r["region_cd"] or "",
                                 r["channel"] or ""))
        return rows

    def kpi_details(self, report_dt):
        """``{KPI key: kpi_detail map}`` from exec_kpi_dashboard (the view cannot carry the map)."""
        frame = self.read_table(Tables.MART_EXEC_KPI_DASHBOARD, self.partition_filter("report_dt", report_dt),
                                columns=list(KPI_KEY) + ["kpi_detail"])
        details = {}
        for row in frame.collect():
            details[tuple(row[c] for c in KPI_KEY)] = dict(row["kpi_detail"] or {})
        return details

    def check_freshness(self, report_dt):
        max_lag = int(self.option("max_lag_days", 1))
        lag = (self.run_date - parse_date(report_dt)).days
        if lag > max_lag:
            message = "latest KPI report_dt %s is %d day(s) older than %s" % (report_dt, lag, self.run_date_str)
            if self.option("fail_on_stale", True) and not self.param("force", False, cast=bool):
                raise JobExecutionError(message, job_name=self.job_name, run_id=self.run_id)
            self.logger.warning("%s; exporting anyway", message)
        return lag

    # ------------------------------------------------------------------------------------
    def build_report(self):
        rows = self.scorecard_rows()
        if not rows:
            return None
        report_dt = str(rows[0]["report_dt"])
        lag = self.check_freshness(report_dt)
        details = self.kpi_details(report_dt)
        missing = 0
        for row in rows:
            detail = details.get(tuple(row.get(c) for c in KPI_KEY))
            if detail is None:
                missing += 1
            row["kpi_detail"] = detail or {}
        if missing:
            self.logger.warning("%d scorecard row(s) without a kpi_detail row in %s", missing,
                                Tables.MART_EXEC_KPI_DASHBOARD)
        self.snapshot = self.build_snapshot(rows, report_dt)
        document = self.new_document(subtitle="KPI report date %s" % report_dt)
        document.metadata.update({"report_dt": report_dt, "lag_days": lag, "detail_missing": missing})
        chain = [r for r in rows if r.get("region_cd") == "ALL" and r.get("channel") == "ALL"]
        for row in chain[:8]:
            document.add_kpi(row["kpi_name"], row.get("kpi_value"), "decimal", status=row.get("status_rag"),
                             detail="target %s" % ("-" if row.get("kpi_target") is None else round(row["kpi_target"], 2)))
        formats = {"kpi_value": "decimal", "kpi_value_ly": "decimal", "kpi_target": "decimal",
                   "variance_to_target_pct": "pct", "yoy_change_pct": "pct", "status_rag": "rag"}
        columns = ("kpi_group", "kpi_name", "region_cd", "channel", "kpi_value", "kpi_value_ly", "kpi_target",
                   "variance_to_target_pct", "yoy_change_pct", "status_rag")
        document.add_table(table_from_records("chain_scorecard", "Chain scorecard", chain, columns=columns,
                                              column_formats=formats))
        red = [dict(r, detail=", ".join("%s=%s" % kv for kv in sorted(r["kpi_detail"].items())))
               for r in rows if r.get("status_rag") == "RED"]
        document.add_table(table_from_records("red_kpis", "KPIs in RED", red, columns=columns + ("detail",),
                                              column_formats=formats))
        regional = [r for r in rows if r.get("region_cd") != "ALL"]
        document.add_table(table_from_records("regional_scorecard", "Regions and channels", regional,
                                              columns=columns, column_formats=formats))
        return document

    def build_snapshot(self, rows, report_dt):
        groups = OrderedDict()
        for row in rows:
            groups.setdefault(row["kpi_group"], []).append(OrderedDict(
                [(k, json_value(row.get(k))) for k in SCORECARD_COLUMNS if k not in ("report_dt",)]
                + [("kpi_detail", dict(row.get("kpi_detail") or {}))]))
        counts = OrderedDict((status, sum(1 for r in rows if r.get("status_rag") == status))
                             for status in ("RED", "AMBER", "GREEN"))
        return OrderedDict([
            ("snapshot_id", "%s-%s" % (self.report_name, compact(parse_date(report_dt)))),
            ("report_dt", report_dt),
            ("generated_ts", utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")),
            ("env", self.env),
            ("source", Tables.MART_EXEC_KPI_DASHBOARD),
            ("status_counts", counts),
            ("groups", groups),
        ])

    # ------------------------------------------------------------------------------------
    def execute(self):
        metrics = super(ExecDashboardExportJob, self).execute()
        if metrics.get("status") == "SKIPPED" or self.snapshot is None:
            return metrics
        if self.export_enabled():
            metrics["snapshot_path"] = self.write_snapshot()
        if self.param("publish_api", self.option("publish_api", True), cast=bool):
            try:
                metrics["api_status"] = self.publish_snapshot()
            except (ExternalCommandError, ConfigError) as exc:
                self.logger.error("Dashboard API publish failed: %s", exc)
                metrics["status"] = STATUS_PARTIAL
                metrics["partial_reason"] = "dashboard API: %s" % exc
        metrics["kpi_rows"] = sum(len(v) for v in self.snapshot["groups"].values())
        metrics["red_kpis"] = self.snapshot["status_counts"]["RED"]
        return metrics

    def write_snapshot(self):
        from store_analytics.common.hdfs_utils import HdfsClient
        path = "%s/kpi_snapshot.json" % self.export_dir().rstrip("/")
        HdfsClient(self.config, dry_run=self.dry_run).write_text(path, json.dumps(self.snapshot, indent=2))
        return path

    def publish_snapshot(self):
        api_url = self.config.get("dashboard.api_url")
        if not api_url:
            raise ConfigError("dashboard.api_url is not configured", key="dashboard.api_url")
        token = get_password(self.config.get("dashboard.token_alias") or "dashboard.api.token", config=self.config)
        if is_placeholder(token) and self.env == "prod":
            raise ConfigError("dashboard API token alias resolves to a placeholder", key="dashboard.token_alias")
        url = api_url.rstrip("/") + DASHBOARD_SNAPSHOT_PATH
        if self.dry_run:
            self.logger.info("[dry-run] would POST %d KPI groups to %s", len(self.snapshot["groups"]), url)
            return "dry-run"
        session = self.http or _http_session()
        headers = {"Authorization": "Bearer %s" % token, "Content-Type": "application/json",
                   "X-Snapshot-Id": self.snapshot["snapshot_id"]}
        timeout = float(self.config.get("dashboard.timeout_seconds") or DEFAULT_HTTP_TIMEOUT)
        verify = self.config.get("dashboard.ca_bundle") or True
        last = None
        for attempt in range(1, DEFAULT_HTTP_ATTEMPTS + 1):
            try:
                response = session.post(url, data=json.dumps(self.snapshot), headers=headers, timeout=timeout,
                                        verify=verify)
            except Exception as exc:  # requests.ConnectionError / Timeout
                last = "connection error: %s" % type(exc).__name__
            else:
                if response.status_code in (200, 201, 202, 204):
                    self.logger.info("Dashboard API accepted snapshot %s (%s)", self.snapshot["snapshot_id"],
                                     response.status_code)
                    return response.status_code
                if response.status_code == 409:
                    self.logger.info("Snapshot %s already published", self.snapshot["snapshot_id"])
                    return response.status_code
                last = "HTTP %s" % response.status_code
                if response.status_code < 500:
                    break
            if attempt < DEFAULT_HTTP_ATTEMPTS:
                time.sleep(5 * attempt)
        raise ExternalCommandError("dashboard API rejected the snapshot: %s" % last, cmd=["POST", url])


# ===========================================================================================
# Tableau
# ===========================================================================================
class TableauClient(object):
    """Minimal Tableau Server REST client (sign-in with a personal access token)."""

    def __init__(self, server_url, api_version, site, token_name, token_secret, session=None,
                 timeout=DEFAULT_HTTP_TIMEOUT, verify=True):
        self.base = "%s/api/%s" % (server_url.rstrip("/"), api_version)
        self.site = site
        self.token_name = token_name
        self.token_secret = token_secret
        self.session = session or _http_session()
        self.timeout = timeout
        self.verify = verify
        self.auth_token = None
        self.site_id = None

    def _headers(self):
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if self.auth_token:
            headers[API_KEY_HEADER_NAME] = self.auth_token
        return headers

    def _call(self, method, path, payload=None, expected=(200, 201, 202, 204)):
        url = self.base + path
        response = self.session.request(method, url, data=json.dumps(payload) if payload is not None else None,
                                        headers=self._headers(), timeout=self.timeout, verify=self.verify)
        if response.status_code not in expected:
            raise ExternalCommandError("Tableau %s %s returned %s" % (method, path, response.status_code),
                                       cmd=[method, url], returncode=response.status_code,
                                       stderr=(response.text or "")[:500])
        return response.json() if response.text else {}

    def sign_in(self):
        body = {"credentials": {"personalAccessTokenName": self.token_name,
                                "personalAccessTokenSecret": self.token_secret,
                                "site": {"contentUrl": self.site}}}
        credentials = self._call("POST", "/auth/signin", body)["credentials"]
        self.auth_token = credentials["token"]
        self.site_id = credentials["site"]["id"]
        return self.site_id

    def sign_out(self):
        if not self.auth_token:
            return
        try:
            self._call("POST", "/auth/signout", expected=(200, 204))
        finally:
            self.auth_token = None

    def find_datasource(self, name):
        payload = self._call("GET", "/sites/%s/datasources?filter=name:eq:%s" % (self.site_id, name))
        sources = (payload.get("datasources") or {}).get("datasource") or []
        matches = [s for s in sources if s.get("name") == name]
        if not matches:
            raise ConfigError("Tableau data source %r not found on site %s" % (name, self.site),
                              key="reports.exec_dashboard.tableau_datasources")
        return matches[0]["id"]

    def refresh_datasource(self, datasource_id):
        payload = self._call("POST", "/sites/%s/datasources/%s/refresh" % (self.site_id, datasource_id), {})
        return payload["job"]["id"]

    def job_status(self, job_id):
        job = self._call("GET", "/sites/%s/jobs/%s" % (self.site_id, job_id))["job"]
        code = job.get("finishCode")
        return TABLEAU_FINISH_CODES.get(int(code), "UNKNOWN") if code not in (None, "") else "RUNNING"

    def wait_for_job(self, job_id, poll_seconds=TABLEAU_POLL_SECONDS, max_wait_seconds=TABLEAU_MAX_WAIT_SECONDS,
                     sleep=time.sleep):
        waited = 0
        while True:
            status = self.job_status(job_id)
            if status != "RUNNING":
                return status
            if waited >= max_wait_seconds:
                return "TIMEOUT"
            sleep(poll_seconds)
            waited += poll_seconds


class TableauExtractRefreshJob(SparkJob):
    """Refresh the Tableau extracts of the executive KPI data sources."""

    job_name = "report_tableau_refresh"
    pipeline = "exec_kpi"
    input_tables = (Tables.MART_EXEC_KPI_DASHBOARD,)
    output_tables = ()
    output_paths = ("tableau:retail/SynthMart Executive KPIs",)
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(TableauExtractRefreshJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.http = None
        self.sleep = time.sleep

    def datasources(self):
        names = self.param("datasources", cast=list) or \
            self.config.get_list("reports.exec_dashboard.tableau_datasources", None) or []
        if not names:
            raise ConfigError("no Tableau data sources configured", key="reports.exec_dashboard.tableau_datasources")
        return names

    def build_client(self):
        section = self.config.get("tableau") or {}
        missing = [k for k in ("server_url", "api_version", "site", "token_name", "token_alias") if not section.get(k)]
        if missing:
            raise ConfigError("tableau section lacks %s" % ", ".join(missing), key="tableau")
        secret = get_password(section["token_alias"], config=self.config)
        return TableauClient(section["server_url"], section["api_version"], section["site"], section["token_name"],
                             secret, session=self.http, timeout=float(section.get("timeout_seconds") or 30),
                             verify=section.get("ca_bundle") or True)

    def pre_checks(self):
        super(TableauExtractRefreshJob, self).pre_checks()
        if not self.param("force", False, cast=bool):
            self.assert_partition_has_data(Tables.MART_EXEC_KPI_DASHBOARD, "report_dt")

    def execute(self):
        names = self.datasources()
        if self.dry_run:
            self.logger.info("[dry-run] would refresh Tableau data sources %s", ", ".join(names))
            return {"datasources": len(names), "refreshed": 0}
        client = self.build_client()
        results = OrderedDict()
        client.sign_in()
        try:
            for name in names:
                try:
                    job_id = client.refresh_datasource(client.find_datasource(name))
                    if self.param("wait", True, cast=bool):
                        results[name] = client.wait_for_job(
                            job_id, max_wait_seconds=int(self.param("max_wait_seconds", TABLEAU_MAX_WAIT_SECONDS,
                                                                    cast=int)), sleep=self.sleep)
                    else:
                        results[name] = "SUBMITTED"
                except (ExternalCommandError, ConfigError) as exc:
                    self.logger.error("Refresh of %s failed: %s", name, exc)
                    results[name] = "ERROR"
        finally:
            client.sign_out()
        failed = [n for n, s in results.items() if s not in ("SUCCESS", "SUBMITTED")]
        metrics = OrderedDict([("datasources", len(names)), ("refreshed", len(names) - len(failed))])
        metrics.update(("refresh.%s" % n, s) for n, s in results.items())
        if failed and len(failed) == len(names):
            raise JobExecutionError("no Tableau extract refreshed: %s" % ", ".join(
                "%s=%s" % (n, results[n]) for n in failed), job_name=self.job_name, run_id=self.run_id)
        if failed:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "failed: %s" % ", ".join(failed)
        return metrics


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "tableau":
        sys.exit(TableauExtractRefreshJob.main(sys.argv[2:]))
    sys.exit(ExecDashboardExportJob.main())
