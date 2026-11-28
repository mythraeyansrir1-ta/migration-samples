"""Tests for store_analytics.monitoring.yarn_app_monitor (HTTP faked with FakeRequestsSession)."""
import datetime

import pytest
import requests

from sa_testkit.fakes import FakeRequestsSession, FakeResponse
from store_analytics.monitoring.yarn_app_monitor import YarnApiError, YarnAppMonitor, epoch_ms_to_datetime

RM = "https://yarn-rm.cdh.synthmart.example:8090"
APP_ID = "application_1705300000000_0042"

APP = {
    "id": APP_ID, "name": "synthmart-prod-build_fact_sales", "user": "svc_synthmart", "queue": "root.synthmart.etl",
    "state": "FINISHED", "finalStatus": "SUCCEEDED", "progress": 100.0, "applicationType": "SPARK",
    "startedTime": 1705377600000, "finishedTime": 1705381200000, "elapsedTime": 3600000,
    "memorySeconds": 7372800, "vcoreSeconds": 28800,
}
RUNNING = dict(APP, id="application_1705300000000_0050", name="synthmart-prod-feat_basket_affinity",
               queue="root.synthmart.heavy", state="RUNNING", finalStatus="UNDEFINED", elapsedTime=46800000,
               startedTime=1705420800000, finishedTime=0)


@pytest.fixture
def config(job_config):
    return job_config.with_overrides({"yarn.rm_url": RM, "yarn.allow_insecure_fallback": False,
                                      "yarn.ca_bundle": "/etc/pki/tls/certs/synthmart-ca-bundle.pem"})


@pytest.fixture
def http(monkeypatch):
    session = FakeRequestsSession()
    return session.install(monkeypatch)


def test_epoch_conversion():
    assert epoch_ms_to_datetime(1705377600000) == datetime.datetime(2024, 1, 16, 4, 0)
    assert epoch_ms_to_datetime(0) is None


def test_get_app_verifies_against_ca_bundle(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/apps/" + APP_ID, json_data={"app": APP})
    app = YarnAppMonitor(config).get_app(APP_ID)
    assert app["name"] == "synthmart-prod-build_fact_sales"
    assert app["elapsed_minutes"] == 60.0 and app["memory_gb_hours"] == 2.0 and app["vcore_hours"] == 8.0
    assert app["started_ts"] == datetime.datetime(2024, 1, 16, 4, 0)
    assert http.last_call.kwargs["verify"] == "/etc/pki/tls/certs/synthmart-ca-bundle.pem"
    assert http.last_call.kwargs["timeout"] == 30.0


def test_unknown_app_returns_none(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/apps/application_1_0001", status_code=404, text="not found")
    assert YarnAppMonitor(config).get_app("application_1_0001") is None
    assert YarnAppMonitor(config).get_app(None) is None


def test_list_apps_filters_and_sorts(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/apps", json_data={"apps": {"app": [APP, RUNNING]}})
    monitor = YarnAppMonitor(config)
    apps = monitor.list_apps(queue="root.synthmart.heavy", states=["RUNNING", "ACCEPTED"],
                             started_after=datetime.datetime(2024, 1, 16), limit=50)
    assert [a["id"] for a in apps] == [RUNNING["id"], APP_ID]
    params = http.last_call.kwargs["params"]
    assert params["queue"] == "root.synthmart.heavy" and params["states"] == "RUNNING,ACCEPTED"
    assert params["startedTimeBegin"] == 1705363200000 and params["applicationTypes"] == "SPARK"
    assert [a["id"] for a in monitor.long_running_apps(threshold_minutes=600)] == [RUNNING["id"]]
    assert [a["id"] for a in monitor.find_apps_by_name("synthmart-prod-build")] == [APP_ID]


def test_empty_app_list(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/apps", json_data={"apps": None})
    assert YarnAppMonitor(config).running_apps() == []


def test_resource_usage(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/apps/" + APP_ID, json_data={"app": APP})
    usage = YarnAppMonitor(config).app_resource_usage(APP_ID)
    assert usage["memory_gb_hours"] == 2.0 and usage["final_status"] == "SUCCEEDED"


def test_ssl_error_without_fallback_raises(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/apps/" + APP_ID, exc=requests.exceptions.SSLError("self signed"))
    with pytest.raises(YarnApiError):
        YarnAppMonitor(config).get_app(APP_ID)
    assert len(http.calls) == 1


def test_ssl_error_with_fallback_retries_unverified(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/apps/" + APP_ID, exc=requests.exceptions.SSLError("self signed"),
                      times=1)
    http.add_response("GET", RM + "/ws/v1/cluster/apps/" + APP_ID, json_data={"app": APP})
    monitor = YarnAppMonitor(config.with_overrides({"yarn.allow_insecure_fallback": True}))
    assert monitor.get_app(APP_ID)["id"] == APP_ID
    assert [c.kwargs["verify"] for c in http.calls] == ["/etc/pki/tls/certs/synthmart-ca-bundle.pem", False]
    assert monitor.insecure_fallback_used


def test_http_errors_and_non_json(config, http):
    http.add_response("GET", RM + "/ws/v1/cluster/metrics", status_code=503, text="standby")
    with pytest.raises(YarnApiError):
        YarnAppMonitor(config).cluster_metrics()
    http2 = FakeRequestsSession()
    http2.add_response("GET", RM + "/ws/v1/cluster/metrics", response=FakeResponse(200, text="<html>redirect</html>"))
    with pytest.raises(YarnApiError):
        YarnAppMonitor(config, session=http2).cluster_metrics()
    http3 = FakeRequestsSession()
    http3.add_response("GET", RM + "/ws/v1/cluster/metrics", exc=requests.exceptions.ConnectionError("refused"))
    with pytest.raises(YarnApiError):
        YarnAppMonitor(config, session=http3).cluster_metrics()


def test_fair_scheduler_queue_metrics(config, http):
    scheduler = {"scheduler": {"schedulerInfo": {"type": "fairScheduler", "rootQueue": {
        "queueName": "root", "maxResources": {"memory": 7864320}, "usedResources": {"memory": 3932160},
        "childQueues": {"queue": [
            {"queueName": "root.synthmart.heavy", "maxResources": {"memory": 5505024},
             "usedResources": {"memory": 4128768}, "numActiveApps": 2, "numPendingApps": 1},
            {"queueName": "root.synthmart.etl", "maxResources": {"memory": 2000000},
             "usedResources": {"memory": 500000}, "numActiveApps": 5, "numPendingApps": 0},
        ]}}}}}
    http.add_response("GET", RM + "/ws/v1/cluster/scheduler", json_data=scheduler)
    monitor = YarnAppMonitor(config)
    queues = monitor.queue_metrics()
    assert set(queues) == {"root", "root.synthmart.heavy", "root.synthmart.etl"}
    assert queues["root.synthmart.heavy"]["used_capacity"] == 75.0
    assert queues["root.synthmart.heavy"]["pending"] == 1
    assert monitor.queue_headroom_pct("root.synthmart.etl") == 75.0
    assert monitor.queue_headroom_pct("root.unknown") is None


def test_capacity_scheduler_queue_metrics(config, http):
    scheduler = {"scheduler": {"schedulerInfo": {"queueName": "root", "absoluteCapacity": 100.0,
                                                 "absoluteUsedCapacity": 40.0, "absoluteMaxCapacity": 100.0,
                                                 "queues": {"queue": [{"queueName": "heavy", "absoluteCapacity": 70.0,
                                                                       "absoluteUsedCapacity": 65.5,
                                                                       "absoluteMaxCapacity": 70.0,
                                                                       "numApplications": 3}]}}}}
    http.add_response("GET", RM + "/ws/v1/cluster/scheduler", json_data=scheduler)
    queues = YarnAppMonitor(config).queue_metrics()
    assert queues["heavy"]["used_capacity"] == 65.5 and queues["heavy"]["num_applications"] == 3
