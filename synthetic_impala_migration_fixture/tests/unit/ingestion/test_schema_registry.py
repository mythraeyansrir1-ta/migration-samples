import json

from synthmart.ingestion import schema_registry as sr

FIELDS = ["application_id", "customer_id", "product_code", "channel", "requested_amount",
          "submitted_ts", "decision", "decision_ts", "attributes"]


def _avsc(fields):
    return json.dumps({"type": "record", "name": "Application",
                       "fields": [{"name": f, "type": ["null", "string"]} for f in fields]})


def test_latest_version_and_url():
    assert sr.latest_version("applications") == "v3"
    assert sr.schema_url("applications") == "/data/landing/_schemas/application_v3.avsc"
    assert sr.schema_url("applications", "v2").endswith("application_v2.avsc")


def test_compatible_schema_has_no_problems():
    assert sr.compatibility_problems(_avsc(FIELDS), "applications") == []


def test_drift_is_reported_both_ways():
    problems = sr.compatibility_problems(_avsc(FIELDS[:-1] + ["channel_v2"]), "applications")
    assert "schema missing attributes" in problems
    assert "table missing channel_v2" in problems
