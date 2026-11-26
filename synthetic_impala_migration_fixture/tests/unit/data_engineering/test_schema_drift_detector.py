import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import TABLE_COLUMNS  # noqa: E402
from synthmart.data_engineering import schema_drift_detector as job  # noqa: E402


def test_normalize_type():
    assert job.normalize_type("INT") == "bigint"
    assert job.normalize_type("array<string>") == "array<string>"


def test_no_drift_for_inferred_equivalents():
    expected = [("customer_id", "STRING"), ("birth_year", "INT")]
    observed = [("customer_id", "string"), ("birth_year", "bigint")]
    assert job.diff_columns(expected, observed) == []


def test_reports_added_removed_and_changed():
    expected = [("a", "STRING"), ("b", "INT"), ("c", "DOUBLE")]
    observed = [("a", "string"), ("b", "string"), ("d", "boolean")]
    events = job.diff_columns(expected, observed)
    assert ("b", "TYPE_CHANGED", "INT", "string") in events
    assert ("c", "REMOVED", "DOUBLE", None) in events
    assert ("d", "ADDED", None, "boolean") in events


def test_feeds_are_json_raw_tables():
    for table, _ in job.JSON_FEEDS:
        assert table in TABLE_COLUMNS and table.startswith("synth_raw.")
    assert job.OUTPUTS == [tn.AUDIT_SCHEMA_DRIFT_EVENTS]
