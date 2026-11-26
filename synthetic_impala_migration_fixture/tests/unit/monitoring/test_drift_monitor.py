import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.monitoring import drift_monitor as dm  # noqa: E402


def test_contract_and_features():
    assert dm.OUTPUTS == [tn.AUDIT_MODEL_MONITORING_METRICS]
    assert set(dm.MONITORED_FEATURES) <= set(column_names(tn.FEAT_STORE_WIDE))


def test_metric_rows_match_audit_layout():
    rows = dm.metric_rows("risk_pd", "v3", [("psi_x", 0.1)], "2024-03-31")
    assert rows == [("risk_pd", "v3", "psi_x", 0.1, "ALL", "2024-03-31")]
    assert len(rows[0]) == len(column_names(tn.AUDIT_MODEL_MONITORING_METRICS))


def test_sample_values_is_repeatable(spark):
    df = spark.range(0, 2000).withColumnRenamed("id", "x")
    first = dm.sample_values(df, "x", fraction=0.05)
    assert first == dm.sample_values(df, "x", fraction=0.05)
    assert 0 < len(first) < 2000
