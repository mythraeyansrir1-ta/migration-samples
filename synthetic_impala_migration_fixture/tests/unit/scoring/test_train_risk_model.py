import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.scoring import train_risk_model as trm  # noqa: E402


def test_dates_and_version():
    assert trm.training_feature_date("2024-03-31") == "2024-01-01"
    assert trm.model_version("2024-03-31") == "v20240331"
    assert trm.OUTPUTS == ["/user/analytics/models/risk_pd"]
    assert tn.FEAT_STORE_WIDE in trm.INPUTS


def test_build_labels(spark):
    snap = spark.createDataFrame([(1, 0, "2024-02-01"), (1, 45, "2024-03-01"), (2, 10, "2024-03-01"),
                                  (3, 90, "2023-12-01")],
                                 "customer_sk BIGINT, days_past_due INT, snapshot_date STRING")
    labels = {r.customer_sk: r.label for r in trm.build_labels(snap, "2024-01-01", "2024-03-31").collect()}
    assert labels == {1: 1.0, 2: 0.0}


def test_pipeline_stages():
    stages = trm.build_pipeline().getStages()
    assert stages[-1].getRegParam() == 0.01
