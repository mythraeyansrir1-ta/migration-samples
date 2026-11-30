import pytest

pytest.importorskip("pyspark")

from synthmart.ml_model.training import train_ovr as ovr


def test_class_names():
    assert ovr.CLASS_NAMES == {0: "low", 1: "core", 2: "high", 3: "top"}


def test_ovr_features_in_model_input():
    from synthmart.ml_model.config import spark_model_config
    assert set(ovr.OVR_FEATURES) <= set(spark_model_config.feature_cols) | set(spark_model_config.categorical_cols)


def test_add_value_label(spark):
    df = spark.createDataFrame([(c, v) for c, v in [("A", 10.0), ("B", 100.0), ("C", 500.0), ("D", 5000.0)]],
                               ["cust_id", "total_rev_12m"])
    out = {r["cust_id"]: r[ovr.VALUE_LABEL] for r in ovr.add_value_label(df, (50.0, 200.0, 1000.0)).take(10)}
    assert out == {"A": 0.0, "B": 1.0, "C": 2.0, "D": 3.0}


def test_class_weights(spark):
    df = spark.createDataFrame([(0.0,), (0.0,), (0.0,), (3.0,)], [ovr.VALUE_LABEL])
    w = ovr.class_weights(df)
    # 4 rows / (4 classes * count)
    assert w[0] == pytest.approx(1 / 3.0, abs=1e-3)
    assert w[3] == 1.0
    assert w[1] == 1.0   # empty class counts as 1


def test_metric_dir():
    assert ovr.METRIC_DIR == "output/metrics"
