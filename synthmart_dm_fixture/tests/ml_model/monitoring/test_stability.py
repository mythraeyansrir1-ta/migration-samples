import math

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("numpy")
pytest.importorskip("matplotlib")   # stability imports pyplot at module level
pytest.importorskip("scipy")

from synthmart.ml_model.monitoring import stability as st
from synthmart.ml_model import config


@pytest.mark.parametrize("v,exp", [(None, "NA"), (float("nan"), "NA"), (0.01, "OK"), (config.PSI_WARN, "WARN"),
                                   (0.2, "WARN"), (config.PSI_ALERT, "ALERT"), (1.5, "ALERT")])
def test_status(v, exp):
    assert st.status(v) == exp


def test_edges_to_labels():
    labels = st.edges_to_labels([-math.inf, 0.5, 1.0, math.inf])
    assert labels == ["[-inf, 0.50)", "[0.50, 1.00)", "[1.00, inf)"]


def test_contribution_table_sorted():
    rows = st.contribution_table("score", [-math.inf, 0.5, math.inf], [0.5, 0.5], [0.1, 0.9])
    assert rows[0][6] >= rows[1][6]
    assert len(rows) == 2


def test_bin_shares(spark):
    df = spark.createDataFrame([(0.1,), (0.2,), (0.6,), (None,)], "score double")
    shares = st.bin_shares(df, "score", [-math.inf, 0.5, math.inf])
    assert shares == [0.5, 0.5]


def test_baseline_edges(spark):
    df = spark.createDataFrame([(float(i),) for i in range(100)], "x double")
    edges = st.baseline_edges(df, "x", n_bins=4)
    assert edges[0] == -math.inf and edges[-1] == math.inf
    assert len(edges) == 5


def test_stability_summary():
    txt = st.stability_summary(0.3, [("a", 0.1, "WARN"), ("b", 0.4, "ALERT")])
    assert txt.startswith("score PSI 0.300 (ALERT)")
    assert "b=0.400" in txt


def test_udf_jar_on_nameservice():
    assert "synthns" in st.UDF_JAR
    assert st.UDF_JAR.endswith(".jar")
