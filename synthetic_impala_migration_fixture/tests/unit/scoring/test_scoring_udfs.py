"""scoring_udfs.py uses the Spark 2.4 PandasUDFType API at import time."""

import pytest

pytest.importorskip("pyspark")
pd = pytest.importorskip("pandas")
pytest.importorskip("pyarrow")

try:
    from synthmart.scoring import scoring_udfs as su
except ImportError as err:
    pytest.skip("PandasUDFType API not available: %s" % err, allow_module_level=True)


def test_logistic_series():
    out = su.logistic_series(pd.Series([0.0, 100.0]).values)
    assert out[0] == 0.5 and out[1] == pytest.approx(1.0)


def test_percentile_within_group():
    pdf = pd.DataFrame({"customer_sk": [1, 2, 3], "segment": ["X"] * 3, "score": [0.1, 0.3, 0.2]})
    out = su.percentile_within_group(pdf)
    assert list(out.columns) == ["customer_sk", "segment", "score", "score_pct"]
    assert out.set_index("customer_sk")["score_pct"].to_dict() == pytest.approx({1: 1 / 3., 2: 1.0, 3: 2 / 3.})
