import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_model_metrics as rmm


def _metrics(rows):
    return pd.DataFrame(rows, columns=["model_nm", "model_version", "metric_nm", "metric_val"])


def _full(model, version, auc=0.8):
    return [(model, version, m, v) for m, v in
            [("AUC", auc), ("precision", 0.6), ("recall", 0.5), ("f1", 0.55), ("accuracy", 0.9)]]


def test_complete_metrics_no_problems():
    assert rmm.pandas_checks(_metrics(_full("attrition_gbt", "v3.2"))) == []


def test_missing_metric_reported():
    rows = [r for r in _full("attrition_gbt", "v3.2") if r[2] != "recall"]
    problems = rmm.pandas_checks(_metrics(rows))
    assert len(problems) == 1
    assert "missing ['recall']" in problems[0]


def test_out_of_range():
    problems = rmm.pandas_checks(_metrics(_full("attrition_gbt", "v3.2", auc=0.42)))
    assert problems == ["attrition_gbt v3.2 AUC=0.42 out of range"]


def test_compare_versions():
    pdf = _metrics(_full("m", "v1", 0.7) + _full("m", "v2", 0.75))
    wide = rmm.compare_versions(pdf)
    assert list(wide.columns) == ["v1", "v2"]
    assert wide.loc["m", "v2"] == 0.75


def test_compare_versions_no_auc():
    pdf = _metrics([("m", "v1", "f1", 0.3)])
    assert rmm.compare_versions(pdf).empty


def test_required_metrics_have_ranges():
    assert set(rmm.REQUIRED_METRICS) <= set(rmm.METRIC_RANGES)
