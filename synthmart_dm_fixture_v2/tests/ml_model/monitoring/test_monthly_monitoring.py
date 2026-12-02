import pytest

pytest.importorskip("pyspark")
pytest.importorskip("matplotlib")   # module imports pyplot for the trend chart

from synthmart.ml_model.monitoring import monthly_monitoring as mm


def test_monitor_path():
    assert mm.monitor_path("2025-07-27", "202507") == "/tables/SYNTH_MART/MONITOR/FD_MONITOR_2025-07-27/202507.parquet"


def test_scored_run_date_three_months_back():
    assert mm.scored_run_date("2025-07-27") == "2025-04-27"


def test_alerts():
    assert mm.alerts({"auc": 0.8, "ks": 0.4, "top_decile_lift": 3.0}) == []
    out = mm.alerts({"auc": 0.6, "ks": None, "top_decile_lift": 1.5})
    assert len(out) == 2


def test_metrics_rows_skip_none():
    rows = mm.metrics_rows({"auc": 0.8, "ks": None}, "v3.2", "2025-07-27")
    assert rows == [(mm.cfg.model_nm, "v3.2", "auc", 0.8, "2025-07-27")]


@pytest.fixture
def scored(spark):
    rows = [(0.9, 1, 1), (0.8, 1, 2), (0.7, 0, 3), (0.3, 1, 8), (0.2, 0, 9), (0.1, 0, 10)]
    return spark.createDataFrame(rows, "score double, actual int, score_decile int")


def test_auc_rank_sum(scored):
    # 9 pos/neg pairs, 8 ordered correctly
    assert mm.auc_rank_sum(scored) == pytest.approx(8 / 9.0)


def test_ks_spark(scored):
    assert mm.ks_spark(scored) == pytest.approx(2 / 3.0)


def test_capture_rate(scored):
    assert mm.capture_rate(scored) == pytest.approx(2 / 3.0)


def test_brier(scored):
    assert 0 < mm.brier_score(scored) < 0.25
