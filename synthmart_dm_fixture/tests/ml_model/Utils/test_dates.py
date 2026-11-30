import pytest

from synthmart.ml_model.Utils import dates as d


def test_to_period():
    assert d.to_period("2025-07-27") == "202507"


@pytest.mark.parametrize("p,n,exp", [("202507", 1, "202506"), ("202501", 1, "202412"), ("202507", 7, "202412"),
                                     ("202507", 0, "202507"), ("202503", 15, "202312")])
def test_prior_period(p, n, exp):
    assert d.prior_period(p, n) == exp


def test_periods_back():
    assert d.periods_back("202502", 3) == ["202502", "202501", "202412"]


@pytest.mark.parametrize("p,exp", [("202502", "2025-02-28"), ("202402", "2024-02-29"), ("202507", "2025-07-31")])
def test_month_end(p, exp):
    assert d.month_end(p) == exp


@pytest.mark.parametrize("p,exp", [("202507", "2025-07-27"), ("202506", "2025-06-29"), ("202505", "2025-05-25"),
                                   ("202508", "2025-08-31")])
def test_last_sunday(p, exp):
    assert d.last_sunday(p) == exp


def test_run_dates_for_matches_config():
    from synthmart.ml_model.config import spark_model_config
    periods = [x[:4] + x[5:7] for x in spark_model_config.dates]
    assert d.run_dates_for(periods) == spark_model_config.dates


@pytest.mark.parametrize("s,ok", [("2025-07-27", True), ("2025-02-30", False), ("20250727", False), (None, False)])
def test_is_valid_run_date(s, ok):
    assert d.is_valid_run_date(s) is ok


def test_prior_period_round_trip_with_label_builder():
    pytest.importorskip("pyspark")
    from synthmart.ml_model.features.label_builder import _next_period
    for p in ["202501", "202507", "202512"]:
        for n in (1, 3, 13):
            assert d.prior_period(_next_period(p, n), n) == p


def test_periods_back_length_and_order():
    out = d.periods_back("202507", 12)
    assert len(out) == 12
    assert out == sorted(out, reverse=True)
    assert out[-1] == "202408"


def test_month_end_december():
    assert d.month_end("202412") == "2024-12-31"
