"""Tests for store_analytics.analytics.statistical_utils."""
import math

import pytest

from store_analytics.analytics import statistical_utils as su

from sa_testkit.spark_helpers import create_df, rows_as_dicts


# -- input handling -------------------------------------------------------------------------
def test_clean_values_drops_missing_and_non_numeric():
    assert su.clean_values([1, None, float("nan"), "2.5", "x", float("inf"), True, 3]) == [1.0, 2.5, 3.0]
    assert su.clean_values(None) == []


def test_paired_values_requires_equal_length():
    assert su.paired_values([1, None, 3], [2, 2, None]) == [(1.0, 2.0)]
    with pytest.raises(ValueError):
        su.paired_values([1, 2, 3], [1, 2])


# -- descriptive statistics -----------------------------------------------------------------
def test_mean_variance_stddev():
    data = [2, 4, 4, 4, 5, 5, 7, 9]
    assert su.mean(data) == 5.0
    assert su.variance(data, ddof=0) == 4.0
    assert su.stddev(data, ddof=0) == 2.0
    assert su.stddev(data) == pytest.approx(2.13809, rel=1e-5)
    assert su.mean([]) is None
    assert su.variance([1]) is None


def test_coefficient_of_variation_edge_cases():
    assert su.coefficient_of_variation([10, 10, 10]) == 0.0
    assert su.coefficient_of_variation([0, 0, 0]) is None
    assert su.coefficient_of_variation([5]) is None
    assert su.coefficient_of_variation([1, 3]) == pytest.approx(math.sqrt(2) / 2)


def test_quantile_matches_linear_interpolation():
    data = [1, 2, 3, 4]
    assert su.quantile(data, 0.0) == 1
    assert su.quantile(data, 1.0) == 4
    assert su.quantile(data, 0.5) == 2.5
    assert su.quantile(data, 0.25) == pytest.approx(1.75)
    assert su.median([3, None, 1, 2]) == 2
    assert su.quantile([], 0.5) is None
    with pytest.raises(ValueError):
        su.quantile(data, 1.5)


def test_iqr_bounds_and_mad():
    low, high = su.iqr_bounds([1, 2, 3, 4, 5, 6, 7, 8, 100])
    assert low == pytest.approx(-3.0)
    assert high == pytest.approx(13.0)
    assert su.iqr_bounds([]) == (None, None)
    assert su.median_absolute_deviation([1, 2, 3, 4, 100]) == pytest.approx(1.4826)


def test_zscore_and_robust_zscore():
    assert su.zscore(12, 10, 2) == 1.0
    assert su.zscore(12, 10, 0) is None
    assert su.zscore(None, 10, 2) is None
    history = [10, 11, 9, 10, 10, 50]
    # the earlier spike does not drag the robust centre
    assert su.robust_zscore(30, history) > 10


def test_ewma_carries_level_over_gaps():
    smoothed = su.ewma([10, None, 20], alpha=0.5)
    assert smoothed == [10.0, 10.0, 15.0]
    with pytest.raises(ValueError):
        su.ewma([1, 2], alpha=0)


def test_linear_trend_perfect_and_degenerate():
    fit = su.linear_trend([3, 5, 7, 9])
    assert fit.slope == pytest.approx(2.0)
    assert fit.intercept == pytest.approx(3.0)
    assert fit.r_squared == pytest.approx(1.0)
    assert fit.n == 4
    assert su.linear_trend([5]) is None
    assert su.linear_trend([1, 2], xs=[3, 3]) is None
    flat = su.linear_trend([4, 4, 4])
    assert flat.slope == 0.0 and flat.r_squared == 1.0


def test_pearson_correlation():
    assert su.pearson_correlation([1, 2, 3], [2, 4, 6]) == pytest.approx(1.0)
    assert su.pearson_correlation([1, 2, 3], [3, 2, 1]) == pytest.approx(-1.0)
    assert su.pearson_correlation([1, 1, 1], [1, 2, 3]) is None


# -- proportions ----------------------------------------------------------------------------
def test_normal_cdf_and_wilson_interval():
    assert su.normal_cdf(0) == pytest.approx(0.5)
    assert su.normal_cdf(1.959964) == pytest.approx(0.975, abs=1e-4)
    low, high = su.wilson_interval(5, 100)
    assert 0.02 < low < 0.05 < high < 0.12
    assert su.wilson_interval(0, 0) == (None, None)
    low, high = su.wilson_interval(0, 10)
    assert low == 0.0 and high > 0


def test_binomial_zscore():
    assert su.binomial_zscore(20, 100, 0.10) == pytest.approx(10 / 3.0)
    assert su.binomial_zscore(1, 0, 0.10) is None
    assert su.binomial_zscore(1, 10, 0.0) is None


def test_two_proportion_ztest():
    z, p = su.two_proportion_ztest(30, 100, 10, 100)
    assert z > 3 and p < 0.001
    assert su.two_proportion_ztest(0, 10, 0, 10) == (None, None)


# -- forecast accuracy ----------------------------------------------------------------------
def test_accuracy_measures():
    actual = [10, 20, 0, 40]
    forecast = [12, 18, 3, 36]
    assert su.mean_absolute_error(actual, forecast) == pytest.approx(11 / 4.0)
    assert su.wape(actual, forecast) == pytest.approx(11 / 70.0 * 100)
    # the zero-sale week is excluded from MAPE
    assert su.mape(actual, forecast) == pytest.approx((0.2 + 0.1 + 0.1) / 3 * 100)
    assert su.forecast_bias_pct(actual, forecast) == pytest.approx((69 / 70.0 - 1) * 100)
    assert su.root_mean_squared_error([1, 1], [2, 0]) == pytest.approx(1.0)
    assert su.wape([0, 0], [1, 1]) is None


def test_evaluate_forecast_accuracy_shape_and_rounding():
    result = su.evaluate_forecast_accuracy([100, 120, 80, 90], [110, 115, 70, 95])
    assert set(result) == {"wape", "mape", "bias_pct", "n_obs"}
    assert result["n_obs"] == 4
    assert result["wape"] == round(30 / 390.0 * 100, 2)
    assert result["bias_pct"] == round((390 / 390.0 - 1) * 100, 2)
    extended = su.evaluate_forecast_accuracy([100, 120, 80, 90], [110, 115, 70, 95], extended=True)
    assert extended["mae"] == 7.5
    assert extended["rmse"] == round(math.sqrt((100 + 25 + 100 + 25) / 4.0), 2)


def test_evaluate_forecast_accuracy_accepts_pandas_series():
    pd = pytest.importorskip("pandas")
    actual = pd.Series([5.0, 6.0, None, 8.0])
    forecast = pd.Series([5.0, 7.0, 4.0, 6.0])
    result = su.evaluate_forecast_accuracy(actual, forecast)
    assert result["n_obs"] == 3
    assert result["wape"] == round(3 / 19.0 * 100, 2)


def test_evaluate_forecast_accuracy_needs_minimum_observations():
    result = su.evaluate_forecast_accuracy([1, 2], [1, 2])
    assert result == {"wape": None, "mape": None, "bias_pct": None, "n_obs": 2}


def test_accuracy_status_lower_is_better():
    assert su.accuracy_status(25.0, 28.0) == "GREEN"
    assert su.accuracy_status(29.0, 28.0) == "AMBER"
    assert su.accuracy_status(40.0, 28.0) == "RED"
    assert su.accuracy_status(None, 28.0) is None


# -- Spark helpers --------------------------------------------------------------------------
FORECAST_DDL = "category_cd STRING, week_start_dt STRING, actual DOUBLE, forecast DOUBLE"


def test_forecast_accuracy_by_group_respects_eval_window(spark):
    rows = [
        {"category_cd": "C1010", "week_start_dt": "2024-01-14", "actual": 100.0, "forecast": 90.0},
        {"category_cd": "C1010", "week_start_dt": "2024-01-07", "actual": 100.0, "forecast": 110.0},
        {"category_cd": "C1010", "week_start_dt": "2023-12-31", "actual": 50.0, "forecast": 50.0},
        {"category_cd": "C1010", "week_start_dt": "2023-12-24", "actual": 50.0, "forecast": 50.0},
        # outside the 28-day window ending 2024-01-15
        {"category_cd": "C1010", "week_start_dt": "2023-12-10", "actual": 10.0, "forecast": 500.0},
        {"category_cd": "C4010", "week_start_dt": "2024-01-14", "actual": 10.0, "forecast": 20.0},
        {"category_cd": "C4010", "week_start_dt": "2024-01-07", "actual": None, "forecast": 20.0},
    ]
    df = create_df(spark, rows, FORECAST_DDL)
    result = su.forecast_accuracy_by_group(df, "actual", "forecast", ["category_cd"], date_col="week_start_dt",
                                           as_of="2024-01-15", eval_window_days=su.DEFAULT_EVAL_WINDOW_DAYS)
    by_cat = dict((r["category_cd"], r) for r in rows_as_dicts(result))
    produce = by_cat["C1010"]
    assert produce["n_obs"] == 4
    assert produce["wape"] == round(20 / 300.0 * 100, 2)
    assert produce["bias_pct"] == 0.0
    assert produce["eval_window_days"] == 28
    # one paired observation only -> measures withheld
    assert by_cat["C4010"]["n_obs"] == 1
    assert by_cat["C4010"]["wape"] is None


def test_forecast_accuracy_by_group_rejects_bad_window(spark):
    df = create_df(spark, [], FORECAST_DDL)
    with pytest.raises(ValueError):
        su.forecast_accuracy_by_group(df, "actual", "forecast", ["category_cd"], eval_window_days=0)


def test_add_group_stats(spark):
    df = create_df(spark, [{"g": "a", "v": 1.0}, {"g": "a", "v": 3.0}, {"g": "b", "v": 5.0}], "g STRING, v DOUBLE")
    rows = rows_as_dicts(su.add_group_stats(df, "v", ["g"], prefix="units"), order_by=["g", "v"])
    assert rows[0]["units_mean"] == 2.0
    assert rows[0]["units_n"] == 2
    assert rows[0]["units_cv"] == pytest.approx(math.sqrt(2) / 2)
    assert rows[2]["units_std"] is None


def test_winsorize_clips_extremes(spark):
    df = create_df(spark, [{"v": float(i)} for i in range(1, 101)] + [{"v": 10000.0}], "v DOUBLE")
    clipped = su.winsorize(df, "v", lower=0.05, upper=0.95, out_col="v_w")
    values = [r["v_w"] for r in rows_as_dicts(clipped)]
    assert max(values) < 10000.0
    assert min(values) >= 5.0
    empty = su.winsorize(create_df(spark, [], "v DOUBLE"), "v")
    assert empty.count() == 0
