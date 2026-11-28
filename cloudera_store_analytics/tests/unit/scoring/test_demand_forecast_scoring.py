"""Tests for store_analytics.scoring.demand_forecast_scoring.

The forecast logic is plain pandas and is tested without Spark; the GROUPED_MAP wiring of
DemandForecastScoringJob runs on the local session when the pandas UDF API is available.
"""
import datetime
import math

import pytest

from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import demand_forecast_scoring as dfs
from store_analytics.scoring.demand_forecast_scoring import DemandForecastScoringJob, forecast_group
from store_analytics.scoring.model_loader import ModelBundle
from store_analytics.scoring.model_registry import ModelRegistry

FEATS = ["units_sold_wk", "units_ma_4w", "units_ma_13w", "units_std_13w", "units_lag_52w", "trend_slope_13w",
         "seasonality_index", "promo_days_in_week", "holiday_flag", "price_ratio", "h",
         "f0", "f1", "f2", "f3", "f4", "f5"]
ORIGIN = datetime.date(2024, 1, 7)


def coefficients():
    coef = [0.0] * len(FEATS)
    coef[FEATS.index("holiday_flag")] = 0.3
    return {"model_name": "demand_gbt", "version": "3.1.0", "horizon_weeks": 8, "features": FEATS,
            "fourier_k": 3, "price_ratio_clip": [0.3, 2.0], "fallback_category": "C1040",
            "categories": {"C1040": {"intercept": math.log1p(20.0), "coef": coef, "resid_q10": -0.3,
                                     "resid_q90": 0.25, "n_train": 5000}}}


def series(sku="SKU0000101", store="S0101", category="C1040", weeks=15, units=None, price=2.5, **extra):
    rows = []
    for i in range(weeks):
        week = ORIGIN - datetime.timedelta(weeks=weeks - 1 - i)
        value = units[i] if units is not None else 10 + (i % 3)
        row = {"product_sk": 101, "sku_id": sku, "store_sk": 1, "store_id": store, "category_cd": category,
               "week_start_dt": week.strftime("%Y-%m-%d"), "units_sold_wk": value, "units_ma_4w": 11.0,
               "units_ma_13w": 11.0, "units_std_13w": 1.0, "units_lag_52w": 9.0, "avg_effective_price": price,
               "promo_days_in_week": 0, "seasonality_index": 1.0, "trend_slope_13w": 0.0}
        row.update(extra)
        rows.append(row)
    return rows


def frame(rows):
    import pandas as pd
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------------------------
# pure pandas
# ---------------------------------------------------------------------------------------------
def test_forecast_group_without_coefficients_uses_damped_holt():
    out = forecast_group(frame(series()), horizon_weeks=8)
    assert list(out.columns) == list(dfs.OUTPUT_COLUMNS)
    assert out["horizon_week"].tolist() == list(range(1, 9))
    assert out["forecast_week_start_dt"].iloc[0] == "2024-01-14"
    assert out["forecast_week_start_dt"].iloc[-1] == "2024-03-03"
    assert set(out["forecast_method"]) == {"holt"}
    assert (out["forecast_lower"] <= out["forecast_units"]).all()
    assert (out["forecast_upper"] >= out["forecast_units"]).all()
    assert 8 < out["forecast_units"].iloc[0] < 14
    assert out["model_version"].iloc[0] == "statistical"


def test_linear_coefficients_with_holiday_weeks():
    holidays = ["2024-02-18"]
    out = forecast_group(frame(series()), horizon_weeks=8, coefficients=coefficients(), holiday_weeks=holidays)
    assert set(out["forecast_method"]) == {"linear"}
    by_week = dict(zip(out["forecast_week_start_dt"], out["forecast_units"]))
    assert by_week["2024-01-14"] == pytest.approx(20.0, abs=1e-3)
    assert by_week["2024-02-18"] == pytest.approx(math.expm1(math.log1p(20.0) + 0.3), abs=1e-3)
    first = out.iloc[0]
    assert first["forecast_lower"] == pytest.approx(math.expm1(math.log1p(20.0) - 0.3), abs=1e-3)
    assert first["forecast_upper"] == pytest.approx(math.expm1(math.log1p(20.0) + 0.25), abs=1e-3)
    assert out["model_version"].iloc[0] == "3.1.0"
    # intervals widen with the horizon
    widths = (out["forecast_upper"] - out["forecast_lower"]).tolist()
    assert widths[-1] > widths[1]


def test_unknown_category_uses_fallback_coefficients():
    out = forecast_group(frame(series(category="C7020")), coefficients=coefficients())
    assert set(out["forecast_method"]) == {"linear"}
    payload = coefficients()
    payload.pop("fallback_category")
    out = forecast_group(frame(series(category="C7020")), coefficients=payload)
    assert set(out["forecast_method"]) == {"holt"}


def test_intermittent_and_short_series():
    sparse = [0, 0, 3, 0, 0, 0, 2, 0, 0, 0, 0, 4, 0, 0, 0]
    out = forecast_group(frame(series(units=sparse)), coefficients=coefficients())
    assert set(out["forecast_method"]) == {"croston"}
    assert out["forecast_units"].nunique() == 1 and 0 < out["forecast_units"].iloc[0] < 3
    short = forecast_group(frame(series(weeks=3, units=[4, 6, 8])), horizon_weeks=4)
    assert set(short["forecast_method"]) == {"naive"}
    assert short["forecast_units"].tolist() == [6.0] * 4
    assert forecast_group(frame([]), horizon_weeks=8).empty


def test_group_with_several_series_and_decimal_inputs():
    from decimal import Decimal
    rows = series() + series(sku="SKU0000102", units=[Decimal("5")] * 15)
    out = forecast_group(frame(rows), horizon_weeks=2, coefficients=coefficients())
    assert sorted(out["sku_id"].unique()) == ["SKU0000101", "SKU0000102"]
    assert len(out) == 4
    assert str(out["product_sk"].dtype) == "int64"


def test_price_adjustment_after_a_discounted_origin_week():
    rows = series(price=2.5)
    rows[-1]["avg_effective_price"] = 2.0          # origin week on promotion
    for row in rows:
        row.update(elasticity_coef=-1.5, elasticity_r_squared=0.6, elasticity_band="ELASTIC")
    out = forecast_group(frame(rows), horizon_weeks=2, coefficients=coefficients())
    p_ref = (2.5 * 12 + 2.0) / 13
    expected = (p_ref / 2.0) ** -1.5
    assert out["price_adjustment_factor"].iloc[0] == pytest.approx(expected, rel=1e-5)
    assert out["forecast_units"].iloc[0] == pytest.approx(20.0 * expected, rel=1e-4)


@pytest.mark.parametrize("args, expected", [
    ((2.0, 2.5, -1.5, 0.05, "ELASTIC"), 1.0),       # r^2 too low
    ((2.0, 2.5, -1.5, 0.5, "INVALID"), 1.0),
    ((None, 2.5, -1.5, 0.5, None), 1.0),
    ((1.0, 5.0, -3.0, 0.9, None), 0.5),             # clipped
])
def test_price_adjustment_guards(args, expected):
    assert dfs.price_adjustment(*args) == pytest.approx(expected)


def test_statistical_helpers():
    forecasts, sigma = dfs.damped_holt([10, 12, 14, 16, 18], 3)
    assert forecasts[0] > 16 and forecasts[2] >= forecasts[0] and sigma >= 0
    assert dfs.croston([0, 0, 0], 2) == [0.0, 0.0]
    assert dfs.week_of_year("2024-01-14") == 2
    terms = dfs.fourier_features(13, k=3)
    assert len(terms) == 6 and terms[0] == pytest.approx(1.0)


def test_fourier_terms_match_feature_package():
    seasonality = pytest.importorskip("store_analytics.features.seasonality")
    assert dfs.fourier_features(27, k=3) == pytest.approx(seasonality.fourier_terms(27, k=3))


# ---------------------------------------------------------------------------------------------
# job (Spark)
# ---------------------------------------------------------------------------------------------
class FakeLoader(object):
    def __init__(self, registry):
        self.registry = registry

    def load(self, name, version=None, spark=None):
        spec = self.registry.get_model(name)
        version = self.registry.resolve_version(name, version)
        return ModelBundle(name, version, spec.family, spec.artifact_type, coefficients(), spec=spec)


def make_job(spark, job_config, run_date="2024-01-13", params=None):
    from sa_testkit.builders import dim_date_df
    from sa_testkit.spark_helpers import stub_job_io, table_df
    job = DemandForecastScoringJob(spark, job_config, run_date, params=params)
    job.registry = ModelRegistry(job_config)
    job.loader = FakeLoader(job.registry)
    demand_rows = series() + series(store="S0102", category="C2010", units=[0] * 15) + \
        series(sku="SKU0000150", category="C1040")
    for row in demand_rows:
        row["units_ma_13w"] = 0.0 if row["store_id"] == "S0102" else row["units_ma_13w"]
    elasticity = [{"product_sk": 101, "sku_id": "SKU0000101", "category_cd": "C1040", "store_cluster_id": c,
                   "weeks_observed": 52, "avg_price": 2.5, "price_cv": 0.1, "elasticity_coef": -1.2,
                   "elasticity_std_err": 0.2, "r_squared": 0.5, "promo_lift_pct": 10.0,
                   "elasticity_band": "ELASTIC", "as_of_week": "2024-01-07"} for c in (0, 1)]
    captured = stub_job_io(job, {
        Tables.FEAT_PRODUCT_DEMAND: table_df(spark, Tables.FEAT_PRODUCT_DEMAND, demand_rows),
        Tables.FEAT_PRICE_ELASTICITY: table_df(spark, Tables.FEAT_PRICE_ELASTICITY, elasticity),
        Tables.DIM_DATE: dim_date_df(spark),
    })
    return job, captured


def test_job_skips_outside_week_end(spark, job_config):
    job, captured = make_job(spark, job_config, run_date="2024-01-15")
    result = job.run()
    assert result.status == STATUS_SKIPPED and not captured


def test_origin_week():
    class Stub(DemandForecastScoringJob):
        def __init__(self, run_date):
            self.run_date = run_date
    assert Stub(datetime.date(2024, 1, 13)).origin_week() == datetime.date(2024, 1, 7)
    assert Stub(datetime.date(2024, 1, 15)).origin_week() == datetime.date(2024, 1, 7)
    assert Stub(datetime.date(2024, 1, 20)).origin_week() == datetime.date(2024, 1, 14)


def test_grouped_map_forecast_writes_demand_forecast(spark, job_config):
    job, captured = make_job(spark, job_config)
    result = job.run()
    if result.status != STATUS_SUCCESS and "pandas" in (result.error or "").lower():
        pytest.skip("GROUPED_MAP pandas UDF unavailable: %s" % result.error)
    assert result.status == STATUS_SUCCESS, result.error
    out = captured[Tables.MART_DEMAND_FORECAST]
    rows = [r.asDict() for r in out.collect()]
    assert len(rows) == 16                           # S0102 series inactive -> 2 series x 8 weeks
    assert set(r["forecast_run_dt"] for r in rows) == {"2024-01-13"}
    assert set(r["model_version"] for r in rows) == {"3.1.0"}
    assert "forecast_method" not in out.columns
    first = [r for r in rows if r["sku_id"] == "SKU0000101" and r["horizon_week"] == 1][0]
    assert first["forecast_week_start_dt"] == "2024-01-14"
    assert first["price_adjustment_factor"] == pytest.approx(1.0)  # origin price equals the 13-week mean
    assert result.metrics["series"] == 2 and result.metrics["origin_week"] == "2024-01-07"
    assert result.metrics["series_by_method.linear"] == 2
