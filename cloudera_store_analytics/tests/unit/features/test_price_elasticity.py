"""Unit tests for features/price_elasticity.py.

Synthetic 16-week history ending with the as_of week 2024-01-07 (run date 2024-01-15):

* SKU0000118 (A) cycles through prices 2.00 / 2.50 / 4.00 / 5.00 with weekly units 400 * p^-2
  = 100 / 64 / 25 / 16, so ln(units) = ln(400) - 2 ln(price) exactly; 2.00 weeks are promo weeks;
* SKU0000119 (B), same subcategory, constant price 3.00 and units 50 * price_A = 100 / 125 /
  200 / 250 - no own-price variation, cross elasticity +1 against A.
"""
import datetime
import math

import numpy as np
import pytest
from pyspark.sql import functions as F

from store_analytics.common import business_rules
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.features import price_elasticity as pe
from store_analytics.features.price_elasticity import PriceElasticityJob

from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.spark

AS_OF = datetime.date(2024, 1, 7)
FIRST_WEEK = AS_OF - datetime.timedelta(weeks=15)
PRICE_CYCLE = (2.0, 2.5, 4.0, 5.0)
SKU_A, SKU_B = "SKU0000118", "SKU0000119"
STORES = ("S0101", "S0102")

PRODUCTS = [
    {"product_sk": 7, "sku_id": SKU_A, "category_cd": "C3010", "subcategory_cd": "S301001", "is_current": True},
    {"product_sk": 70, "sku_id": SKU_B, "category_cd": "C3010", "subcategory_cd": "S301001", "is_current": True},
]
CLUSTERS = [{"store_id": s, "store_cluster_id": 1, "fiscal_period_id": "FY2023P06"} for s in STORES]


def weeks(n=16, first=FIRST_WEEK):
    return [first + datetime.timedelta(weeks=k) for k in range(n)]


def price_a(week_index):
    return PRICE_CYCLE[week_index % len(PRICE_CYCLE)]


def bridge_rows(n_weeks=16, first=FIRST_WEEK):
    rows = []
    for index, week in enumerate(weeks(n_weeks, first)):
        for day in range(7):
            calendar_dt = (week + datetime.timedelta(days=day)).isoformat()
            for store in STORES:
                rows.append({"sku_id": SKU_A, "store_id": store, "regular_price": "5.00",
                             "effective_price": "%.2f" % price_a(index), "is_on_promo": price_a(index) == 2.0,
                             "is_clearance": False, "best_promo_discount_pct": "0.6000" if price_a(index) == 2.0
                             else None, "calendar_dt": calendar_dt})
                rows.append({"sku_id": SKU_B, "store_id": store, "regular_price": "3.00", "effective_price": "3.00",
                             "is_on_promo": False, "is_clearance": False, "calendar_dt": calendar_dt})
    return rows


def sales_rows(n_weeks=16, first=FIRST_WEEK):
    rows = []
    for index, week in enumerate(weeks(n_weeks, first)):
        sale_dt = (week + datetime.timedelta(days=3)).isoformat()
        units_a = int(round(400 * price_a(index) ** -2))
        units_b = int(round(50 * price_a(index)))
        for sku, units, price in ((SKU_A, units_a, price_a(index)), (SKU_B, units_b, 3.0)):
            first_store = units // 2
            for store, qty in zip(STORES, (first_store, units - first_store)):
                rows.append({"txn_id": "T%s%s%s" % (store, sale_dt.replace("-", ""), sku[-3:]), "sku_id": sku,
                             "store_id": store, "channel": "STORE", "qty": qty, "is_return": False,
                             "net_amt_usd": "%.2f" % (qty * price), "sale_dt": sale_dt})
    return rows


# -------------------------------------------------------------------------------------------
# calendar
# -------------------------------------------------------------------------------------------
def test_as_of_week_for():
    assert pe.as_of_week_for(datetime.date(2024, 1, 15)) == AS_OF
    assert pe.as_of_week_for(datetime.date(2024, 1, 14)) == AS_OF
    assert pe.as_of_week_for(datetime.date(2024, 1, 13)) == AS_OF           # Saturday: the week just ended
    assert pe.as_of_week_for(datetime.date(2024, 1, 12)) == datetime.date(2023, 12, 31)


def test_as_of_weeks_and_chunks():
    sundays = pe.as_of_weeks_between(datetime.date(2023, 12, 27), datetime.date(2024, 1, 20))
    assert sundays == [datetime.date(2023, 12, 24), datetime.date(2023, 12, 31), AS_OF, datetime.date(2024, 1, 14)]
    chunks = pe.chunk_as_of_weeks(sundays, 3, 52)
    assert len(chunks) == 2
    assert chunks[0].obs_start == datetime.date(2023, 12, 24) - datetime.timedelta(weeks=51)
    assert chunks[0].obs_end == datetime.date(2024, 1, 13)
    assert chunks[1].first_as_of == chunks[1].last_as_of == datetime.date(2024, 1, 14)


def test_week_start_col(spark):
    df = create_df(spark, [{"d": "2024-01-07"}, {"d": "2024-01-13"}, {"d": "2024-01-14"}], "d STRING")
    assert [r["w"] for r in df.select(pe.week_start_col("d").alias("w")).orderBy("w").collect()] == \
        ["2024-01-07", "2024-01-07", "2024-01-14"]


def test_weekly_store_clusters_nearest_assignment(spark):
    assignments = table_df(spark, Tables.FEAT_STORE_PERFORMANCE, CLUSTERS + [
        {"store_id": "S0101", "store_cluster_id": 3, "fiscal_period_id": "FY2023P11"}])
    clusters = pe.weekly_store_clusters(spark, assignments, datetime.date(2023, 11, 19), datetime.date(2023, 12, 3))
    got = dict(((r["store_id"], r["week_start_dt"]), r["store_cluster_id"]) for r in clusters.collect())
    assert got[("S0101", "2023-11-19")] == 1                                # FY2023P10 -> P06 assignment
    assert got[("S0101", "2023-11-26")] == 3                                # FY2023P11
    assert got[("S0102", "2023-12-03")] == 1


# -------------------------------------------------------------------------------------------
# observations
# -------------------------------------------------------------------------------------------
@pytest.fixture
def weekly_df(spark):
    clusters = pe.weekly_store_clusters(spark, table_df(spark, Tables.FEAT_STORE_PERFORMANCE, CLUSTERS),
                                        FIRST_WEEK, AS_OF + datetime.timedelta(days=6))
    sales = table_df(spark, Tables.FACT_SALES_LINE, sales_rows())
    bridge = table_df(spark, Tables.BRIDGE_PRICE_PROMO_DAILY, bridge_rows())
    return pe.build_weekly_price_qty(sales, bridge, clusters)


def test_build_weekly_price_qty(weekly_df):
    rows = dict(((r["sku_id"], r["week_start_dt"]), r) for r in weekly_df.collect())
    first = rows[(SKU_A, FIRST_WEEK.isoformat())]
    assert first["units"] == 100
    assert first["avg_price"] == pytest.approx(2.0)
    assert first["promo_day_share"] == pytest.approx(1.0)
    assert first["selling_stores"] == 2
    assert first["store_days"] == 14
    assert first["store_cluster_id"] == 1
    assert first["week_start"] == FIRST_WEEK
    assert rows[(SKU_B, FIRST_WEEK.isoformat())]["promo_day_share"] == pytest.approx(0.0)
    assert len(rows) == 32


def test_weekly_units_nets_returns_and_filters_channel(spark):
    sales = table_df(spark, Tables.FACT_SALES_LINE, [
        {"sku_id": SKU_A, "store_id": "S0101", "channel": "STORE", "qty": 5, "is_return": False,
         "net_amt_usd": "10.00", "sale_dt": "2024-01-08"},
        {"sku_id": SKU_A, "store_id": "S0101", "channel": "STORE", "qty": 2, "is_return": True,
         "net_amt_usd": "-4.00", "sale_dt": "2024-01-09"},
        {"sku_id": SKU_A, "store_id": "S0900", "channel": "WEB", "qty": 9, "is_return": False,
         "net_amt_usd": "18.00", "sale_dt": "2024-01-09"},
    ])
    clusters = pe.weekly_store_clusters(spark, table_df(spark, Tables.FEAT_STORE_PERFORMANCE, CLUSTERS),
                                        AS_OF, AS_OF)
    row = pe.weekly_units(sales, clusters).collect()[0]
    assert (row["units"], float(row["net_amt_usd"]), row["store_cluster_id"]) == (3, 6.0, 1)


def test_filter_valid_observations_job_frame(spark):
    rows = [{"sku_id": SKU_A, "store_cluster_id": 1, "week_start_dt": "2024-01-%02d" % (k + 1), "units": u,
             "avg_price": p, "selling_stores": s, "clearance_day_share": c, "promo_day_share": pr,
             "season_idx": si}
            for k, (u, p, s, c, pr, si) in enumerate([
                (10, 4.0, 3, 0.0, 0.0, 2.0),      # kept, y = ln(10 / 2)
                (12, 4.2, 3, 0.0, 0.6, 1.0),      # kept, promo week
                (11, 4.1, 3, 0.9, 0.0, 1.0),      # clearance-heavy
                (9, 3.9, 2, 0.0, 0.0, 1.0),       # thin week
                (0, 4.0, 3, 0.0, 0.0, 1.0),       # no sales
                (10, 40.0, 3, 0.0, 0.0, 1.0),     # price keying error
                (10, 3.8, 3, 0.0, 0.0, 1.0),      # kept
            ])]
    weekly = create_df(spark, rows, "sku_id STRING, store_cluster_id INT, week_start_dt STRING, units BIGINT, "
                                    "avg_price DOUBLE, selling_stores BIGINT, clearance_day_share DOUBLE, "
                                    "promo_day_share DOUBLE, season_idx DOUBLE")
    valid = rows_as_dicts(pe.filter_valid_observations(weekly), order_by="week_start_dt")
    assert [r["week_start_dt"] for r in valid] == ["2024-01-01", "2024-01-02", "2024-01-07"]
    assert valid[0]["log_units"] == pytest.approx(math.log(5.0))
    assert valid[0]["log_price"] == pytest.approx(math.log(4.0))
    assert [r["is_promo_week"] for r in valid] == [False, True, False]


def test_filter_valid_observations_notebook_frame(spark):
    weekly = create_df(spark, [
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 10, "avg_price": 4.0, "promo_days": 5, "clearance_week": 0,
         "log_units": 2.302585, "log_price": 1.386294},
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 10, "avg_price": 4.0, "promo_days": 0, "clearance_week": 1,
         "log_units": 2.302585, "log_price": 1.386294},
    ], "sku_id STRING, store_cluster_id INT, units BIGINT, avg_price DOUBLE, promo_days BIGINT, clearance_week INT, "
       "log_units DOUBLE, log_price DOUBLE")
    valid = pe.filter_valid_observations(weekly).collect()
    assert len(valid) == 1
    assert valid[0]["is_promo_week"] is True
    assert valid[0]["log_units"] == pytest.approx(2.302585)


def test_fan_out_to_as_of_weeks(spark):
    obs = create_df(spark, [{"week_start_dt": "2023-12-24", "v": 1}, {"week_start_dt": "2023-10-01", "v": 2}],
                    "week_start_dt STRING, v INT")
    fanned = pe.fan_out_to_as_of_weeks(obs, datetime.date(2023, 12, 31), datetime.date(2024, 1, 14), 4)
    got = sorted((r["v"], r["as_of_week"]) for r in fanned.collect())
    assert got == [(1, "2023-12-31"), (1, "2024-01-07"), (1, "2024-01-14")]


# -------------------------------------------------------------------------------------------
# fitting
# -------------------------------------------------------------------------------------------
def test_fit_matches_least_squares(spark):
    rng = np.random.RandomState(7)
    prices = rng.uniform(2.0, 6.0, 30).round(2)
    log_units = 5.0 - 1.7 * np.log(prices) + rng.normal(0, 0.1, 30)
    obs = create_df(spark, [{"sku_id": SKU_A, "store_cluster_id": 2, "avg_price": float(p), "log_price": float(np.log(p)),
                             "log_units": float(y)} for p, y in zip(prices, log_units)],
                    "sku_id STRING, store_cluster_id INT, avg_price DOUBLE, log_price DOUBLE, log_units DOUBLE")
    fit = pe.fit_log_log_elasticity(obs).collect()[0]
    x = np.log(prices)
    design = np.column_stack([np.ones(len(x)), x])
    beta = np.linalg.lstsq(design, log_units, rcond=None)[0]
    resid = log_units - design.dot(beta)
    se = math.sqrt(resid.dot(resid) / (len(x) - 2) / ((x - x.mean()) ** 2).sum())
    r2 = 1 - resid.dot(resid) / ((log_units - log_units.mean()) ** 2).sum()
    assert fit["elasticity_coef"] == pytest.approx(beta[1], rel=1e-9)
    assert fit["elasticity_intercept"] == pytest.approx(beta[0], rel=1e-9)
    assert fit["elasticity_std_err"] == pytest.approx(se, rel=1e-7)
    assert fit["r_squared"] == pytest.approx(r2, rel=1e-9)
    assert fit["weeks_observed"] == 30
    assert fit["price_cv"] == pytest.approx(prices.std() / prices.mean(), rel=1e-9)


def test_fit_requires_weeks_and_price_variation(spark):
    obs = create_df(spark, [{"sku_id": "X", "store_cluster_id": 1, "log_price": math.log(3.0), "log_units": 2.0 + k * 0.1}
                            for k in range(15)],
                    "sku_id STRING, store_cluster_id INT, log_price DOUBLE, log_units DOUBLE")
    fit = pe.fit_log_log_elasticity(obs).collect()[0]
    assert fit["elasticity_coef"] is None and fit["r_squared"] is None
    assert fit["distinct_prices"] == 1
    assert fit["avg_price"] == pytest.approx(3.0)
    few = pe.fit_log_log_elasticity(obs.limit(5).withColumn("log_price", F.log(F.lit(2.0) + F.col("log_units"))))
    assert few.collect()[0]["elasticity_coef"] is None                      # 5 weeks < 12


def test_estimate_promo_lift(spark):
    obs = create_df(spark, [{"sku_id": "X", "store_cluster_id": 1, "units": u, "is_promo_week": p}
                            for u, p in [(30, True), (50, True), (10, False), (10, False), (20, False), (20, False)]],
                    "sku_id STRING, store_cluster_id INT, units BIGINT, is_promo_week BOOLEAN")
    row = pe.estimate_promo_lift(obs).collect()[0]
    assert row["promo_lift_pct"] == pytest.approx((40.0 / 15.0 - 1) * 100)
    assert pe.estimate_promo_lift(obs, min_base_weeks=5).collect()[0]["promo_lift_pct"] is None


@pytest.mark.parametrize("coef,r2", [
    (None, None), (0.3, 0.9), (0.2, 0.9), (-0.5, 0.05), (-0.79, 0.5), (-0.8, 0.5), (-1.2, 0.5), (-1.21, 0.5),
    (-3.0, 0.5), (-3.01, 0.5), (-10.0, 0.5), (-10.5, 0.5), (-2.0, None),
])
def test_elasticity_band_column_matches_business_rules(spark, coef, r2):
    df = create_df(spark, [{"elasticity_coef": coef, "r_squared": r2}], "elasticity_coef DOUBLE, r_squared DOUBLE")
    band = df.select(pe.elasticity_band_col().alias("band")).collect()[0]["band"]
    assert band == business_rules.elasticity_band(coef, r2)


def test_category_season_index_uses_same_week_last_year(spark):
    first = datetime.date(2021, 1, 3)
    rows = [{"week_start_dt": (first + datetime.timedelta(weeks=k)).isoformat(), "sku_id": SKU_A,
             "store_cluster_id": 1, "units": 30 if k == 60 else 10} for k in range(113)]
    weekly = create_df(spark, rows, "week_start_dt STRING, sku_id STRING, store_cluster_id INT, units BIGINT")
    products = table_df(spark, Tables.V_PRODUCT_CURRENT, PRODUCTS)
    season = dict((r["week_start_dt"], r["season_idx"])
                  for r in pe.category_season_index(weekly, products).collect())
    week = lambda k: (first + datetime.timedelta(weeks=k)).isoformat()
    assert season[week(112)] == pytest.approx(2.0)                          # 2.89 clamped to the cap
    assert season[week(111)] == pytest.approx(1.0)
    assert season[week(50)] == pytest.approx(1.0)                           # no prior year
    capped = dict((r["week_start_dt"], r["season_idx"])
                  for r in pe.category_season_index(weekly, products, cap=5.0).collect())
    assert capped[week(112)] == pytest.approx(30.0 / (540.0 / 52))


def test_band_drift(spark):
    schema = "as_of_week STRING, sku_id STRING, store_cluster_id INT, elasticity_band STRING, elasticity_coef DOUBLE"
    new = create_df(spark, [("2024-01-07", "A", 1, "ELASTIC", -2.0), ("2024-01-07", "B", 1, "INVALID", None),
                            ("2024-01-07", "C", 1, "INELASTIC", -0.5)], schema)
    old = create_df(spark, [("2024-01-07", "A", 1, "ELASTIC", -2.1), ("2024-01-07", "B", 1, "INELASTIC", -0.4),
                            ("2024-01-07", "D", 1, "ELASTIC", -1.5)], schema)
    drift = pe.band_drift(new, old)
    assert (drift["matched"], drift["new"], drift["dropped"], drift["band_changed"]) == (2, 1, 1, 1)
    assert drift["band_changed_pct"] == 50.0
    assert drift["median_abs_coef_shift"] == pytest.approx(0.1)


# -------------------------------------------------------------------------------------------
# job
# -------------------------------------------------------------------------------------------
def _job(spark, job_config, run_date, params=None, bridge=None, prior=None):
    base = {"lookback_weeks": "16", "min_selling_stores": "2", "use_seasonality": "true"}
    base.update(params or {})
    job = PriceElasticityJob(spark, job_config, run_date, params=base)
    captured = stub_job_io(job, {
        Tables.FACT_SALES_LINE: table_df(spark, Tables.FACT_SALES_LINE, sales_rows(18)),
        Tables.BRIDGE_PRICE_PROMO_DAILY: table_df(spark, Tables.BRIDGE_PRICE_PROMO_DAILY,
                                                  bridge_rows(18) if bridge is None else bridge),
        Tables.V_PRODUCT_CURRENT: table_df(spark, Tables.V_PRODUCT_CURRENT, PRODUCTS),
        Tables.FEAT_STORE_PERFORMANCE: table_df(spark, Tables.FEAT_STORE_PERFORMANCE, CLUSTERS),
        Tables.FEAT_PRICE_ELASTICITY: table_df(spark, Tables.FEAT_PRICE_ELASTICITY, prior or []),
    })
    return job, captured


def test_job_metadata_is_static():
    assert PriceElasticityJob.job_name == "feat_price_elasticity"
    assert PriceElasticityJob.pipeline == "promo_pricing"
    assert PriceElasticityJob.output_tables == (Tables.FEAT_PRICE_ELASTICITY,)
    assert Tables.BRIDGE_PRICE_PROMO_DAILY in PriceElasticityJob.input_tables


def test_job_weekly_end_to_end(spark, job_config, run_date):
    prior = [{"sku_id": SKU_A, "store_cluster_id": 1, "elasticity_band": "ELASTIC", "elasticity_coef": -1.9,
              "as_of_week": AS_OF.isoformat()},
             {"sku_id": SKU_B, "store_cluster_id": 1, "elasticity_band": "INELASTIC", "elasticity_coef": -0.3,
              "as_of_week": AS_OF.isoformat()}]
    job, captured = _job(spark, job_config, run_date, prior=prior)
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    out = captured[Tables.FEAT_PRICE_ELASTICITY]
    assert out.columns == list(pe.OUTPUT_COLUMNS)
    rows = dict((r["sku_id"], r) for r in out.collect())
    a, b = rows[SKU_A], rows[SKU_B]
    assert a["as_of_week"] == AS_OF.isoformat()
    assert a["product_sk"] == 7 and a["category_cd"] == "C3010" and a["store_cluster_id"] == 1
    assert a["weeks_observed"] == 16
    assert a["elasticity_coef"] == pytest.approx(-2.0, abs=1e-9)
    assert a["r_squared"] == pytest.approx(1.0, abs=1e-9)
    assert a["elasticity_std_err"] == pytest.approx(0.0, abs=1e-6)
    assert float(a["avg_price"]) == pytest.approx(3.38)
    assert a["promo_lift_pct"] == pytest.approx((100.0 / 35.0 - 1) * 100)
    assert a["elasticity_band"] == "ELASTIC"
    assert a["cross_elasticity_top_sku"] is None                             # B's price never moves
    assert b["elasticity_coef"] is None and b["elasticity_band"] == "INVALID"
    assert b["cross_elasticity_top_sku"] == SKU_A
    assert b["cross_elasticity_coef"] == pytest.approx(1.0, abs=1e-9)
    assert result.metrics["%s.rows" % AS_OF.isoformat()] == 2
    assert result.metrics["%s.invalid" % AS_OF.isoformat()] == 1
    assert result.metrics["band_changed_rows"] == 1


def test_job_backfill_chunks(spark, job_config, run_date):
    params = {"mode": "backfill", "start_date": "2023-12-31", "end_date": "2024-01-07", "chunk_weeks": "1",
              "drift_report": "false", "lookback_weeks": "14"}
    job, captured = _job(spark, job_config, run_date, params)
    result = job.run(raise_on_failure=True)
    assert result.metrics["chunks"] == 2
    assert result.metrics["weeks_written"] == 2
    # stub_job_io keeps the last overwrite of the table: the second chunk
    out = captured[Tables.FEAT_PRICE_ELASTICITY]
    assert set(r["as_of_week"] for r in out.collect()) == {AS_OF.isoformat()}
    assert rows_as_dicts(out.where(F.col("sku_id") == SKU_A))[0]["weeks_observed"] == 14


def test_job_fails_fast_without_observations(spark, job_config, run_date):
    job, captured = _job(spark, job_config, run_date, {"check_inputs": "false"}, bridge=[])
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)
    assert Tables.FEAT_PRICE_ELASTICITY not in captured


def test_job_pre_check_requires_last_bridge_day(spark, job_config, run_date):
    short_bridge = [r for r in bridge_rows(18) if r["calendar_dt"] < "2024-01-13"]
    job, _ = _job(spark, job_config, run_date, bridge=short_bridge)
    result = job.run()
    assert result.status == "FAILED"
    assert "calendar_dt" in result.error


def test_exclusion_report_counts_reasons(spark):
    weekly = create_df(spark, [
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 0, "avg_price": 2.0, "clearance_day_share": 0.0,
         "selling_stores": 3},
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 5, "avg_price": 2.0, "clearance_day_share": 0.8,
         "selling_stores": 3},
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 5, "avg_price": 2.0, "clearance_day_share": 0.0,
         "selling_stores": 1},
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 5, "avg_price": 2.0, "clearance_day_share": 0.0,
         "selling_stores": 3},
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 5, "avg_price": 2.1, "clearance_day_share": 0.0,
         "selling_stores": 3},
        {"sku_id": SKU_A, "store_cluster_id": 1, "units": 5, "avg_price": 90.0, "clearance_day_share": 0.0,
         "selling_stores": 3},
    ], "sku_id STRING, store_cluster_id INT, units BIGINT, avg_price DOUBLE, clearance_day_share DOUBLE, "
       "selling_stores BIGINT")
    report = pe.exclusion_report(weekly, pe.filter_valid_observations(weekly))
    assert report == {"no_sales": 1, "no_price": 0, "clearance": 1, "thin_week": 1, "price_outlier": 1,
                      "kept": 2, "weekly_rows": 6}


def test_validate_elasticity_frame(spark):
    schema = ("as_of_week STRING, sku_id STRING, store_cluster_id INT, weeks_observed INT, avg_price DOUBLE, "
              "elasticity_coef DOUBLE, elasticity_std_err DOUBLE, r_squared DOUBLE, cross_elasticity_top_sku STRING, "
              "elasticity_band STRING")
    good = ("2024-01-07", SKU_A, 1, 16, 3.38, -2.0, 0.1, 0.9, None, "ELASTIC")
    bad = ("2024-01-07", SKU_B, 1, 16, 3.0, None, None, 1.5, SKU_B, "ELASTIC")
    result = pe.validate_elasticity_frame(create_df(spark, [good, bad, good], schema))
    assert result["r_squared_in_range"] == 1
    assert result["coef_has_band"] == 1
    assert result["cross_not_self"] == 1
    assert result["duplicate_keys"] == 1
    assert result["weeks_positive"] == 0


def test_restrict_to_categories(spark):
    products = table_df(spark, Tables.V_PRODUCT_CURRENT, PRODUCTS + [
        {"product_sk": 9, "sku_id": "SKU0000128", "category_cd": "C5010", "subcategory_cd": "S501001"}])
    assert pe.restrict_to_categories(products, ["C5010"]).count() == 1
    assert pe.restrict_to_categories(products, []).count() == 3
