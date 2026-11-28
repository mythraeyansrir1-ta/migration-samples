"""Tests for store_analytics.features.window_specs."""
import datetime
import statistics

import pytest
from pyspark.sql import functions as F

from store_analytics.features import window_specs as ws

D = datetime.date


@pytest.fixture
def gappy_series(spark):
    # weekly units for one SKU/store with a gap (week of 2024-01-21 missing)
    rows = [("SKU0000101", "S0101", D(2023, 12, 31), 4), ("SKU0000101", "S0101", D(2024, 1, 7), 6),
            ("SKU0000101", "S0101", D(2024, 1, 14), 8), ("SKU0000101", "S0101", D(2024, 1, 28), 10),
            ("SKU0000104", "S0101", D(2024, 1, 28), 3)]
    df = spark.createDataFrame(rows, "sku_id string, store_id string, week_start_dt date, units int")
    return df.withColumn("wk", ws.week_index("week_start_dt"))


def test_day_and_week_index(spark):
    df = spark.createDataFrame([(D(1970, 1, 1),), (D(1970, 1, 4),), (D(1970, 1, 10),), (D(1970, 1, 11),),
                                (D(2024, 1, 15),)], "d date")
    rows = df.select("d", ws.day_index("d").alias("di"), ws.week_index("d").alias("wi"),
                     ws.week_start_col("d").alias("ws")).orderBy("d").collect()
    assert [r["di"] for r in rows[:2]] == [0, 3]
    assert [r["wi"] for r in rows[1:4]] == [0, 0, 1]
    assert rows[4]["ws"] == D(2024, 1, 14)
    assert rows[1]["ws"] == D(1970, 1, 4)


def test_week_start_from_index_round_trip(spark):
    df = spark.createDataFrame([(D(2024, 1, 14),), (D(2023, 2, 5),)], "d date")
    out = df.select("d", ws.week_start_from_index(ws.week_index("d")).alias("back")).collect()
    assert all(r["d"] == r["back"] for r in out)


def test_exact_lags_respect_gaps(gappy_series):
    keys = ["sku_id", "store_id"]
    out = ws.add_exact_lags(gappy_series, "units", keys, "wk", (1, 2), "units_lag_{}w")
    rows = dict(((r["sku_id"], r["week_start_dt"]), r) for r in out.collect())
    latest = rows[("SKU0000101", D(2024, 1, 28))]
    assert latest["units_lag_1w"] is None          # week of 2024-01-21 has no row
    assert latest["units_lag_2w"] == 8
    assert rows[("SKU0000101", D(2024, 1, 14))]["units_lag_1w"] == 6
    assert rows[("SKU0000104", D(2024, 1, 28))]["units_lag_1w"] is None


def test_rolling_mean_std_zero_filled(gappy_series):
    keys = ["sku_id", "store_id"]
    out = gappy_series.select(
        "sku_id", "week_start_dt",
        ws.rolling_mean_zero_filled("units", keys, "wk", 4).alias("ma4"),
        ws.rolling_mean_present("units", keys, "wk", 4).alias("ma4_present"),
        ws.rolling_std_zero_filled("units", keys, "wk", 4).alias("std4"),
        ws.rolling_sum("units", keys, "wk", 4, include_current=False).alias("prior4"),
        ws.rolling_count(keys, "wk", 4).alias("n4"))
    row = [r for r in out.collect() if r["sku_id"] == "SKU0000101" and r["week_start_dt"] == D(2024, 1, 28)][0]
    # window 2024-01-07 .. 2024-01-28: 6, 8, (0), 10
    assert row["ma4"] == pytest.approx(6.0)
    assert row["ma4_present"] == pytest.approx(8.0)
    assert row["std4"] == pytest.approx(statistics.stdev([6, 8, 0, 10]))
    assert row["prior4"] == pytest.approx(4 + 6 + 8)
    assert row["n4"] == 3


def test_rolling_ols_slope_matches_closed_form(spark):
    values = [3, 5, 4, 8, 9, 12]
    rows = [("A", D(2024, 1, 7) + datetime.timedelta(days=7 * i), v) for i, v in enumerate(values)]
    df = spark.createDataFrame(rows, "k string, week_start_dt date, units int").withColumn(
        "wk", ws.week_index("week_start_dt"))
    out = df.select("week_start_dt", ws.rolling_ols_slope("units", ["k"], "wk", 4).alias("slope")) \
        .orderBy("week_start_dt").collect()
    last4 = values[-4:]
    xs = [0, 1, 2, 3]
    mean_x, mean_y = sum(xs) / 4.0, sum(last4) / 4.0
    expected = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, last4)) / sum((x - mean_x) ** 2 for x in xs)
    assert out[-1]["slope"] == pytest.approx(expected)
    # first row: three missing weeks count as zero -> y = (0, 0, 0, 3)
    assert out[0]["slope"] == pytest.approx(0.9)
    with pytest.raises(ValueError):
        ws.rolling_ols_slope("units", ["k"], "wk", 1)


def test_keep_latest_max_by_and_share(spark):
    df = spark.createDataFrame([("L1", 1, "2024-01-01", 10.0), ("L1", 2, "2024-01-05", 30.0),
                                ("L2", 3, "2024-01-02", 5.0)], "loyalty_id string, sk int, ts string, amt double")
    latest = dict((r["loyalty_id"], r["sk"]) for r in ws.keep_latest(df, ["loyalty_id"], ["ts"]).collect())
    assert latest == {"L1": 2, "L2": 3}
    agg = dict((r["loyalty_id"], r["sk"]) for r in
               df.groupBy("loyalty_id").agg(ws.max_by(F.col("sk"), F.col("ts")).alias("sk")).collect())
    assert agg == latest
    shares = dict((r["sk"], r["share"]) for r in
                  df.select("sk", ws.share_of_partition("amt", ["loyalty_id"]).alias("share")).collect())
    assert shares[1] == pytest.approx(0.25)
    assert shares[3] == pytest.approx(1.0)


def test_running_total_and_invalid_window(spark):
    df = spark.createDataFrame([("A", 1, 2.0), ("A", 2, 3.0), ("A", 3, 5.0)], "k string, o int, v double")
    totals = [r["t"] for r in df.select(ws.running_total("v", ["k"], ["o"]).alias("t")).orderBy("t").collect()]
    assert totals == [2.0, 5.0, 10.0]
    with pytest.raises(ValueError):
        ws.trailing_range_window(["k"], "o", 0)
    with pytest.raises(ValueError):
        ws.rolling_std_zero_filled("v", ["k"], "o", 1)
