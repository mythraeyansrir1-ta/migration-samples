import pytest
pytest.importorskip("pyspark")
from synthmart.ml_model.delta_features import delta_features as dfm
from synthmart.ml_model.config import spark_model_config


@pytest.fixture
def curr(spark):
    return spark.createDataFrame([("C1", "202507", 120.0, 3), ("C2", "202507", 50.0, 1)],
                                 "cust_id string, period string, total_bal double, product_cnt int")


@pytest.fixture
def prior(spark):
    return spark.createDataFrame([("C1", "202506", 100.0, 2)],
                                 "cust_id string, period string, total_bal double, product_cnt int")


def test_pair_months(curr, prior):
    paired = dfm.pair_months(curr, prior)
    assert "total_bal_prior" in paired.columns
    assert "period_prior" not in paired.columns
    assert paired.count() == 2


def test_compute_deltas(curr, prior):
    out = dfm.compute_deltas(dfm.pair_months(curr, prior), ["total_bal", "product_cnt", "not_there"])
    c1 = out.where("cust_id = 'C1'").first()
    assert c1["total_bal_abs"] == 20.0
    assert c1["total_bal_pct"] == pytest.approx(0.2)
    assert c1["product_cnt_abs"] == 1.0
    c2 = out.where("cust_id = 'C2'").first()
    assert c2["total_bal_abs"] is None
    assert "not_there_abs" not in out.columns


def test_zero_small_deltas(spark):
    df = spark.createDataFrame([(0.00001,), (-0.00002,), (0.5,)], ["delta_abs"])
    vals = [r["delta_abs"] for r in dfm.zero_small_deltas(df).take(5)]
    assert vals == [0.0, 0.0, 0.5]


def test_check_row_count(spark):
    df = spark.createDataFrame([(i,) for i in range(12)], ["x"])
    assert dfm.check_row_count(df, 2, 6) is True
    assert dfm.check_row_count(df, 3, 6) is False


# ------------------------------------------------------------
# moved in from test_delta_features_paths.py
def test_model_input_path():
    assert dfm.model_input_path("2025-07-27", "202507") == \
        "/tables/SYNTH_MART/MODEL_INPUT/FD_MODEL_INPUT_2025-07-27/202507.parquet"


def test_model_input_path_matches_config_method():
    c = spark_model_config("2025-06-29")
    assert dfm.model_input_path("2025-06-29", "202506") == c.model_input_path()


def test_delta_path():
    assert dfm.delta_path("2025-07-27", "202507") == "/tables/SYNTH_MART/DELTA/FD_DELTA_2025-07-27/202507.parquet"


def test_tables():
    assert dfm.DELTA_TABLE.endswith(".ftr_delta_features")
    assert dfm.SOURCE_TABLE.endswith(".ftr_model_input")


def test_delta_cols_from_config():
    assert dfm.DELTA_COLS == spark_model_config.delta_source_cols


def test_expected_row_count():
    assert dfm.expected_row_count(1000, 6) == 6000
    assert dfm.expected_row_count(0, 6) == 0


def test_min_abs_delta():
    assert 0 < dfm.MIN_ABS_DELTA < 0.01


# ------------------------------------------------------------
# long format helpers (to_long / ranking / flags / pivot back)
@pytest.fixture
def long_frame(spark, curr, prior):
    deltas = dfm.compute_deltas(dfm.pair_months(curr, prior), ["total_bal", "product_cnt"])
    return dfm.to_long(deltas, ["total_bal", "product_cnt", "not_built"])


def test_to_long_shape(long_frame):
    assert long_frame.columns == ["cust_id", "period", "feature_nm", "curr_val", "prior_val", "delta_abs", "delta_pct"]
    # 2 customers x 2 features, the missing feature is skipped
    assert long_frame.count() == 4


def test_to_long_values(long_frame):
    r = long_frame.where("cust_id = 'C1' AND feature_nm = 'product_cnt'").first()
    assert r["curr_val"] == 3.0 and r["prior_val"] == 2.0
    assert r["delta_pct"] == pytest.approx(0.5)


def test_add_rank_within_feature(long_frame):
    ranked = dfm.add_rank_within_feature(long_frame)
    r = ranked.where("feature_nm = 'total_bal'").orderBy("chg_rank").first()
    # C2 has no prior -> null pct sorts last
    assert r["cust_id"] == "C1"
    assert r["chg_rank"] == 1


def test_flag_large_moves(spark):
    rows = [
        ("C1", "202507", "total_bal", -0.6, -600.0),
        ("C1", "202507", "product_cnt", 0.0, 0.0),
        ("C2", "202507", "total_bal", -0.1, -10.0),
        ("C2", "202507", "product_cnt", -0.5, -1.0),
        ("C3", "202507", "total_bal", 0.2, 20.0),
    ]
    df = spark.createDataFrame(rows, ["cust_id", "period", "feature_nm", "delta_pct", "delta_abs"])
    flags = {r["cust_id"]: (r["bal_drop"], r["product_drop"]) for r in dfm.flag_large_moves(df).take(10)}
    assert flags == {"C1": (1, 0), "C2": (0, 1)}


def test_flag_large_moves_threshold(spark):
    df = spark.createDataFrame([("C1", "202507", "total_bal", -0.3, -30.0)],
                               ["cust_id", "period", "feature_nm", "delta_pct", "delta_abs"])
    assert dfm.flag_large_moves(df).count() == 0
    assert dfm.flag_large_moves(df, pct=0.25).count() == 1


def test_direction_counts(spark):
    rows = [("total_bal", 5.0), ("total_bal", -1.0), ("total_bal", 0.0), ("product_cnt", 1.0)]
    df = spark.createDataFrame(rows, ["feature_nm", "delta_abs"])
    out = {r["feature_nm"]: (r["up"], r["flat"], r["down"]) for r in dfm.direction_counts(df).take(10)}
    assert out == {"product_cnt": (1, 0, 0), "total_bal": (1, 1, 1)}


def test_pivot_back_to_wide(long_frame):
    wide = dfm.pivot_back_to_wide(long_frame)
    expected = ["cust_id", "period"] + [c + "_d1" for c in dfm.DELTA_COLS]
    assert wide.columns == expected
    c1 = wide.where("cust_id = 'C1'").first()
    assert c1["total_bal_d1"] == 20.0
    assert c1["bureau_score_d1"] is None


def test_null_delta_report_prints(long_frame, capsys):
    dfm.null_delta_report(long_frame)
    out = capsys.readouterr().out
    assert "no_prior_share" in out
