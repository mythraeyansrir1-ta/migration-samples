from decimal import Decimal
import pytest
pytest.importorskip("pyspark")
from synthmart.ml_model.features import build_model_input as bmi
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.features import label_builder as lb


def test_build_parquet_path():
    assert bmi.build_parquet_path("DEPOSIT", "2025-07-27", "202507") == \
        "/tables/SYNTH_MART/DEPOSIT/FD_DEPOSIT_2025-07-27/202507.parquet"


def test_expected_columns_subset_of_config():
    exp = bmi.expected_columns()
    assert set(exp) <= set(spark_model_config.feature_cols)
    assert "bureau_score_l1" in exp


def test_missing_config_features():
    assert bmi.missing_config_features(spark_model_config.feature_cols) == []
    missing = bmi.missing_config_features(["bureau_score"])
    assert "bureau_score" not in missing
    assert len(missing) == len(spark_model_config.feature_cols) - 1


def test_lag_and_roll_cols_are_features():
    feats = set(spark_model_config.feature_cols)
    assert set(bmi.LAG_COLS) <= feats
    assert set(bmi.ROLL_COLS) <= feats


def test_winsor_bounds():
    assert 0 < bmi.WINSOR_LOWER < bmi.WINSOR_UPPER < 1


def test_cast_decimals_to_double(spark):
    df = spark.createDataFrame([("C1", Decimal("10.50"), 3)], "cust_id string, total_bal decimal(18,2), n int")
    out = bmi.cast_decimals_to_double(df)
    assert dict(out.dtypes) == {"cust_id": "string", "total_bal": "double", "n": "int"}


def test_drop_dupe_columns(spark):
    a = spark.createDataFrame([("C1", 1.0)], ["cust_id", "x"])
    b = spark.createDataFrame([("C1", 2.0)], ["cust_id", "x"])
    joined = a.join(b, "cust_id")
    assert joined.columns == ["cust_id", "x", "x"]
    with pytest.raises(Exception):
        # ambiguous column reference - this is why the helper exists
        bmi.drop_dupe_columns(joined)


def test_add_ratio_features(spark):
    cols = ("cust_id string, credit_limit double, card_bal double, dda_avg_bal double, sav_avg_bal double, "
            "loan_bal double, total_rev_12m double, fee_3m double, total_bal double, product_cnt int, "
            "deposit_cnt int, withdrawal_cnt int, total_bal_l1 double")
    df = spark.createDataFrame([("C1", 1000.0, 250.0, 100.0, 100.0, 50.0, 400.0, 25.0, 900.0, 3, 10, None, 450.0),
                                ("C2", 0.0, 10.0, 0.0, 0.0, 5.0, 0.0, 1.0, 0.0, 0, None, 2, 0.0)], cols)
    out = {r["cust_id"]: r for r in bmi.add_ratio_features(df).take(2)}
    assert out["C1"]["card_util_ratio"] == 0.25
    assert out["C1"]["loan_to_dep_ratio"] == 0.25
    assert out["C1"]["fee_to_rev_ratio"] == 0.25
    assert out["C1"]["bal_per_product"] == 300.0
    assert out["C1"]["net_flow_cnt"] == 10
    assert out["C1"]["total_bal_pct_chg"] == 1.0
    assert out["C2"]["card_util_ratio"] == 0.0
    assert out["C2"]["loan_to_dep_ratio"] is None
    assert out["C2"]["net_flow_cnt"] == -2
    assert out["C2"]["total_bal_pct_chg"] is None


def test_winsorize_no_columns(spark):
    df = spark.createDataFrame([(1,)], ["unrelated"])
    assert bmi.winsorize(df) is df


def test_feature_descriptions_known():
    # descriptions also cover categoricals and a few helper columns that never reach the model
    extra = set(bmi.FEATURE_DESCRIPTIONS) - set(spark_model_config.feature_cols)
    assert set(spark_model_config.categorical_cols) <= extra | set(spark_model_config.feature_cols)
    assert len(extra) < 10


# ------------------------------------------------------------
# moved in from test_label_builder.py
@pytest.mark.parametrize("p,n,exp", [("202507", 3, "202510"), ("202511", 3, "202602"), ("202512", 1, "202601"),
                                     ("202501", 0, "202501"), ("202506", 25, "202707")])
def test_next_period(p, n, exp):
    assert lb._next_period(p, n) == exp


def test_outcome_window():
    assert lb.OUTCOME_WINDOW_MONTHS == 3
    assert lb.MIN_ACTIVE_BAL > 0


def test_label_rate(spark):
    df = spark.createDataFrame([(1,), (0,), (0,), (1,)], ["attrition_flag"])
    assert lb.label_rate(df) == 0.5


def test_label_rate_empty(spark):
    df = spark.createDataFrame([(1,)], ["attrition_flag"]).limit(0)
    assert lb.label_rate(df) == 0.0


def test_holdings_table():
    assert lb.HOLDINGS_TBL.endswith(".core_product_holdings")
