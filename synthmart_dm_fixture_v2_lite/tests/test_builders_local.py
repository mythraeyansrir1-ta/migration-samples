"""Builder logic on tiny local frames. preprocess is replaced by a stub, so no Hive / Kudu / Oracle is touched."""
import pytest

pytest.importorskip("pyspark")

import pyspark.sql.functions as F

from synthmart.retention_model.features import features
from synthmart.retention_model.delta_features import create_delta_features, delta_column_names
from synthmart.retention_model.utils import impute, decrypt, changecase, to_lowercase_cols
from synthmart.retention_model.spark_model_config import spark_model_config as cfg

DATE = "2025-07-31"
MEASURES = ["ods_tramt", "ods_trcnt", "card_pin_debit", "card_credit", "ach_credit", "ach_debit", "zelle_credit",
            "zelle_debit", "wire_credit", "wire_debit", "atm_credit", "atm_debit"]


class _StubPreprocess:
    """Stands in for preprocess: returns small frames shaped like the Hive reads."""

    def __init__(self, spark):
        self.spark = spark

    def customer(self, var):
        return self.spark.createDataFrame(
            [("1", "01", "2015-03-01"), ("2", "01", "2024-01-15")],
            ["cust_key", "cust_seq", "first_acct_open_dt"]).withColumn("first_acct_open_dt",
                                                                        F.to_date("first_acct_open_dt"))

    def customer_account(self):
        return self.spark.createDataFrame(
            [("1", "01", "A1"), ("1", "01", "A2"), ("2", "01", "A3")], ["cust_key", "cust_seq", "ar_id"])

    def account(self):
        rows = [("A1", "2015-03-01", None), ("A2", "2025-03-15", None), ("A3", "2024-01-15", "2025-02-10")]
        return self.spark.createDataFrame(rows, "ar_id string, open_dt string, close_dt string") \
            .withColumn("open_dt", F.to_date("open_dt")).withColumn("close_dt", F.to_date("close_dt"))

    def account_profit_revenue(self, dates, ar_ids=None):
        rows = []
        for i, d in enumerate(dates):
            rows.append(("A1", d, 100.0 + i, 40.0, 5.0))
            rows.append(("A2", d, 10.0, 1.0, 0.0))
        rows.append(("A3", dates[0], 50.0, 20.0, 2.0))
        return self.spark.createDataFrame(
            rows, ["ar_id", "business_date", "revenue_amount", "net_interest_income_amount", "fee_amount"]) \
            .withColumn("business_date", F.to_date("business_date"))


@pytest.fixture()
def builder(spark):
    f = features.__new__(features)
    f.spark = spark
    f.preprocess = _StubPreprocess(spark)
    f._cache = {}
    f.bsb_customers = lambda var: spark.createDataFrame([("1", "01"), ("2", "01")], ["cust_key", "cust_seq"])
    return f


def _txn_frame(spark):
    cols = ["cust_key"] + [m + str(i) for i in range(6) for m in MEASURES]
    row1 = ["1"] + [10.0] * (len(cols) - 1)
    row2 = ["2"] + [0.0] * (len(cols) - 1)
    return spark.createDataFrame([row1, row2], cols)


def test_customer_revenue_blocks(builder):
    df = builder.customer_revenue(DATE, purpose="scoring")
    row = {r["cust_key"]: r for r in df.collect()}
    assert [c for c in df.columns if c[-1].isdigit()] == \
        ["rev_%d" % i for i in range(1, 7)] + ["nii_%d" % i for i in range(1, 7)] + ["fee_%d" % i for i in range(1, 7)]
    # A1 + A2 per month-end; rev_1 is the oldest month (index 0 -> 100 + 10)
    assert row["1"]["rev_1"] == 110.0 and row["1"]["rev_6"] == 115.0
    assert row["1"]["nii_3"] == 41.0 and row["1"]["fee_6"] == 5.0
    assert row["2"]["rev_1"] == 50.0 and row["2"]["rev_2"] == 0.0
    # avg_bck = mean of the four lowest backward months
    assert row["1"]["avg_bck"] == pytest.approx((110 + 111 + 112 + 113) / 4.0)


def test_txn_revenue_mix(builder, spark):
    rev = builder.customer_revenue(DATE, purpose="scoring")
    mix = builder.customer_txn_revenue_mix(DATE, txn=_txn_frame(spark), rev=rev)
    row = {r["cust_key"]: r for r in mix.collect()}
    assert row["1"]["rev_per_tramt_1"] == pytest.approx(11.0)
    # debit = 4 channels + card_pin_debit = 50, credit = 4 channels + card_credit = 50
    assert row["1"]["debit_credit_ratio0"] == pytest.approx(1.0)
    assert row["2"]["rev_per_tramt_1"] is None and row["2"]["debit_credit_ratio5"] is None
    assert len(mix.columns) == 13


def test_mix_clips_ratios(builder, spark):
    rev = spark.createDataFrame([("1",) + (5000.0,) * 6], ["cust_key"] + ["rev_%d" % i for i in range(1, 7)])
    txn = _txn_frame(spark).filter("cust_key = '1'").withColumn("ods_tramt0", F.lit(1.0))
    row = builder.customer_txn_revenue_mix(DATE, txn=txn, rev=rev).collect()[0]
    assert row["rev_per_tramt_1"] == 1000.0


def test_customer_attribute(builder):
    row = {r["cust_key"]: r for r in builder.customer_attribute(DATE).collect()}
    # customer 1 held A1 all along and opened A2 in March
    assert [row["1"]["no_of_products_%d" % i] for i in range(1, 7)] == [1, 1, 1, 2, 2, 2]
    # customer 2 closed A3 in February
    assert [row["2"]["no_of_products_%d" % i] for i in range(1, 7)] == [1, 1, 0, 0, 0, 0]
    assert row["1"]["relationship_age"] == pytest.approx(10.42, abs=0.01)


def test_delta_features_values(spark):
    cols = ["cust_key"] + ["ods_tramt%d" % i for i in range(6)] + \
        [s + str(i) for s in ["no_of_products_", "rev_", "nii_", "fee_", "rev_per_tramt_"] for i in range(1, 7)]
    vals = ["1"] + [1.0, 1.0, 1.0, 2.0, 2.0, 4.0] + [float(i) for i in range(1, 7)] * 5
    out = create_delta_features(spark.createDataFrame([vals], cols), DATE).collect()[0]
    assert out["ods_tramtC0_avg"] == pytest.approx(8.0 / 3)
    assert out["ods_tramtC1_avg"] == 1.0
    assert out["ods_tramtM0_M1_diff"] == 2.0
    assert out["ods_tramtC0_C1_perc"] == pytest.approx((8.0 / 3 - 1) * 100)
    assert out["rev_C0_avg"] == 5.0 and out["rev_C1_avg"] == 2.0 and out["rev_C0_C1_diff"] == 3.0


def test_delta_features_on_full_contract(spark):
    vals = []
    for c in cfg.scoring_columns:
        vals.append("x" if c in ("cust_key", "cust_type", "period", "lifestyle_segment", "value_segment")
                    or c.endswith("_ind") else 1.0)
    df = spark.createDataFrame([vals], cfg.scoring_columns)
    out = create_delta_features(df, DATE)
    assert out.columns == cfg.scoring_columns + delta_column_names(cfg.scoring_columns)


def test_impute_fills_by_type(spark):
    df = spark.createDataFrame([("1", None, None), (None, 2.0, 3)], "a string, b double, c int")
    rows = sorted(impute(df).collect(), key=lambda r: r["a"])
    assert rows[0]["a"] == "1" and rows[0]["b"] == 0.0 and rows[0]["c"] == 0
    assert rows[1]["a"] == "unknown"


def test_decrypt_builds_udf_expression(spark):
    df = spark.createDataFrame([("x", "y")], ["ar_unq_id_in_src_sys", "other"])
    # default.decrypt only exists in the cluster metastore; only check the generated plan text
    with pytest.raises(Exception) as e:
        decrypt(df, ["ar_unq_id_in_src_sys"])
    assert "decrypt" in str(e.value).lower()


def test_casing_helpers(spark):
    df = spark.createDataFrame([(1, 2)], ["CUST_KEY", "Ar_Id"])
    assert changecase(df).columns == ["cust_key", "ar_id"]
    assert to_lowercase_cols(df).columns == ["cust_key", "ar_id"]
