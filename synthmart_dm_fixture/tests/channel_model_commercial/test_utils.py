import pytest

pytest.importorskip("pyspark")

from synthmart.channel_model_commercial import utils as cu


def test_in_list():
    assert cu.in_list(["WIRE", "ACH_DR"]) == "('WIRE','ACH_DR')"


def test_parquet_path():
    assert cu.parquet_path("2025-07-27", "202507") == \
        "/tables/SYNTH_MART/CHANNEL_COMM/FD_CHANNEL_COMM_2025-07-27/202507.parquet"


@pytest.fixture
def frame(spark):
    return spark.createDataFrame(
        [("C1", 3, 2.5, "x")], "cust_id string, wire_cnt int, total_bal double, note string")


def test_numeric_columns(frame):
    assert cu.numeric_columns(frame) == ["wire_cnt", "total_bal"]


def test_align_columns_adds_and_orders(frame):
    out = cu.align_columns(frame, ["total_bal", "ach_cnt", "cust_id"])
    assert out.columns[:3] == ["total_bal", "ach_cnt", "cust_id"]
    assert out.columns[3:] == ["wire_cnt", "note"]
    assert out.first()["ach_cnt"] == 0


def test_safe_share(spark):
    df = spark.createDataFrame([(1.0, 4.0), (1.0, 0.0)], ["n", "d"])
    vals = [r["s"] for r in df.select(cu.safe_share("n", "d").alias("s")).take(2)]
    assert vals == [0.25, 0.0]


def test_checking_dataframe_values(frame):
    cu.checking_dataframe_values(frame, "x")
    with pytest.raises(AssertionError):
        cu.checking_dataframe_values(frame.limit(0), "x")


# def test_sql_helper_logs(spark):
#     # SqlHelper builds a SQLContext, which logs a deprecation warning per call on spark 3+
#     h = cu.SqlHelper(spark, verbose=False)
#     h.run("select 1 as x", "one")
#     assert h.sql_log[0]["label"] == "one"


def test_in_list_single_and_empty():
    assert cu.in_list(["WIRE"]) == "('WIRE')"
    assert cu.in_list([]) == "()"


def test_parquet_path_matches_feature_utils():
    from synthmart.features.feature_utils import build_parquet_path
    from synthmart.channel_model_commercial.config import cfg
    assert cu.parquet_path("2025-07-27", "202507") == build_parquet_path(cfg.data_mart_name, cfg.area,
                                                                          "2025-07-27", "202507")


def test_numeric_columns_decimal(spark):
    from decimal import Decimal
    df = spark.createDataFrame([("C1", Decimal("1.50"), True)], "cust_id string, bal decimal(18,2), flag boolean")
    assert cu.numeric_columns(df) == ["bal"]


def test_align_columns_no_change(frame):
    out = cu.align_columns(frame, ["cust_id", "wire_cnt", "total_bal", "note"])
    assert out.columns == ["cust_id", "wire_cnt", "total_bal", "note"]
