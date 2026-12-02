import datetime
import sys
from unittest.mock import MagicMock, call

import pytest

from .mock_helpers import SYNTHMART_CHAIN, SparkMock, install_mocks, load_module, real_config_class, real_monthsix_module, rm_file

_MOCKED = [
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
    "pyspark.sql.window",
    "pyspark.sql.types",
    "lakeio",
    "lakeio.config",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.preprocess",
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.Utils.maximum_date",
    "synthmart.retention_model.Utils.monthsix_four",
    "synthmart.retention_model.Utils.decrypt",
    "synthmart.retention_model.Utils.change_lowercase",
    "synthmart.retention_model.Utils.Spark_session",
]

VAR = "2023-05-31"
# monthsix("2023-05-31"): Nov 2022 .. Apr 2023, first / last day of each month
TW_MON = ["2022-11-01", "2022-11-30", "2022-12-01", "2022-12-31", "2023-01-01", "2023-01-31",
          "2023-02-01", "2023-02-28", "2023-03-01", "2023-03-31", "2023-04-01", "2023-04-30"]

BUILDERS = [
    "bsb_customers",
    "customer_address_change",
    "customer_callcount",
    "customer_dep_sav_tm_attr",
    "customer_digital",
    "customer_dpst_trans",
    "customer_loan_balances",
    "customer_merchant",
    "customer_otherattribute",
    "customer_revenue",
    "customer_snapshotattribute",
    "customer_attribute",
    "customer_lastcr",
]


def _load(monkeypatch, oracle=False):
    mocks = install_mocks(monkeypatch, _MOCKED)
    smb_mock = mocks["synthmart"]
    rm_mock = mocks["synthmart.retention_model"]
    smb_mock.retention_model = rm_mock
    rm_mock.Utils = mocks["synthmart.retention_model.Utils"]

    mocks["lakeio.config"].get_config.return_value = {"use_oracle_population": oracle}
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    mocks["synthmart.retention_model.Utils.maximum_date"].recent_date.return_value = "2022-01-01"
    real_m6 = real_monthsix_module()
    mocks["synthmart.retention_model.Utils.monthsix_four"].monthsix = real_m6.monthsix
    mocks["synthmart.retention_model.Utils.monthsix_four"].monthsix_four = real_m6.monthsix_four

    mod = load_module(rm_file("features.py"))
    return mod, mocks


def _features(monkeypatch, oracle=False):
    mod, mocks = _load(monkeypatch, oracle)
    f = mod.features(SparkMock(name="spark"))
    return mod, mocks, f


# ------------------------------------------------------------------------------------------------------
# structure (mocked pyspark)
# ------------------------------------------------------------------------------------------------------
def test_module_loads(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "features")


@pytest.mark.parametrize("name", BUILDERS + ["cust_account", "cust_account_no", "feature_summary"])
def test_builder_exists(monkeypatch, name):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod.features, name)


def test_retired_builders_only_in_a_string(monkeypatch):
    # customer_communication / customer_branch_visits live in a triple quoted string inside the class
    mod, _ = _load(monkeypatch)
    assert not hasattr(mod.features, "customer_communication")
    assert not hasattr(mod.features, "customer_branch_visits")


def test_unused_launch_spark_import_kept(monkeypatch):
    mod, mocks = _load(monkeypatch)
    assert mod.launch_spark is mocks["synthmart.retention_model.Utils.Spark_session"].launch_spark


def test_init_reads_config_and_builds_preprocess(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    mocks["lakeio.config"].get_config.assert_called_once_with("synthmart.retention_model", "config.yml")
    mocks["synthmart.retention_model.preprocess"].preprocess.assert_called_once_with(f.spark)
    assert f.use_oracle_population is False
    assert f._cache == {}
    assert f.data_mart_name == "SYNTH_MART"


def test_init_without_spark_uses_get_or_create(monkeypatch):
    mod, mocks = _load(monkeypatch)
    f = mod.features()
    builder = mocks["pyspark.sql"].SparkSession.builder
    assert builder.getOrCreate.called
    assert f.spark is builder.getOrCreate.return_value


def test_cust_account_hive_path_and_cache(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    df = f.cust_account(VAR)
    f.preprocess.customer.assert_called_once_with(VAR)
    f.preprocess.customer_account.assert_called_once_with()
    assert not f.preprocess.customer_oracle.called
    assert f._cache["cust_account_" + VAR] is df
    assert f.cust_account(VAR) is df
    assert f.preprocess.customer.call_count == 1


def test_cust_account_oracle_path(monkeypatch):
    mod, mocks, f = _features(monkeypatch, oracle=True)
    f.cust_account(VAR)
    f.preprocess.customer_oracle.assert_called_once_with(VAR)
    assert f.preprocess.product_oracle.called
    assert not f.preprocess.customer.called
    lower = mocks["synthmart.retention_model.Utils.change_lowercase"].to_lowercase_cols
    assert lower.call_count == 4


def test_cust_account_broadcasts_product(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.cust_account(VAR)
    F = mocks["pyspark.sql.functions"]
    F.broadcast.assert_called_once_with(f.preprocess.product.return_value)


def test_bsb_customers_cached_per_date(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.cust_account = MagicMock(name="cust_account")
    a = f.bsb_customers(VAR)
    b = f.bsb_customers(VAR)
    f.bsb_customers("2023-04-30")
    assert a is b
    assert f.cust_account.call_count == 2


def test_cust_account_no_dates_and_decrypt(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.bsb_customers = MagicMock(name="bsb_customers")
    res = f.cust_account_no(VAR)
    recent = mocks["synthmart.retention_model.Utils.maximum_date"].recent_date
    assert recent.call_args_list == [
        call("synth_raw_ref.ref_retail_cust_h", VAR, "<"),
        call("synth_raw_ref.ref_nonretail_cust_h", VAR, "<"),
        call("synth_raw_ref.ref_acct_bridge_h", VAR, "<"),
        call("synth_raw_ref.ref_acct_h", VAR, "<"),
    ]
    f.preprocess.customer_retail_nonretail.assert_called_once_with("2022-01-01", "2022-01-01")
    f.preprocess.account_rf.assert_called_once_with("2022-01-01", VAR)
    decrypt = mocks["synthmart.retention_model.Utils.decrypt"].decrypt
    assert decrypt.call_args[0][1] == ["ar_unq_id_in_src_sys"]
    assert f._cache["cust_account_no_" + VAR] is res


def test_address_change_reference_dates(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.bsb_customers = MagicMock(name="bsb_customers")
    f.customer_address_change(VAR)
    recent = mocks["synthmart.retention_model.Utils.maximum_date"].recent_date
    calls = recent.call_args_list
    assert len(calls) == 14
    retail = [c[0] for c in calls if c[0][0] == "synth_raw_ref.ref_retail_cust_h"]
    assert [c[1] for c in retail] == [TW_MON[i] for i in (0, 1, 3, 5, 7, 9, 11)]
    assert [c[2] for c in retail] == ["<"] + ["<="] * 6
    assert f.preprocess.customer_retail_nonretail.call_count == 7


def test_callcount_uses_last_three_months(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.bsb_customers = MagicMock(name="bsb_customers")
    f.customer_callcount(VAR)
    f.preprocess.cc_callcount.assert_called_once_with("2023-02-01", "2023-04-30")
    # the docstring still says six months
    assert "6 months" in mod.features.customer_callcount.__doc__


def test_lastcr_same_window(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.bsb_customers = MagicMock(name="bsb_customers")
    f.customer_lastcr(VAR)
    f.preprocess.cc_last_callreason_q1.assert_called_once_with(TW_MON[6], TW_MON[11])
    f.preprocess.cc_last_callreason_q2.assert_called_once_with(TW_MON[6], TW_MON[11])


def test_dep_sav_tm_attr_debug_prints(monkeypatch, capsys):
    mod, mocks, f = _features(monkeypatch)
    f.cust_account_no = MagicMock(name="cust_account_no")
    f.customer_dep_sav_tm_attr(VAR)
    out = capsys.readouterr().out
    assert "GGGGGGG" in out and "eeeeeeeeee" in out
    f.preprocess.deposit_savings_balance.assert_called_once_with("2022-01-01", "2022-01-01", "2022-01-01")
    tables = [c[0][0] for c in mocks["synthmart.retention_model.Utils.maximum_date"].recent_date.call_args_list]
    assert tables == ["synth_raw_dep.dp_master_h", "synth_raw_dep.sv_master_h", "synth_raw_tm.td_master_h"]


def test_dep_sav_tm_docstring_copy_pasted(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert mod.features.customer_dep_sav_tm_attr.__doc__.startswith("Function reads the CC tables")
    assert mod.features.customer_loan_balances.__doc__.startswith("Function reads the CC tables")


def test_loan_balances_decrypts_loan_ids(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.cust_account_no = MagicMock(name="cust_account_no")
    f.customer_loan_balances(VAR)
    mocks["synthmart.retention_model.Utils.maximum_date"].recent_date.assert_called_once_with(
        "synth_raw_ln.loan_master_h", VAR, "<")
    decrypt = mocks["synthmart.retention_model.Utils.decrypt"].decrypt
    decrypt.assert_called_once_with(f.preprocess.loan_balance.return_value, ["unq_id_in_src_sys"])


def test_digital_reads_recent_partition(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.bsb_customers = MagicMock(name="bsb_customers")
    f.customer_digital(VAR)
    f.preprocess.digital_activity.assert_called_once_with("2022-01-01")


def test_dpst_trans_one_scan_and_unpersist(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    df1 = MagicMock(name="df1")
    f.cust_account_no = MagicMock(return_value=MagicMock(cache=MagicMock(return_value=df1)))
    f.logger = MagicMock(name="logger")
    f.customer_dpst_trans(VAR)
    f.preprocess.deposit_trans_full_range.assert_called_once_with(TW_MON, df1)
    df_all = f.preprocess.deposit_trans_full_range.return_value.cache.return_value
    assert df1.unpersist.called and df_all.unpersist.called
    # info() with extra positional args but no placeholder in the message
    odd = [c for c in f.logger.info.call_args_list if len(c[0]) > 1 and "%" not in c[0][0]]
    assert odd


@pytest.mark.parametrize("purpose,n_dates", [("training", 10), ("scoring", 6)])
def test_revenue_dates_by_purpose(monkeypatch, capsys, purpose, n_dates):
    mod, mocks, f = _features(monkeypatch)
    f.bsb_customers = MagicMock(name="bsb_customers")
    f.customer_revenue(VAR, purpose=purpose)
    dates = f.preprocess.account_profit_revenue.call_args[0][0]
    assert len(dates) == n_dates
    assert dates[0] == "2022-11-30"
    out = capsys.readouterr().out
    assert "Cus_revenue\n" in out and "Cus_revenue1" in out and "Cus_revenue2" in out


def test_snapshot_other_and_attribute_sources(monkeypatch):
    mod, mocks, f = _features(monkeypatch)
    f.bsb_customers = MagicMock(name="bsb_customers")
    f.customer_snapshotattribute(VAR)
    f.customer_otherattribute(VAR)
    f.customer_attribute(VAR)
    f.customer_merchant(VAR)
    f.preprocess.customer_snapshot.assert_called_once_with(VAR)
    f.preprocess.segment_code.assert_called_once_with()
    f.preprocess.customer.assert_called_once_with(VAR)
    f.preprocess.merchant_services.assert_called_once_with(VAR)


def test_feature_summary_warns_on_fan_out(monkeypatch, capsys):
    mod, mocks, f = _features(monkeypatch)
    df = MagicMock(name="df")
    df.count.return_value = 3
    df.select.return_value.distinct.return_value.count.return_value = 2
    df.columns = ["cust_key", "callcategory", "callreason"]
    assert f.feature_summary(df, "customer_lastcr") == (3, 2)
    assert "WARNING customer_lastcr" in capsys.readouterr().out


# ------------------------------------------------------------------------------------------------------
# tiny local Spark: the real builders on hand-made frames (preprocess replaced by a mock)
# ------------------------------------------------------------------------------------------------------
@pytest.fixture
def real_features(spark, monkeypatch):
    import synthmart.retention_model.features as fm
    monkeypatch.setattr(fm, "recent_date", lambda table, d, samedayinc="<=": "2023-05-30")
    f = fm.features(spark)
    f.preprocess = MagicMock(name="preprocess")
    return fm, f


POP_SCHEMA = "cust_key string, cust_seq string, tax_id string, web_banking_nbr string, cust_id string, cust_name string"


def _population(spark, rows):
    return spark.createDataFrame(rows, POP_SCHEMA)


@pytest.mark.spark
def test_cust_account_dedup_and_filters(spark, real_features):
    fm, f = real_features
    f.preprocess.customer.return_value = spark.createDataFrame([
        ("0000000000001", "1", None, "T1", "W1", "ID1", "Alpha LLC", "2020-01-01"),
        ("0000000000001", "2", None, "T1", "W1", "ID1", "Alpha LLC", "2024-06-01"),
        ("0000000000002", "1", None, "T2", "W2", "ID2", "Beta Inc", "2021-01-01"),
        ("0000000000003", "1", "2022-01-01", "T3", "W3", "ID3", "Gamma Co", "2021-01-01"),
        ("0000000000004", "1", "2030-01-01", "T4", "W4", "ID4", "Delta Ltd", "2021-01-01"),
    ], "cust_key string, cust_seq string, close_dt string, tax_id string, web_banking_nbr string, "
       "cust_id string, cust_name string, create_business_dt string")
    f.preprocess.customer_account.return_value = spark.createDataFrame(
        [("0000000000001", "1", "A1"), ("0000000000002", "1", "A2"), ("0000000000003", "1", "A3"),
         ("0000000000004", "1", "A4")], "cust_key string, cust_seq string, ar_id string")
    f.preprocess.account.return_value = spark.createDataFrame(
        [("A1", None, "P1", "SMB_SEG"), ("A2", None, "P1", "RETAIL"), ("A3", None, "P1", "SMB_SEG"),
         ("A4", "2024-01-01", "P1", "SMB_SEG")],
        "ar_id string, close_dt string, product_cd string, business_segment_cd string")
    f.preprocess.product.return_value = spark.createDataFrame([("P1",)], "product_cd string")

    rows = {r["cust_key"]: r["cust_seq"] for r in f.cust_account(VAR).collect()}
    assert rows == {"0000000000001": "2", "0000000000004": "1"}

    pop = f.bsb_customers(VAR)
    # "count" does not contain "cnt", so the groupBy().count() column survives the filter
    assert "count" in pop.columns
    assert pop.count() == 2


@pytest.mark.spark
def test_customer_merchant_month_bucket(spark, real_features):
    fm, f = real_features
    f._cache["bsb_customers_" + VAR] = _population(spark, [
        ("K1", "1", "T1", "W1", "I1", "N1"), ("K2", "1", "T2", "W2", "I2", "N2"), ("K3", "1", "T3", "W3", "I3", "N3")])
    f.preprocess.merchant_services.return_value = spark.createDataFrame(
        [("T1", "2023-01-15", None, "Y"), ("T2", "2019-06-30", None, "Y"), ("T2", "2023-05-10", None, "Y")],
        "tax_id string, mer_date_open string, mer_last_deposit_date string, mer_current_ind string")
    res = {r["cust_key"]: (r["merchant_accounts"], r["merchant_services"]) for r in f.customer_merchant(VAR).collect()}
    assert res["K1"] == (1, 3)        # opened in January -> third month-end (2023-01-31)
    assert res["K2"] == (2, 1)        # 2019 account -> 1; the May 2023 account is after the last month-end -> 0
    assert res["K3"] == (0, 0)


def _revenue_frames(spark, f, amounts):
    f._cache["bsb_customers_" + VAR] = _population(spark, [(k, "1", "T", "W", "I", "N") for k in amounts])
    f.preprocess.customer_account.return_value = spark.createDataFrame(
        [(k, "1", "A_" + k) for k in amounts], "cust_key string, cust_seq string, ar_id string")
    f.preprocess.account.return_value = spark.createDataFrame(
        [("A_" + k, None, "2010-01-01") for k in amounts], "ar_id string, close_dt string, open_dt string")
    months = sorted(real_monthsix_module().monthsix_four(VAR, "rev_").keys())
    rows = []
    for k, vals in amounts.items():
        for d, v in zip(months, vals):
            rows.append(("A_" + k, datetime.datetime.strptime(d, "%Y-%m-%d").date(), float(v)))
    f.preprocess.account_profit_revenue.return_value = spark.createDataFrame(
        rows, "ar_id string, business_date date, revenue_amount double")


@pytest.mark.spark
def test_customer_revenue_label_uses_four_lowest_backward_months(spark, real_features):
    fm, f = real_features
    _revenue_frames(spark, f, {
        "K1": [100, 100, 100, 100, 1000, 1000, 10, 10, 10, 10],
        "K2": [10, 10, 10, 10, 10, 10, 8, 8, 8, 8],
    })
    out = {r["cust_key"]: r for r in f.customer_revenue(VAR, purpose="training").collect()}
    assert out["K1"]["avg_bck"] == 100.0          # not 400 (the mean of all six)
    assert out["K1"]["avg_fwd"] == 10.0
    assert out["K1"]["per_dec"] == 90.0
    assert out["K1"]["target_label"] == 1
    assert out["K2"]["target_label"] == 0
    assert out["K1"]["rev_6"] == 1000.0 and out["K1"]["rev_10"] == 10.0


@pytest.mark.spark
def test_customer_revenue_scoring_keeps_arr_bck(spark, real_features):
    fm, f = real_features
    _revenue_frames(spark, f, {"K1": [1, 2, 3, 4, 5, 6, 0, 0, 0, 0]})
    df = f.customer_revenue(VAR, purpose="scoring")
    assert "arr_bck" in df.columns            # .drop("null") drops nothing
    assert "target_label" not in df.columns and "rev_7" not in df.columns
    assert df.collect()[0]["avg_bck"] == 2.5


@pytest.mark.spark
def test_customer_callcount_counts_call_days(spark, real_features):
    fm, f = real_features
    f._cache["bsb_customers_" + VAR] = _population(spark, [("K1", "1", "T", "W", "I", "N"), ("K2", "1", "T", "W", "I", "N")])
    f.preprocess.cc_callcount.return_value = spark.createDataFrame(
        [("K1", datetime.date(2023, 3, 1)), ("K1", datetime.date(2023, 4, 2))], "cust_key string, calleddate date")
    res = {r["cust_key"]: r["callcount"] for r in f.customer_callcount(VAR).collect()}
    assert res == {"K1": 2, "K2": 0}


@pytest.mark.spark
def test_dep_sav_tm_attr_156_columns(spark, real_features):
    fm, f = real_features
    f._cache["cust_account_no_" + VAR] = spark.createDataFrame(
        [("K1", "X1", "DD"), ("K1", "X2", "TD"), ("K2", "X3", "IL")],
        "cust_key string, ar_unq_id_in_src_sys string, ra_prodcode string")
    cols = ["dpm_mtype", "unq_id_in_src_sys", "dpm_account", "dpm_balcur", "dpm_nsfitems", "dpm_nsfretck", "dpm_odcount"]
    cols += ["ls_dpm_%s_%d" % (s, i) for s in ["balavg", "ody", "nsfretcky", "nsfy"] for i in range(1, 13)]
    rows = [tuple(["D", "X1", "1"] + [100] + [1] * (len(cols) - 4)),
            tuple(["T", "X2", "2"] + [50] + [1] * (len(cols) - 4))]
    f.preprocess.deposit_savings_balance.return_value = spark.createDataFrame(rows, cols)
    out = f.customer_dep_sav_tm_attr(VAR)
    assert len(out.columns) == 157
    assert "DD_ls_dpm_balavg_1" in out.columns and "TI_ls_dpm_nsfy_12" in out.columns
    res = {r["cust_key"]: r for r in out.collect()}
    assert res["K1"]["DD_dpm_balcur"] == 100 and res["K1"]["TD_dpm_balcur"] == 50
    assert res["K1"]["TI_dpm_balcur"] is None
    assert res["K2"]["DD_dpm_balcur"] is None
