import re
import sys
from unittest.mock import MagicMock, call

import pytest

from .mock_helpers import SYNTHMART_CHAIN, SparkMock, install_mocks, load_module, real_config_class, real_monthsix_module, rm_file

_MOCKED = [
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
    "pyspark.sql.types",
    "lakeio",
    "lakeio.vault",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.Utils.Spark_oracle",
    "synthmart.retention_model.Utils.change_lowercase",
    "synthmart.retention_model.Utils.change_dt",
    "synthmart.retention_model.Utils.decrypt",
    "synthmart.retention_model.Utils.monthsix_four",
]

VAR = "2023-05-31"
TW_MON = ["2022-11-01", "2022-11-30", "2022-12-01", "2022-12-31", "2023-01-01", "2023-01-31",
          "2023-02-01", "2023-02-28", "2023-03-01", "2023-03-31", "2023-04-01", "2023-04-30"]

METHODS = [
    "customer", "customer_account", "account", "product",
    "customer_oracle", "customer_account_oracle", "account_oracle", "product_oracle",
    "customer_retail_nonretail", "customer_account_rf", "account_rf",
    "cc_callcount", "cc_last_callreason_q1", "cc_last_callreason_q2",
    "dep_sav_tm_cols", "deposit_savings_balance", "loan_balance", "digital_activity",
    "deposit_trans", "deposit_trans_full_range", "merchant_services", "segment_code",
    "customer_snapshot", "account_profit_revenue", "account_revenue",
    "account_profit_revenue_oracle", "account_profit_revenue_loadk",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    smb_mock = mocks["synthmart"]
    rm_mock = mocks["synthmart.retention_model"]
    utils_mock = mocks["synthmart.retention_model.Utils"]
    smb_mock.retention_model = rm_mock
    rm_mock.Utils = utils_mock

    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    real_m6 = real_monthsix_module()
    utils_mock.monthsix_four.monthsix = real_m6.monthsix
    utils_mock.monthsix_four.monthsix_four = real_m6.monthsix_four
    mocks["lakeio.vault"].get_secret.return_value = "CHANGE_ME"

    mod = load_module(rm_file("preprocess.py"))
    return mod, mocks


def _pp(monkeypatch):
    mod, mocks = _load(monkeypatch)
    spark = SparkMock(name="spark")
    p = mod.preprocess(spark)
    return mod, mocks, p


def _sql(p, idx=-1):
    """Whitespace-normalised text of a spark.sql call."""
    text = p.spark.sql.call_args_list[idx][0][0]
    return " ".join(text.split())


# ------------------------------------------------------------------------------------------------------
# module / class shape
# ------------------------------------------------------------------------------------------------------
def test_module_loads(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "preprocess")


@pytest.mark.parametrize("name", METHODS)
def test_method_exists(monkeypatch, name):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod.preprocess, name)


def test_constants_are_fictional(monkeypatch):
    mod, _ = _load(monkeypatch)
    for host in mod.KUDU_MASTERS.split(","):
        assert host.split(":")[0].endswith(".invalid")
        assert host.endswith(":7051")
    assert mod.KUDU_SNAPSHOT_TABLE == "impala::synth_core.customer_monthly_snapshot"
    assert mod.MDM_ORACLE_HOST.split(":")[0].endswith(".invalid")
    assert mod.MDM_PASSWORD.startswith("CHANGE_ME")
    assert mod.HOME_PATH == "/home/workbench"


def test_revenue_and_transaction_lists(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert len(mod.REVENUE_AMOUNT_COLS) == 29
    assert mod.REVENUE_AMOUNT_COLS[0] == "revenue_amount"
    assert len(mod.TRANS_CHANNELS) == 8
    assert mod.TRANS_KINDS == ["credit", "debit", "credit_count", "debit_count"]


def test_init_defaults(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    assert p.ignore_keys == ("0000000000000", "2222222222222")
    assert p._cache == {}
    assert p.data_mart_name == "SYNTH_MART"


def test_init_without_spark(monkeypatch):
    mod, mocks = _load(monkeypatch)
    p = mod.preprocess()
    assert p.spark is mocks["pyspark.sql"].SparkSession.builder.getOrCreate.return_value


# ------------------------------------------------------------------------------------------------------
# population (Hive)
# ------------------------------------------------------------------------------------------------------
def test_customer_sql(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.customer(VAR)
    sql = _sql(p)
    assert "from synth_core.customer " in sql
    assert "cust_key not in ('0000000000000', '2222222222222')" in sql
    assert "to_date(first_acct_open_dt) <= date_sub(to_date('2023-05-31'), 180)" in sql
    assert "to_date(close_dt) as close_dt" in sql
    assert "to_date(create_business_dt) as create_business_dt" in sql


def test_customer_selects_20_columns(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.customer(VAR)
    select_part = _sql(p).split(" from ")[0].replace("select ", "", 1)
    assert len(select_part.split(",")) == 20


def test_customer_cached_per_date(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    first = p.customer(VAR)
    again = p.customer(VAR)
    p.customer("2023-04-30")
    assert p.spark.sql.call_count == 2
    # the cached frame comes back through toDF (fresh column ids for the self joins)
    assert again is first.toDF.return_value
    assert set(p._cache) == {"customer_2023-05-31", "customer_2023-04-30"}


def test_customer_account_double_equals(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.customer_account()
    sql = _sql(p)
    assert "from synth_core.customer_account" in sql
    assert "acct_holder_ind == 'Y'" in sql
    p.customer_account()
    assert p.spark.sql.call_count == 1


def test_account_and_product(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.account()
    assert "from synth_core.account" in _sql(p)
    assert "to_date(open_dt) as open_dt" in _sql(p)
    p.product()
    assert "from synth_core.product_hier" in _sql(p)
    assert set(p._cache) == {"account", "product"}


# ------------------------------------------------------------------------------------------------------
# population (Oracle twins)
# ------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("method,args,table", [
    ("customer_oracle", (VAR,), "SYNTH_ORA.CUSTOMER"),
    ("customer_account_oracle", (), "SYNTH_ORA.CUSTOMER_ACCOUNT"),
    ("account_oracle", (), "SYNTH_ORA.ACCOUNT"),
    ("product_oracle", (), "SYNTH_ORA.PRODUCT_HIER"),
])
def test_oracle_twins(monkeypatch, method, args, table):
    mod, mocks, p = _pp(monkeypatch)
    reader_fn = mocks["synthmart.retention_model.Utils.Spark_oracle"].get_oracle_reader
    getattr(p, method)(*args)
    reader_fn.assert_called_once_with(p.spark)
    key, query = reader_fn.return_value.option.call_args[0]
    assert key == "dbtable"
    assert "FROM " + table in query
    assert query.strip().endswith("alias_q")
    assert not p.spark.sql.called


def test_oracle_customer_tenure_rule(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.customer_oracle(VAR)
    query = mocks["synthmart.retention_model.Utils.Spark_oracle"].get_oracle_reader.return_value.option.call_args[0][1]
    assert "TO_DATE('2023-05-31','YYYY-MM-DD') - 180" in query
    # the Oracle twins are not cached
    p.customer_oracle(VAR)
    assert mocks["synthmart.retention_model.Utils.Spark_oracle"].get_oracle_reader.call_count == 2


# ------------------------------------------------------------------------------------------------------
# reference snapshots
# ------------------------------------------------------------------------------------------------------
def test_customer_retail_nonretail_union(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.customer_retail_nonretail("2023-05-29", "2023-05-30")
    sql = _sql(p)
    assert sql.count("union all") == 1
    assert "from synth_raw_ref.ref_retail_cust_h where ods_business_dt = '2023-05-29'" in sql
    assert "from synth_raw_ref.ref_nonretail_cust_h where ods_business_dt = '2023-05-30'" in sql
    assert "trim(rr_cust_no) as cust_number" in sql and "trim(rn_cust_no) as cust_number" in sql


def test_customer_account_rf_excludes_relationships(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.customer_account_rf("2023-05-30")
    sql = _sql(p)
    assert "from synth_raw_ref.ref_acct_bridge_h" in sql
    assert "rb_rel_nbr not in ('28','51','63','71','80')" in sql
    assert "ods_business_dt == '2023-05-30'" in sql


def test_account_rf_open_business_accounts(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.account_rf("2023-05-30", VAR)
    sql = _sql(p)
    assert "ra_type == 'B'" in sql
    assert "to_date(ra_dt_closed) > '2023-05-31'" in sql
    assert "ar_unq_id_in_src_sys" in sql


# ------------------------------------------------------------------------------------------------------
# contact centre
# ------------------------------------------------------------------------------------------------------
def test_cc_callcount_window(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.cc_callcount(TW_MON[6], TW_MON[11])
    sql = _sql(p)
    assert "updatedon >= '2023-02-01'" in sql
    assert "updatedon < date_add('2023-04-30', 1)" in sql
    assert "group by cust_key, to_date(updatedon)" in sql


def test_cc_last_callreason_queries(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.cc_last_callreason_q1(TW_MON[6], TW_MON[11])
    assert "max(id) as id" in _sql(p)
    assert "cast(updatedon as string) as updatedon" in _sql(p)
    p.cc_last_callreason_q2(TW_MON[6], TW_MON[11])
    sql = _sql(p)
    assert "inner join synth_feat.call_reason_lookup l on r.callreason = l.description" in sql
    assert "r.updatedon >= '2023-02-01'" in sql


# ------------------------------------------------------------------------------------------------------
# dep_sav_tm_cols (pure python)
# ------------------------------------------------------------------------------------------------------
STEMS = ["balavg", "ody", "nsfretcky", "nsfy"]


def test_dep_cols_demand(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    cols = p.dep_sav_tm_cols("d", "2025-01-31", "dpm", STEMS)
    assert len(cols) == 7 + 48
    assert cols[:3] == ["dpm_mtype as dpm_mtype", "unq_id_in_src_sys", "dpm_account as dpm_account"]
    assert cols[7] == "dpm_balavg_1 as ls_dpm_balavg_1"
    assert cols[-1] == "dpm_nsfy_12 as ls_dpm_nsfy_12"


def test_dep_cols_month_wrap(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    cols = p.dep_sav_tm_cols("d", "2025-11-30", "dpm", ["balavg"])
    monthly = cols[7:]
    assert monthly[0] == "dpm_balavg_11 as ls_dpm_balavg_1"
    assert monthly[1] == "dpm_balavg_12 as ls_dpm_balavg_2"
    assert monthly[2] == "dpm_balavg_1 as ls_dpm_balavg_3"
    assert monthly[11] == "dpm_balavg_10 as ls_dpm_balavg_12"


def test_dep_cols_time_deposits(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    cols = p.dep_sav_tm_cols("i", "2025-03-31", "tdm", STEMS)
    assert len(cols) == 7 + 48
    assert cols[4:7] == ["0 as tdm_nsfitems", "0 as tdm_nsfretck", "0 as tdm_odcount"]
    # balavg is one month behind (March snapshot reads February)
    assert cols[7] == "tdm_balavg_2 as ls_tdm_balavg_1"
    assert "0 as ls_tdm_ody_1" in cols and "0 as ls_tdm_nsfy_12" in cols


def test_dep_cols_time_deposit_january_wraps_to_december(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    cols = p.dep_sav_tm_cols("i", "2025-01-31", "tdm", ["balavg"])
    assert cols[7] == "tdm_balavg_12 as ls_tdm_balavg_1"


def test_dep_cols_loans(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    cols = p.dep_sav_tm_cols("out_", "2025-06-30", "out_prn_bal", [""])
    assert len(cols) == 12
    assert cols[0] == "out_prn_bal_6_ixr as ls_out_prn_bal_1"
    assert cols[-1] == "out_prn_bal_5_ixr as ls_out_prn_bal_12"


def test_dep_cols_unknown_param(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    assert p.dep_sav_tm_cols("x", "2025-06-30", "dpm", STEMS) == []


# ------------------------------------------------------------------------------------------------------
# master files
# ------------------------------------------------------------------------------------------------------
def test_deposit_savings_balance_positional_union(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.deposit_savings_balance("2023-05-30", "2023-05-29", "2023-05-28")
    sql = _sql(p)
    assert sql.count("union all") == 2
    assert "from synth_raw_dep.dp_master_h where ods_business_dt = '2023-05-30'" in sql
    assert "from synth_raw_dep.sv_master_h where ods_business_dt = '2023-05-29'" in sql
    assert "from synth_raw_tm.td_master_h where ods_business_dt = '2023-05-28'" in sql
    branches = sql.split("union all")
    assert all(len(b.split(" from ")[0].split(",")) == 55 for b in branches)


def test_loan_balance_sql(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.loan_balance("2023-05-30")
    sql = _sql(p)
    assert "cur_ln_bal_ixr as curr_bal_ln" in sql
    assert "out_prn_bal_5_ixr as ls_out_prn_bal_1" in sql
    assert len(re.findall(r"as ls_out_prn_bal_\d+", sql)) == 12
    # still encrypted here, features.customer_loan_balances decrypts it
    assert "decrypt" not in sql


def test_digital_activity_converts_timestamps(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    out = p.digital_activity("2023-05-30")
    changedt = mocks["synthmart.retention_model.Utils.change_dt"].changedt
    changedt.assert_called_once_with(p.spark.sql.return_value, "timestamp")
    assert out is changedt.return_value
    assert "from synth_raw_dig.digital_daily_h" in _sql(p)


# ------------------------------------------------------------------------------------------------------
# deposit transactions
# ------------------------------------------------------------------------------------------------------
def test_full_range_registers_acct_view(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    df1 = SparkMock(name="df1")
    p.deposit_trans_full_range(TW_MON, df1)
    df1.select.assert_called_once_with("ar_unq_id_in_src_sys")
    df1.select.return_value.distinct.return_value.createOrReplaceTempView.assert_called_once_with("_acct_ids")


def test_full_range_single_scan_case(monkeypatch, capsys):
    mod, mocks, p = _pp(monkeypatch)
    p.deposit_trans_full_range(TW_MON, SparkMock(name="df1"))
    assert p.spark.sql.call_count == 1
    sql = _sql(p)
    assert sql.count("from synth_feat.deposit_txn") == 1
    whens = re.findall(r"WHEN ods_trdatetime >= '([\d-]+)' AND ods_trdatetime < date_add\('([\d-]+)',1\) THEN (\d)", sql)
    # the CASE appears twice (select list and group by), 6 periods each, 0 = oldest month
    assert len(whens) == 12
    assert whens[0] == ("2022-11-01", "2022-11-30", "0")
    assert whens[5] == ("2023-04-01", "2023-04-30", "5")
    assert "ods_trdatetime >= '2022-11-01'" in sql
    assert "ods_trdatetime < date_add('2023-04-30',1)" in sql
    assert "IN (select ar_unq_id_in_src_sys from _acct_ids)" in sql
    assert "deposit_txn" in capsys.readouterr().out


def test_full_range_measure_list(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.deposit_trans_full_range(TW_MON, SparkMock(name="df1"))
    sql = _sql(p)
    channel_sums = re.findall(r"sum\((ach_trfr|inte_trfr|ach|teller|zelle|atm|wire|elec)_"
                              r"(credit_count|debit_count|credit|debit)\) as ", sql)
    assert len(channel_sums) == 32
    assert channel_sums[0] == ("ach", "credit")
    assert channel_sums[-1] == ("elec", "debit_count")
    assert "sum(card_purchase_debit + pin_purchase_debit) as card_pin_debit" in sql


def test_full_range_logger_extra_arg(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.logger = MagicMock(name="logger")
    p.deposit_trans_full_range(TW_MON, SparkMock(name="df1"))
    msg_args = p.logger.info.call_args[0]
    assert msg_args[0] == "deposit_trans_full_range query built in"
    assert len(msg_args) == 2


def test_deposit_trans_one_month(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.deposit_trans("2023-04-01", "2023-04-30", SparkMock(name="df1"))
    sql = _sql(p)
    assert "_period" not in sql
    assert "ods_trdatetime >= '2023-04-01'" in sql
    assert "group by unq_id_in_src_sys" in sql


# ------------------------------------------------------------------------------------------------------
# merchant / segments / snapshot
# ------------------------------------------------------------------------------------------------------
def test_merchant_services_open_before_run_date(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.merchant_services(VAR)
    sql = _sql(p)
    assert "from synth_core.merchant_services" in sql
    assert "to_date(date_open) < to_date('2023-05-31')" in sql
    assert "date_open as mer_date_open" in sql


def test_segment_code_left_join_cached(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.segment_code()
    p.segment_code()
    assert p.spark.sql.call_count == 1
    sql = _sql(p)
    assert "left join synth_core.segment_codes t1 on t.segment_ne = t1.segment_code" in sql
    assert "t.cust_key not in ('0000000000000', '2222222222222')" in sql


def test_customer_snapshot_kudu_read(monkeypatch, capsys):
    mod, mocks, p = _pp(monkeypatch)
    loaded = p.spark.read.format.return_value.option.return_value.option.return_value.load.return_value
    loaded.filter.return_value.columns = ["orig_cust_key", "priority_bnk_ind", "single_svc_ind", "business_dt",
                                          "cust_type", "income"]
    p.customer_snapshot(VAR)
    p.spark.read.format.assert_called_once_with("org.apache.kudu.spark.kudu")
    p.spark.read.format.return_value.option.assert_called_once_with("kudu.master", mod.KUDU_MASTERS)
    # tw_mon[9] = last day of the month before last
    assert capsys.readouterr().out.strip() == "2023-03-31"
    cols = loaded.filter.return_value.select.call_args[0][0]
    assert cols[:2] == ["priority_bnk_ind", "single_svc_ind"]
    assert cols[2:] == ["cust_type", "lifestyle_segment", "value_segment", "income", "orig_cust_key",
                        "orig_cust_seq", "cust_tiebreaker"]


# ------------------------------------------------------------------------------------------------------
# revenue
# ------------------------------------------------------------------------------------------------------
def test_account_profit_revenue_pushes_dates(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.account_profit_revenue(["2023-03-31", "2023-04-30"])
    sql = _sql(p)
    assert "from synth_core.account_fact_profit" in sql
    assert "where to_date(business_date) in ('2023-03-31', '2023-04-30')" in sql
    assert "select ar_id, to_date(business_date) as business_date, revenue_amount" in sql


def test_account_revenue_hive_copy(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.account_revenue(["2023-04-30"])
    assert "from synth_feat.account_revenue" in _sql(p)


def test_account_profit_revenue_oracle(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    out = p.account_profit_revenue_oracle(["2023-04-30"])
    reader = mocks["synthmart.retention_model.Utils.Spark_oracle"].get_oracle_reader.return_value
    reader.option.assert_called_once_with("url", "jdbc:oracle:thin:@//" + mod.MDM_ORACLE_HOST)
    query = reader.option.return_value.option.call_args[0][1]
    assert "FROM SYNTH_MDM.ACCOUNT_FACT_PROFIT" in query
    assert "TO_DATE('2023-04-30','YYYY-MM-DD')" in query
    assert out is mocks["synthmart.retention_model.Utils.change_lowercase"].to_lowercase_cols.return_value


def test_account_profit_revenue_loadk(monkeypatch, capsys):
    mod, mocks, p = _pp(monkeypatch)
    assert p.account_profit_revenue_loadk(["2023-03-31", "2023-04-30"]) is None
    fmt = p.spark.read.format
    fmt.assert_called_once_with("jdbc")
    url = fmt.return_value.option.call_args_list[0][0]
    assert url[0] == "url" and "CHANGE_ME" in url[1] and ".invalid" in url[1]
    changecase = mocks["synthmart.retention_model.Utils.change_lowercase"].changecase
    written = changecase.return_value.write.partitionBy
    written.assert_called_once_with("business_date")
    written.return_value.mode.return_value.format.return_value.saveAsTable.assert_called_once_with(
        "synth_feat.account_revenue")
    assert "loading 2 dates" in capsys.readouterr().out


def test_loadk_query_lists_every_amount_column(monkeypatch):
    mod, mocks, p = _pp(monkeypatch)
    p.account_profit_revenue_loadk(["2023-04-30"])
    opts = dict(c[0] for c in p.spark.read.format.return_value.option.call_args_list[:1])
    chain = p.spark.read.format.return_value.option.return_value.option.return_value
    query = chain.option.call_args[0][1]
    assert opts["url"].startswith("jdbc:oracle:thin:")
    for c in mod.REVENUE_AMOUNT_COLS:
        assert c.upper() in query
    assert "TO_DATE('2023-04-30','YYYY-MM-DD')" in query


def test_main_block_uses_hard_coded_date():
    src = open(rm_file("preprocess.py")).read()
    assert 'if __name__ == "__main__":' in src
    assert 'p.customer("2025-01-01")' in src
