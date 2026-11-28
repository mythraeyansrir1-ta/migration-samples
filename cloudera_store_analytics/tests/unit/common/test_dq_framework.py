"""Tests for store_analytics.common.dq_framework - every rule type against local Spark frames."""
import datetime
import json
from decimal import Decimal

import pytest

from store_analytics.common import dq_framework as dq
from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.dq_framework import DqEngine, DqResult, DqRule
from store_analytics.common.exceptions import ConfigError, DataQualityError

STG_TXN = "synth_stage.stg_pos_transactions"
STG_LINES = "synth_stage.stg_pos_line_items"
DIM_STORE = "synth_core.dim_store"
RUN_DATE = "2024-01-15"

TXN_SCHEMA = ("txn_id STRING, store_id STRING, txn_type STRING, tender_type STRING, total_amt DECIMAL(18,2), "
              "item_count INT, txn_ts TIMESTAMP, business_dt STRING")


def rule(rule_id, rule_type, table=STG_TXN, severity="WARN", **kwargs):
    payload = {"rule_id": rule_id, "rule_type": rule_type, "table": table, "severity": severity}
    payload.update(kwargs)
    return DqRule.from_dict(payload)


@pytest.fixture
def txn_df(spark):
    rows = [
        ("TS01012024011500001", "S0101", "SALE", "CASH", Decimal("25.40"), 3,
         datetime.datetime(2024, 1, 15, 9, 12), "2024-01-15"),
        ("TS01012024011500002", "S0101", "SALE", "CREDIT", Decimal("102.99"), 7,
         datetime.datetime(2024, 1, 15, 10, 45), "2024-01-15"),
        ("TS01022024011500001", "S0102", "RETURN", "DEBIT", Decimal("-19.99"), 1,
         datetime.datetime(2024, 1, 15, 18, 30), "2024-01-15"),
        ("TS01022024011500001", "S0102", "SALE", "BITCOIN", Decimal("15000.00"), None,
         datetime.datetime(2024, 1, 15, 20, 0), "2024-01-15"),
        (None, "S0999", "VOID", None, Decimal("0.00"), 0,
         datetime.datetime(2024, 1, 15, 21, 5), "2024-01-15"),
        ("TS01012024011400009", "S0101", "SALE", "CASH", Decimal("12.00"), 1,
         datetime.datetime(2024, 1, 14, 16, 0), "2024-01-14"),
    ]
    return spark.createDataFrame(rows, TXN_SCHEMA)


@pytest.fixture
def store_df(spark):
    return spark.createDataFrame([("S0101", True), ("S0102", True), ("S0103", False)],
                                 "store_id STRING, is_active BOOLEAN")


@pytest.fixture
def engine(spark):
    return DqEngine(spark, sample_size=5, reference_ts=datetime.datetime(2024, 1, 16, 2, 0))


# ---------------------------------------------------------------------------------------
# rule parsing
# ---------------------------------------------------------------------------------------
def test_from_dict_applies_defaults_and_merges_params():
    defaults = {"severity": "INFO", "params": {"max_failure_pct": 1.0}}
    parsed = DqRule.from_dict({"rule_id": "stg_txn_amount_range", "table": STG_TXN, "rule_type": "range",
                               "column": "total_amt", "params": {"min": -5000, "max": 10000}}, defaults=defaults)
    assert parsed.rule_type == "RANGE"
    assert parsed.severity == "INFO"
    assert parsed.params == {"max_failure_pct": 1.0, "min": -5000, "max": 10000}
    assert parsed.columns == ["total_amt"] and parsed.column_label == "total_amt"
    assert parsed.to_dict()["column"] == "total_amt"
    assert "stg_txn_amount_range" in repr(parsed)


def test_composite_key_label():
    parsed = rule("stg_lines_pk", "UNIQUE", table=STG_LINES, columns=["txn_id", "line_nbr"])
    assert parsed.column_label == "txn_id,line_nbr"
    assert parsed.to_dict()["columns"] == ["txn_id", "line_nbr"]


@pytest.mark.parametrize("payload, message", [
    ({"rule_type": "NOT_NULL", "table": STG_TXN, "column": "x"}, "id"),
    ({"rule_id": "r1", "rule_type": "SPELLCHECK", "table": STG_TXN}, "unknown rule_type"),
    ({"rule_id": "r1", "rule_type": "NOT_NULL", "column": "x"}, "table is required"),
    ({"rule_id": "r1", "rule_type": "NOT_NULL", "table": STG_TXN}, "column"),
    ({"rule_id": "r1", "rule_type": "NOT_NULL", "table": STG_TXN, "column": "x", "severity": "FATAL"}, "severity"),
    ({"rule_id": "r1", "rule_type": "RANGE", "table": STG_TXN, "column": "x"}, "min and/or max"),
    ({"rule_id": "r1", "rule_type": "ACCEPTED_VALUES", "table": STG_TXN, "column": "x"}, "values"),
    ({"rule_id": "r1", "rule_type": "ACCEPTED_VALUES", "table": STG_TXN, "column": "x",
      "params": {"values": "CASH"}}, "list"),
    ({"rule_id": "r1", "rule_type": "REGEX", "table": STG_TXN, "column": "x", "params": {"pattern": "(["}},
     "invalid pattern"),
    ({"rule_id": "r1", "rule_type": "FRESHNESS", "table": STG_TXN, "params": {"max_age_hours": 6}}, "ts_column"),
    ({"rule_id": "r1", "rule_type": "REFERENTIAL", "table": STG_TXN, "column": "x",
      "params": {"ref_table": DIM_STORE}}, "ref_column"),
    ({"rule_id": "r1", "rule_type": "CUSTOM_SQL", "table": STG_TXN,
      "params": {"sql": "DROP TABLE x", "max_value": 0}}, "SELECT"),
    ({"rule_id": "r1", "rule_type": "CUSTOM_SQL", "table": STG_TXN,
      "params": {"sql": "SELECT 1; DELETE FROM t", "max_value": 0}}, "read-only"),
    ({"rule_id": "r1", "rule_type": "NOT_NULL", "table": STG_TXN, "column": "x",
      "params": {"max_failure_pct": 150}}, "max_failure_pct"),
])
def test_invalid_rules_rejected(payload, message):
    with pytest.raises(ConfigError, match=message):
        DqRule.from_dict(payload)


def test_from_dict_rejects_non_mapping():
    with pytest.raises(ConfigError):
        DqRule.from_dict(["not", "a", "dict"])


# ---------------------------------------------------------------------------------------
# rule types
# ---------------------------------------------------------------------------------------
@pytest.mark.spark
def test_not_null_with_partition_filter_and_samples(engine, txn_df):
    result = engine.run_rule(rule("stg_txn_id_not_null", "NOT_NULL", column="txn_id", partition_column="business_dt",
                                  severity="CRITICAL", params={"sample_columns": ["store_id"]}),
                             df=txn_df, partition_value=RUN_DATE)
    assert isinstance(result, DqResult)
    assert result.status == DQ_FAIL
    assert result.total_row_count == 5          # 2024-01-14 row filtered out
    assert result.failed_row_count == 1
    assert result.observed_value == pytest.approx(20.0)
    assert result.threshold_value == 0.0
    assert json.loads(result.sample_failures[0]) == {"store_id": "S0999", "txn_id": None}


@pytest.mark.spark
def test_not_null_multiple_columns_blank_and_tolerance(engine, spark):
    df = spark.createDataFrame([("a", "x"), ("  ", "y"), ("b", None), ("c", "z")], "c1 STRING, c2 STRING")
    strict = engine.run_rule(rule("nn_multi", "NOT_NULL", columns=["c1", "c2"],
                                  params={"treat_blank_as_null": True}), df=df)
    assert strict.failed_row_count == 2 and strict.status == DQ_WARN
    tolerant = engine.run_rule(rule("nn_tol", "NOT_NULL", columns=["c1", "c2"], params={"max_failure_pct": 30}),
                               df=df)
    assert tolerant.failed_row_count == 1 and tolerant.status == DQ_PASS


@pytest.mark.spark
def test_unique(engine, txn_df):
    result = engine.run_rule(rule("stg_txn_pk", "UNIQUE", column="txn_id", severity="CRITICAL"), df=txn_df)
    assert result.status == DQ_FAIL
    assert result.total_row_count == 5          # NULL keys ignored
    assert result.failed_row_count == 1
    assert result.details["duplicate_keys"] == "1"
    assert json.loads(result.sample_failures[0]) == {"txn_id": "TS01022024011500001", "duplicate_count": 2}
    composite = engine.run_rule(rule("stg_txn_pk2", "UNIQUE", columns=["txn_id", "txn_type"]), df=txn_df)
    assert composite.status == DQ_PASS and composite.failed_row_count == 0


@pytest.mark.spark
def test_range(engine, txn_df):
    result = engine.run_rule(rule("stg_txn_amt", "RANGE", column="total_amt", params={"min": -5000, "max": 10000}),
                             df=txn_df, partition_value=RUN_DATE)
    assert result.status == DQ_WARN
    assert result.failed_row_count == 1
    assert result.details["observed_max"] == "15000.00"
    assert result.details["max"] == "10000"
    exclusive = engine.run_rule(rule("items_pos", "RANGE", column="item_count",
                                     params={"min": 0, "inclusive": False}), df=txn_df)
    assert exclusive.failed_row_count == 1      # item_count = 0; NULL ignored


@pytest.mark.spark
def test_accepted_values(engine, txn_df):
    tenders = ["CASH", "CREDIT", "DEBIT", "GIFT_CARD", "MOBILE_WALLET", "STORE_CREDIT"]
    result = engine.run_rule(rule("stg_txn_tender", "ACCEPTED_VALUES", column="tender_type",
                                  params={"values": tenders}), df=txn_df)
    assert result.failed_row_count == 1 and result.status == DQ_WARN
    assert "BITCOIN" in result.sample_failures[0]
    no_nulls = engine.run_rule(rule("stg_txn_tender2", "ACCEPTED_VALUES", column="tender_type",
                                    params={"values": tenders + ["BITCOIN"], "allow_null": False}), df=txn_df)
    assert no_nulls.failed_row_count == 1
    lower = engine.run_rule(rule("stg_txn_type", "ACCEPTED_VALUES", column="txn_type",
                                 params={"values": ["sale", "return", "void"], "case_insensitive": True}), df=txn_df)
    assert lower.status == DQ_PASS


@pytest.mark.spark
def test_row_count_min(engine, txn_df):
    ok = engine.run_rule(rule("stg_txn_rows", "ROW_COUNT_MIN", partition_column="business_dt",
                              params={"min_rows": 5}), df=txn_df, partition_value=RUN_DATE)
    assert ok.status == DQ_PASS and ok.observed_value == 5.0 and ok.threshold_value == 5.0
    low = engine.run_rule(rule("stg_txn_rows2", "ROW_COUNT_MIN", partition_column="business_dt", severity="CRITICAL",
                               params={"min_rows": 2}), df=txn_df, partition_value="2024-01-14")
    assert low.status == DQ_FAIL and low.total_row_count == 1


@pytest.mark.spark
def test_freshness(engine, txn_df):
    fresh = engine.run_rule(rule("stg_txn_fresh", "FRESHNESS", params={"ts_column": "txn_ts", "max_age_hours": 6}),
                            df=txn_df)
    assert fresh.status == DQ_PASS
    assert fresh.observed_value == pytest.approx(4.9167, abs=1e-3)   # 21:05 -> 02:00 next day
    stale = engine.run_rule(rule("stg_txn_fresh2", "FRESHNESS", column="txn_ts", params={"max_age_hours": 2}),
                            df=txn_df)
    assert stale.status == DQ_WARN
    by_partition = engine.run_rule(rule("stg_txn_fresh3", "FRESHNESS", partition_column="business_dt",
                                        params={"ts_column": "txn_ts", "max_age_hours": 9,
                                                "relative_to": "partition"}),
                                   df=txn_df, partition_value="2024-01-14")
    assert by_partition.observed_value == pytest.approx(8.0)
    assert by_partition.details["reference_ts"] == "2024-01-15 00:00:00"
    empty = engine.run_rule(rule("stg_txn_fresh4", "FRESHNESS", params={"ts_column": "txn_ts", "max_age_hours": 9}),
                            df=txn_df.filter("1 = 0"))
    assert empty.status == DQ_WARN and empty.observed_value is None


@pytest.mark.spark
def test_referential_uses_frames_and_ref_filter(engine, txn_df, store_df):
    result = engine.run_rules([rule("stg_txn_store_fk", "REFERENTIAL", column="store_id", severity="CRITICAL",
                                    params={"ref_table": DIM_STORE, "ref_column": "store_id"})],
                              frames={STG_TXN: txn_df, DIM_STORE: store_df})[0]
    assert result.status == DQ_FAIL
    assert result.failed_row_count == 1
    assert "S0999" in result.sample_failures[0]
    active_only = engine.run_rules([rule("fk_active", "REFERENTIAL", column="store_id",
                                         params={"ref_table": DIM_STORE, "ref_column": "store_id",
                                                 "ref_filter": "is_active", "broadcast_ref": True})],
                                   frames={STG_TXN: txn_df, DIM_STORE: store_df})[0]
    assert active_only.failed_row_count == 1


@pytest.mark.spark
def test_regex(engine, txn_df):
    result = engine.run_rule(rule("stg_txn_id_fmt", "REGEX", column="txn_id", params={"pattern": r"TS\d{4}\d{8}\d{5}"}),
                             df=txn_df)
    assert result.status == DQ_PASS and result.details["pattern"] == r"^(?:TS\d{4}\d{8}\d{5})$"
    stores = engine.run_rule(rule("store_fmt", "REGEX", column="store_id", params={"pattern": r"^S01\d{2}$"}),
                             df=txn_df)
    assert stores.failed_row_count == 1


@pytest.mark.spark
def test_custom_sql_against_frame(engine, txn_df):
    sql = "SELECT COUNT(*) FROM {table} WHERE {partition_filter} AND txn_type = 'SALE' AND total_amt <= 0"
    result = engine.run_rules([rule("stg_txn_sale_amt", "CUSTOM_SQL", partition_column="business_dt",
                                    params={"sql": sql, "max_value": 0})],
                              partition_value=RUN_DATE, frames={STG_TXN: txn_df})[0]
    assert result.status == DQ_PASS and result.observed_value == 0.0
    returns = engine.run_rule(rule("returns_cnt", "CUSTOM_SQL", partition_column="business_dt",
                                   params={"sql": "SELECT COUNT(*) FROM {table} WHERE txn_type = 'RETURN'",
                                           "max_value": 5, "min_value": 2}), df=txn_df, partition_value=RUN_DATE)
    assert returns.status == DQ_WARN and returns.observed_value == 1.0
    assert returns.failed_row_count is None


@pytest.mark.spark
def test_custom_sql_against_table_renders_partition_filter(spark, txn_df):
    spark.sql("CREATE DATABASE IF NOT EXISTS sa_dq_test")
    try:
        txn_df.write.mode("overwrite").saveAsTable("sa_dq_test.txn")
        dq_engine = DqEngine(spark)
        result = dq_engine.run_rule(rule("tbl_sql", "CUSTOM_SQL", table="sa_dq_test.txn",
                                         partition_column="business_dt",
                                         params={"sql": "SELECT SUM(item_count) FROM {table} WHERE {partition_filter}",
                                                 "max_value": 100}), partition_value=RUN_DATE)
        assert result.observed_value == 11.0
        assert "business_dt = '2024-01-15'" in result.details["sql"]
        loaded = dq_engine.run_rules([rule("tbl_nn", "NOT_NULL", table="sa_dq_test.txn", column="tender_type",
                                           partition_column="business_dt"),
                                      rule("tbl_rows", "ROW_COUNT_MIN", table="sa_dq_test.txn",
                                           partition_column="business_dt", params={"min_rows": 1})],
                                     partition_value="2024-01-14")
        assert [r.status for r in loaded] == [DQ_PASS, DQ_PASS]
        assert loaded[1].total_row_count == 1
    finally:
        spark.sql("DROP DATABASE IF EXISTS sa_dq_test CASCADE")


@pytest.mark.spark
def test_table_loader_is_used(spark, txn_df):
    calls = []

    def loader(table_name, partition_filter=None):
        calls.append((table_name, partition_filter))
        return txn_df.filter(partition_filter) if partition_filter else txn_df

    dq_engine = DqEngine(spark, table_loader=loader)
    results = dq_engine.run_rules([
        rule("a", "NOT_NULL", column="store_id", partition_column="business_dt"),
        rule("b", "ROW_COUNT_MIN", partition_column="business_dt", params={"min_rows": 1}),
    ], partition_value=RUN_DATE)
    assert [r.status for r in results] == [DQ_PASS, DQ_PASS]
    assert calls == [(STG_TXN, "business_dt = '2024-01-15'")]   # loaded once, shared by both rules


# ---------------------------------------------------------------------------------------
# errors and orchestration
# ---------------------------------------------------------------------------------------
@pytest.mark.spark
def test_missing_column_gives_error_result(engine, txn_df):
    result = engine.run_rule(rule("bad_col", "NOT_NULL", column="no_such_column", severity="CRITICAL"), df=txn_df)
    assert result.status == DQ_ERROR
    assert "no_such_column" in result.details["error"]
    assert result.observed_value is None


@pytest.mark.spark
def test_missing_table_gives_error_result(spark):
    results = DqEngine(spark).run_rules([rule("missing_tbl", "NOT_NULL", table="sa_nowhere.tbl", column="x")])
    assert results[0].status == DQ_ERROR


def test_legacy_expression_is_not_evaluated_by_engine():
    legacy = rule("legacy_margin", "LEGACY_EXPRESSION", params={"expression": "net_amt >= cost_amt"})
    result = DqEngine(spark=None).run_rule(legacy, df=object())
    assert result.status == DQ_ERROR
    assert "dq_rules_catalog" in result.details["error"]


@pytest.mark.spark
def test_disabled_rules_are_skipped(engine, txn_df):
    disabled = rule("off", "NOT_NULL", column="txn_id", enabled=False)
    results = engine.run_rules([disabled, rule("on", "NOT_NULL", column="store_id")], frames={STG_TXN: txn_df})
    assert [r.rule_id for r in results] == ["on"]


def test_sample_size_zero_disables_samples(spark, txn_df):
    result = DqEngine(spark, sample_size=0).run_rule(rule("nn", "NOT_NULL", column="txn_id"), df=txn_df)
    assert result.failed_row_count == 1 and result.sample_failures == []


# ---------------------------------------------------------------------------------------
# config loading
# ---------------------------------------------------------------------------------------
DQ_CONFIG = {
    "dq_rules": {
        "defaults": {"severity": "WARN"},
        "pipelines": {
            "daily_sales": ["stg_txn_pk", "stg_txn_rows", "unknown_rule"],
            "customer_360": [],
        },
        "rules": [
            {"rule_id": "stg_txn_rows", "table": STG_TXN, "rule_type": "ROW_COUNT_MIN",
             "partition_column": "business_dt", "params": {"min_rows": 1}},
            {"rule_id": "stg_txn_pk", "table": STG_TXN, "rule_type": "UNIQUE", "column": "txn_id",
             "severity": "CRITICAL"},
            {"rule_id": "dim_store_nn", "table": DIM_STORE, "rule_type": "NOT_NULL", "column": "store_id"},
            {"rule_id": "legacy_margin", "table": DIM_STORE, "rule_type": "LEGACY_EXPRESSION",
             "params": {"expression": "1 == 1"}},
        ],
    }
}


def test_load_rules_filters():
    assert [r.rule_id for r in dq.load_rules(DQ_CONFIG)] == ["stg_txn_rows", "stg_txn_pk", "dim_store_nn"]
    assert [r.rule_id for r in dq.load_rules(DQ_CONFIG, include_legacy=True)][-1] == "legacy_margin"
    assert [r.rule_id for r in dq.load_rules(DQ_CONFIG, table_name="SYNTH_CORE.DIM_STORE")] == ["dim_store_nn"]
    assert [r.rule_id for r in dq.load_rules(DQ_CONFIG, pipeline="daily_sales")] == ["stg_txn_pk", "stg_txn_rows"]
    assert dq.load_rules(DQ_CONFIG, pipeline="customer_360") == []
    assert dq.load_rules(DQ_CONFIG, pipeline="no_such_pipeline") == []
    assert dq.load_rules(DQ_CONFIG["dq_rules"], table_name=STG_TXN)[0].severity == "WARN"


def test_load_rules_with_job_config_like_object():
    class Cfg(object):
        def get(self, key, default=None):
            return DQ_CONFIG.get(key, default)

    assert len(dq.load_rules(Cfg())) == 3


def test_load_rules_errors():
    with pytest.raises(ConfigError):
        dq.load_rules(None)
    with pytest.raises(ConfigError):
        dq.load_rules({"other": {}})
    duplicated = {"dq_rules": {"rules": [DQ_CONFIG["dq_rules"]["rules"][0]] * 2}}
    with pytest.raises(ConfigError, match="duplicate"):
        dq.load_rules(duplicated)


# ---------------------------------------------------------------------------------------
# summaries and audit rows
# ---------------------------------------------------------------------------------------
def _result(rule_id, status, severity="WARN", table=STG_TXN, **kwargs):
    values = dict(rule_id=rule_id, rule_type="NOT_NULL", table_name=table, column_name="txn_id", severity=severity,
                  status=status, observed_value=0.0, threshold_value=0.0, failed_row_count=0, total_row_count=10,
                  sample_failures=[], details={})
    values.update(kwargs)
    return DqResult(**values)


def test_summarize_and_blocking():
    results = [_result("a", DQ_PASS), _result("b", DQ_WARN), _result("c", DQ_ERROR, severity="WARN"),
               _result("d", DQ_FAIL, severity="CRITICAL", table=DIM_STORE)]
    summary = dq.summarize(results)
    assert (summary["total"], summary["passed"], summary["warned"], summary["failed"], summary["errors"]) == \
        (4, 1, 1, 1, 1)
    assert summary["blocking_rules"] == ["d"]
    assert summary["failed_rules"] == ["c", "d"]
    assert summary["status"] == DQ_FAIL
    assert summary["tables"] == [DIM_STORE, STG_TXN]
    assert dq.has_blocking_failures(results) is True
    assert dq.has_blocking_failures(results[:3]) is False
    assert dq.summarize(results[:3])["status"] == DQ_WARN
    assert dq.summarize([_result("a", DQ_PASS)])["status"] == DQ_PASS
    assert dq.has_blocking_failures([_result("e", DQ_ERROR, severity="CRITICAL")]) is True


def test_raise_for_blocking():
    dq.raise_for_blocking([_result("a", DQ_WARN)])
    with pytest.raises(DataQualityError) as info:
        dq.raise_for_blocking([_result("d", DQ_FAIL, severity="CRITICAL")], context="stage_pos_transactions")
    assert info.value.rule_id == "d"
    assert "stage_pos_transactions" in str(info.value)


def test_results_to_rows_matches_audit_table():
    results = [_result("stg_txn_pk", DQ_FAIL, severity="CRITICAL", failed_row_count=2, observed_value=20,
                       sample_failures=['{"txn_id": "T1"}'], details={"duplicate_keys": 1}),
               _result("stg_txn_rows", DQ_ERROR, observed_value=None, threshold_value=None, failed_row_count=None,
                       total_row_count=None, details={"error": "boom"})]
    rows = dq.results_to_rows(results, "dq_checks-20240115-0001", datetime.date(2024, 1, 15))
    assert list(rows[0].keys()) == list(dq.AUDIT_COLUMNS) + ["check_dt"]
    first, second = rows
    assert first["check_dt"] == "2024-01-15"
    assert first["observed_value"] == 20.0 and isinstance(first["observed_value"], float)
    assert first["details"] == {"duplicate_keys": "1"}
    assert first["sample_failures"] == ['{"txn_id": "T1"}']
    assert first["checked_ts"] == first["load_ts"]
    assert second["observed_value"] is None and second["failed_row_count"] is None
    assert first["check_id"] != second["check_id"] and len(first["check_id"]) == 32
    again = dq.results_to_rows(results, "dq_checks-20240115-0001", "2024-01-15")
    assert [r["check_id"] for r in again] == [r["check_id"] for r in rows]


def test_audit_columns_match_schema_registry():
    schema_registry = pytest.importorskip("store_analytics.common.schema_registry")
    expected = schema_registry.column_names(dq.AUDIT_TABLE)
    assert list(dq.AUDIT_COLUMNS) == list(expected)


@pytest.mark.spark
def test_results_to_dataframe(spark):
    pytest.importorskip("store_analytics.common.schema_registry")
    results = [_result("stg_txn_pk", DQ_PASS, details={"duplicate_keys": 0})]
    df = dq.results_to_dataframe(spark, results, "run-1", RUN_DATE)
    row = df.collect()[0]
    assert row["rule_id"] == "stg_txn_pk" and row["check_dt"] == RUN_DATE
    assert row["details"] == {"duplicate_keys": "0"}
