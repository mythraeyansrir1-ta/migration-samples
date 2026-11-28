"""Unit tests for features/customer_ltv_history.py.

Transactions (run date 2024-01-15, last completed month 2023-12):

* L000100200 (customer_sk 101): purchases 2023-01-10, 2023-03-05, 2023-11-20, a return 2023-11-25;
* L000100217 (customer_sk 102): one purchase in a Canadian store 2023-06-15 (CAD, fx 0.74);
* L000100234 (customer_sk 103): purchases 2023-12-28 and 2024-01-05;
* an anonymous transaction and one of the deleted member L000100710 (not in v_customer_current).
"""
import datetime

import pytest
from pyspark.sql import functions as F

from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables
from store_analytics.features import customer_ltv_history as ltv
from store_analytics.features.customer_ltv_history import CustomerLtvHistoryJob

from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.spark

CUSTOMERS = [
    {"customer_sk": 101, "loyalty_id": "L000100200", "is_current": True, "is_deleted": False},
    {"customer_sk": 102, "loyalty_id": "L000100217", "is_current": True, "is_deleted": False},
    {"customer_sk": 103, "loyalty_id": "L000100234", "is_current": True, "is_deleted": False},
]


def _txn(txn_id, loyalty_id, sale_dt, net, net_usd, margin, is_return=False):
    return {"txn_id": txn_id, "loyalty_id": loyalty_id, "sale_dt": sale_dt, "net_amt": net, "net_amt_usd": net_usd,
            "margin_amt": margin, "is_return_txn": is_return, "channel": "STORE"}


TXNS = [
    _txn("TS01012023011000001", "L000100200", "2023-01-10", "100.00", "100.00", "30.00"),
    _txn("TS01012023030500002", "L000100200", "2023-03-05", "50.00", "50.00", "15.00"),
    _txn("TS01022023112000003", "L000100200", "2023-11-20", "80.00", "80.00", "20.00"),
    _txn("TS01022023112500004", "L000100200", "2023-11-25", "-20.00", "-20.00", "-5.00", is_return=True),
    _txn("TS01112023061500005", "L000100217", "2023-06-15", "100.00", "74.00", "30.00"),
    _txn("TS01032023122800006", "L000100234", "2023-12-28", "40.00", "40.00", "10.00"),
    _txn("TS01032024010500007", "L000100234", "2024-01-05", "60.00", "60.00", "12.00"),
    _txn("TS01032023122800008", None, "2023-12-28", "15.00", "15.00", "4.00"),
    _txn("TS01042023081100009", "L000100710", "2023-08-11", "25.00", "25.00", "6.00"),
]


def k_a():
    return ltv.ltv_multiplier(0.9118, ltv.monthly_discount_factor(0.10), 36)


@pytest.fixture
def activity(spark):
    return ltv.monthly_customer_activity(table_df(spark, Tables.FACT_SALES_TXN, TXNS),
                                         table_df(spark, Tables.V_CUSTOMER_CURRENT, CUSTOMERS))


# -------------------------------------------------------------------------------------------
# heuristic and deciles
# -------------------------------------------------------------------------------------------
def test_ltv_multiplier():
    delta = ltv.monthly_discount_factor(0.10)
    assert delta == pytest.approx(0.992089, abs=1e-6)
    expected = sum((0.9118 * delta) ** m for m in range(1, 37))
    assert ltv.ltv_multiplier(0.9118, delta, 36) == pytest.approx(expected)
    assert ltv.ltv_multiplier(1.0, 1.0, 36) == 36.0
    assert [round(m, 2) for _, _, m in ltv.segment_multipliers()] == \
        [round(ltv.ltv_multiplier(r, delta, 36), 2) for _, _, r in ltv.RETENTION_BY_SEGMENT.values()]


def test_predict_ltv_heuristic_by_segment(spark):
    df = create_df(spark, [
        {"customer_sk": 1, "trailing_12m_margin_amt": "120.00", "trailing_12m_txn_cnt": 2},
        {"customer_sk": 2, "trailing_12m_margin_amt": "120.00", "trailing_12m_txn_cnt": 5},
        {"customer_sk": 3, "trailing_12m_margin_amt": "120.00", "trailing_12m_txn_cnt": 30},
        {"customer_sk": 4, "trailing_12m_margin_amt": "-15.00", "trailing_12m_txn_cnt": 4},
        {"customer_sk": 5, "trailing_12m_margin_amt": "90.00", "trailing_12m_txn_cnt": 0},
    ], "customer_sk BIGINT, trailing_12m_margin_amt DECIMAL(18,2), trailing_12m_txn_cnt INT")
    got = dict((r["customer_sk"], float(r["predicted_ltv_36m"])) for r in ltv.predict_ltv_heuristic(df).collect())
    multipliers = [m for _, _, m in ltv.segment_multipliers()]
    assert got[1] == pytest.approx(round(10 * multipliers[0], 2))
    assert got[2] == pytest.approx(round(10 * multipliers[1], 2))
    assert got[3] == pytest.approx(round(10 * multipliers[3], 2))             # capped at 12 transactions
    assert got[4] == 0.0                                                     # negative margin floored
    assert got[5] == 0.0                                                     # inactive
    assert got[3] > got[2] > got[1]


def test_assign_ltv_deciles(spark):
    rows = [{"customer_sk": i, "snapshot_month": m, "predicted_ltv_36m": float(v)}
            for m in ("2023-11", "2023-12") for i, v in enumerate([0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50])]
    df = create_df(spark, rows, "customer_sk BIGINT, snapshot_month STRING, predicted_ltv_36m DOUBLE")
    got = dict(((r["snapshot_month"], r["customer_sk"]), r["ltv_decile"]) for r in ltv.assign_ltv_deciles(df).collect())
    assert got[("2023-12", 0)] is None
    assert got[("2023-12", 1)] == 1 and got[("2023-12", 10)] == 10
    assert got[("2023-11", 10)] == 10
    single = ltv.assign_ltv_deciles(df.where(F.col("snapshot_month") == "2023-12").drop("snapshot_month"), buckets=5)
    assert sorted(r["ltv_decile"] for r in single.collect() if r["ltv_decile"]) == [1, 1, 2, 2, 3, 3, 4, 4, 5, 5]


# -------------------------------------------------------------------------------------------
# activity, grid, metrics, labels
# -------------------------------------------------------------------------------------------
def test_monthly_customer_activity(activity):
    rows = dict(((r["customer_sk"], r["activity_month"]), r) for r in activity.collect())
    assert sorted(rows) == [(101, "2023-01"), (101, "2023-03"), (101, "2023-11"), (102, "2023-06"),
                            (103, "2023-12"), (103, "2024-01")]
    november = rows[(101, "2023-11")]
    assert november["txn_cnt"] == 1                                           # the return is not a transaction
    assert november["net_amt_usd"] == pytest.approx(60.0)
    assert november["margin_amt_usd"] == pytest.approx(15.0)
    assert november["first_txn_dt"] == datetime.date(2023, 11, 20)
    assert november["last_txn_dt"] == datetime.date(2023, 11, 20)
    assert rows[(102, "2023-06")]["margin_amt_usd"] == pytest.approx(22.2)    # CAD margin at the txn's fx


def test_grid_is_dense_from_cohort(spark, activity):
    cohorts = ltv.first_purchase_months(activity)
    grid = ltv.build_customer_month_grid(cohorts, "2023-12")
    counts = dict((r["customer_sk"], r["n"]) for r in grid.groupBy("customer_sk").agg(F.count("*").alias("n")).collect())
    assert counts == {101: 12, 102: 7, 103: 1}
    last = grid.where((F.col("customer_sk") == 101) & (F.col("snapshot_month") == "2023-12")).collect()[0]
    assert last["months_since_first_purchase"] == 11


def test_cumulative_trailing_and_labels(spark, activity):
    cohorts = ltv.first_purchase_months(activity)
    grid = ltv.build_customer_month_grid(cohorts, "2024-01")
    metrics = ltv.label_future_churn(ltv.cumulative_and_trailing_metrics(grid, activity, 12), "2024-01-15")
    rows = dict(((r["customer_sk"], r["snapshot_month"]), r) for r in metrics.collect())
    assert rows[(101, "2023-02")]["months_active"] == 1
    assert rows[(101, "2023-03")]["cumulative_net_amt"] == pytest.approx(150.0)
    assert rows[(101, "2023-11")]["months_active"] == 3
    assert rows[(101, "2023-11")]["cumulative_margin_amt"] == pytest.approx(60.0)
    assert rows[(101, "2023-12")]["trailing_12m_txn_cnt"] == 3
    assert rows[(101, "2023-01")]["churn_flag_next_90d"] is False             # March purchase inside 90 days
    assert rows[(101, "2023-03")]["churn_flag_next_90d"] is True              # next purchase in November
    assert rows[(101, "2023-11")]["churn_flag_next_90d"] is None              # window still open
    assert rows[(102, "2023-09")]["churn_flag_next_90d"] is True
    assert rows[(103, "2023-12")]["churn_flag_next_90d"] is False             # 2024-01-05 already seen


def test_months_with_closing_label_window():
    assert ltv.months_with_closing_label_window("2023-11-30", "2024-01-15") == ["2023-09"]
    assert ltv.months_with_closing_label_window("2023-12-31", "2024-01-31") == ["2023-10"]
    # 2024 is a leap year: 2024-01-31 + 90 days = 2024-04-30, 2023-12-31 + 90 days = 2024-03-30
    assert ltv.months_with_closing_label_window("2024-03-31", "2024-04-30") == ["2024-01"]
    assert ltv.last_completed_month(datetime.date(2024, 1, 15)) == "2023-12"
    assert ltv.last_completed_month(datetime.date(2024, 1, 31)) == "2024-01"


# -------------------------------------------------------------------------------------------
# job
# -------------------------------------------------------------------------------------------
def _job(spark, job_config, run_date, params, prior=()):
    job = CustomerLtvHistoryJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.FACT_SALES_TXN: table_df(spark, Tables.FACT_SALES_TXN, TXNS),
        Tables.V_CUSTOMER_CURRENT: table_df(spark, Tables.V_CUSTOMER_CURRENT, CUSTOMERS),
        Tables.FEAT_CUSTOMER_LTV_HISTORY: table_df(spark, Tables.FEAT_CUSTOMER_LTV_HISTORY, list(prior)),
    })
    return job, captured


def test_job_metadata_is_static():
    assert CustomerLtvHistoryJob.job_name == "feat_customer_ltv_history"
    assert CustomerLtvHistoryJob.pipeline == "customer_ltv"
    assert CustomerLtvHistoryJob.output_tables == (Tables.FEAT_CUSTOMER_LTV_HISTORY,)
    assert Tables.V_CUSTOMER_CURRENT in CustomerLtvHistoryJob.input_tables


def _rebuild(spark, job_config, run_date, batch="12"):
    params = {"mode": "rebuild", "start_date": "2023-01-01", "end_date": "2023-12-31", "history_start": "2022-01-01",
              "write_batch_months": batch}
    job, captured = _job(spark, job_config, run_date, params)
    return job.run(raise_on_failure=True), captured


def test_job_rebuild(spark, job_config, run_date):
    result, captured = _rebuild(spark, job_config, run_date)
    out = captured[Tables.FEAT_CUSTOMER_LTV_HISTORY]
    assert out.columns == list(ltv.OUTPUT_COLUMNS)
    rows = dict(((r["customer_sk"], r["snapshot_month"]), r) for r in out.collect())
    assert len(rows) == 12 + 7 + 1
    dec = rows[(101, "2023-12")]
    assert dec["cohort_month"] == "2023-01" and dec["months_active"] == 3
    assert float(dec["cumulative_net_amt"]) == 210.0 and float(dec["trailing_12m_margin_amt"]) == 60.0
    assert float(dec["predicted_ltv_36m"]) == pytest.approx(round(5.0 * k_a(), 2))
    assert [rows[(sk, "2023-12")]["ltv_decile"] for sk in (103, 102, 101)] == [1, 2, 3]
    assert rows[(101, "2023-03")]["churn_flag_next_90d"] is True
    assert result.metrics["snapshots_written"] == 12
    assert result.metrics["2023-12.customers"] == 3


def test_job_rebuild_writes_in_batches(spark, job_config, run_date):
    result, captured = _rebuild(spark, job_config, run_date, batch="5")
    assert [c[0] for c in captured.calls] == [Tables.FEAT_CUSTOMER_LTV_HISTORY] * 3
    last = captured[Tables.FEAT_CUSTOMER_LTV_HISTORY]
    assert sorted(set(r["snapshot_month"] for r in last.collect())) == ["2023-11", "2023-12"]
    assert result.metrics["snapshots_written"] == 12


def _prior_rows():
    base = {"load_ts": "2023-12-02 04:00:00"}
    rows = [
        dict(base, customer_sk=101, loyalty_id="L000100200", cohort_month="2023-01", months_active=3,
             months_since_first_purchase=10, cumulative_net_amt="210.00", cumulative_margin_amt="60.00",
             trailing_12m_net_amt="210.00", trailing_12m_margin_amt="60.00", trailing_12m_txn_cnt=3,
             predicted_ltv_36m="40.00", ltv_decile=2, churn_flag_next_90d=None, snapshot_month="2023-11"),
        dict(base, customer_sk=102, loyalty_id="L000100217", cohort_month="2023-06", months_active=1,
             months_since_first_purchase=5, cumulative_net_amt="74.00", cumulative_margin_amt="22.20",
             trailing_12m_net_amt="74.00", trailing_12m_margin_amt="22.20", trailing_12m_txn_cnt=1,
             predicted_ltv_36m="15.00", ltv_decile=1, churn_flag_next_90d=None, snapshot_month="2023-11"),
        dict(base, customer_sk=101, loyalty_id="L000100200", cohort_month="2023-01", months_active=2,
             months_since_first_purchase=8, cumulative_net_amt="150.00", cumulative_margin_amt="45.00",
             trailing_12m_net_amt="150.00", trailing_12m_margin_amt="45.00", trailing_12m_txn_cnt=2,
             predicted_ltv_36m="30.00", ltv_decile=2, churn_flag_next_90d=None, snapshot_month="2023-09"),
        dict(base, customer_sk=102, loyalty_id="L000100217", cohort_month="2023-06", months_active=1,
             months_since_first_purchase=3, cumulative_net_amt="74.00", cumulative_margin_amt="22.20",
             trailing_12m_net_amt="74.00", trailing_12m_margin_amt="22.20", trailing_12m_txn_cnt=1,
             predicted_ltv_36m="15.00", ltv_decile=1, churn_flag_next_90d=None, snapshot_month="2023-09"),
    ]
    return rows


def test_job_incremental_matches_rebuild_and_relabels(spark, job_config, run_date):
    job, captured = _job(spark, job_config, run_date, {}, prior=_prior_rows())
    result = job.run(raise_on_failure=True)
    out = captured[Tables.FEAT_CUSTOMER_LTV_HISTORY]
    rows = dict(((r["customer_sk"], r["snapshot_month"]), r) for r in out.collect())
    assert sorted(set(m for _, m in rows)) == ["2023-09", "2023-12"]
    assert rows[(101, "2023-09")]["churn_flag_next_90d"] is False             # November purchase
    assert rows[(102, "2023-09")]["churn_flag_next_90d"] is True
    assert rows[(101, "2023-09")]["ltv_decile"] == 2                          # only the label changes
    _, rebuilt = _rebuild(spark, job_config, run_date)
    compare = ["cohort_month", "months_active", "months_since_first_purchase", "cumulative_net_amt",
               "cumulative_margin_amt", "trailing_12m_net_amt", "trailing_12m_margin_amt", "trailing_12m_txn_cnt",
               "predicted_ltv_36m", "ltv_decile", "churn_flag_next_90d"]
    expected = dict((r["customer_sk"], r) for r in rebuilt[Tables.FEAT_CUSTOMER_LTV_HISTORY]
                    .where(F.col("snapshot_month") == "2023-12").collect())
    for sk in (101, 102, 103):
        assert [rows[(sk, "2023-12")][c] for c in compare] == [expected[sk][c] for c in compare], sk
    assert result.metrics["seeded_from"] == "2023-11"
    assert result.metrics["relabelled_months"] == "2023-09"


def test_job_incremental_falls_back_without_prior_snapshot(spark, job_config, run_date):
    job, captured = _job(spark, job_config, run_date, {"history_start": "2022-01-01"})
    result = job.run(raise_on_failure=True)
    out = rows_as_dicts(captured[Tables.FEAT_CUSTOMER_LTV_HISTORY], order_by="customer_sk")
    assert [r["snapshot_month"] for r in out] == ["2023-12"] * 3
    assert out[0]["months_active"] == 3
    assert result.metrics["fallback_full_history"] is True


def test_job_compat_mode_reports_agreement(spark, job_config, run_date):
    job, _ = _job(spark, job_config, run_date, {"compat_mode": "true"}, prior=_prior_rows())
    result = job.run(raise_on_failure=True)
    assert result.metrics["compat.compared"] == 3
    assert result.metrics["compat.customers"] == 3
    assert 0 <= result.metrics["compat.decile_agreement_pct"] <= 100


def test_job_rejects_unknown_mode(spark, job_config, run_date):
    job, _ = _job(spark, job_config, run_date, {"mode": "monthly"})
    with pytest.raises(ConfigError):
        job.run(raise_on_failure=True)


def test_validate_output_rejects_duplicates(spark, job_config, run_date):
    job, _ = _job(spark, job_config, run_date, {})
    rows = [r for r in _prior_rows() if r["snapshot_month"] == "2023-11"]
    frame = table_df(spark, Tables.FEAT_CUSTOMER_LTV_HISTORY, rows + rows[:1])
    from store_analytics.common.exceptions import DataQualityError
    with pytest.raises(DataQualityError):
        job.validate_output(frame)


def test_decile_boundaries_and_continuity(spark):
    rows = [{"customer_sk": i, "snapshot_month": "2023-12", "predicted_ltv_36m": float(i * 10),
             "ltv_decile": 1 if i <= 2 else 2} for i in range(1, 5)]
    df = create_df(spark, rows, "customer_sk BIGINT, snapshot_month STRING, predicted_ltv_36m DOUBLE, ltv_decile INT")
    assert ltv.decile_boundaries(df, "2023-12") == [(1, 2, 10.0, 20.0), (2, 2, 30.0, 40.0)]
    prior = create_df(spark, [{"customer_sk": 1}, {"customer_sk": 2}, {"customer_sk": 9}], "customer_sk BIGINT")
    assert ltv.customer_continuity(prior, df) == (3, 2, 2, 1)
