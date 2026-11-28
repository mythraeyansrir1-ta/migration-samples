"""Tests for store_analytics.analytics.return_rate_analysis."""
import datetime
import json
from decimal import Decimal

import pytest

from store_analytics.analytics import return_rate_analysis as rr
from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables

from sa_testkit.builders import dim_store_df, fact_returns_df, fact_sales_line_df, v_product_current_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

RUN_DATE = datetime.date(2024, 1, 15)
CATEGORY = {"SKU0000124": "C4010", "SKU0000118": "C3010", "SKU0000101": "C1010"}


def sale(n, store_id, sku_id, qty, net, sale_dt="2024-01-10", channel="STORE", is_return=False):
    return {"sales_line_id": "L%05d" % n, "txn_id": "T%05d" % n, "line_nbr": 1, "store_id": store_id,
            "sku_id": sku_id, "channel": channel, "qty": qty, "net_amt_usd": Decimal(net), "is_return": is_return,
            "sale_dt": sale_dt}


def ret(n, store_id, sku_id, qty, refund, reason, group, return_dt="2024-01-12", original="T00001", fraud=False,
        restock=True, channel="STORE"):
    return {"return_id": "RTN%09d" % n, "original_txn_id": original, "store_id": store_id, "sku_id": sku_id,
            "channel": channel, "return_qty": qty, "refund_amt_usd": Decimal(refund), "return_reason_cd": reason,
            "return_reason_group": group, "restock_flag": restock, "is_fraud_suspect": fraud,
            "return_dt": return_dt}


def with_category(df, spark):
    from pyspark.sql import functions as F
    mapping = F.create_map(*[x for k, v in CATEGORY.items() for x in (F.lit(k), F.lit(v))])
    return df.withColumn("category_cd", mapping[F.col("sku_id")])


@pytest.fixture
def frames(spark):
    sales = table_df(spark, Tables.FACT_SALES_LINE, [
        sale(1, "S0101", "SKU0000124", 100, "8000.00"),
        sale(2, "S0101", "SKU0000118", 100, "5000.00"),
        sale(3, "S0102", "SKU0000124", 100, "8000.00"),
        sale(4, "S0102", "SKU0000101", 50, "250.00"),
        sale(5, "S0102", "SKU0000101", -2, "-10.00", is_return=True),
    ])
    returns = table_df(spark, Tables.FACT_RETURNS, [
        ret(1, "S0101", "SKU0000124", 30, "-2400.00", "DEFECTIVE", "QUALITY"),
        ret(2, "S0102", "SKU0000124", 2, "-160.00", "CHANGED_MIND", "PREFERENCE"),
        ret(3, "S0101", "SKU0000118", 10, "-500.00", "WRONG_SIZE", "FIT", fraud=True, original=None),
        ret(4, "S0102", "SKU0000101", 1, "-5.00", "NO_RECEIPT", None, original=None, restock=False),
    ])
    return with_category(sales, spark), with_category(returns, spark)


def test_return_rates_by_store(frames):
    sales, returns = frames
    rates = dict((r["store_id"], r) for r in rows_as_dicts(rr.return_rates(sales, returns, ["store_id"])))
    s1 = rates["S0101"]
    assert s1["units_sold"] == 200 and s1["units_returned"] == 40
    assert s1["return_rate_units_pct"] == 20.0
    assert s1["refund_usd"] == 2900.0
    assert s1["return_rate_amt_pct"] == round(2900 / 13000.0 * 100, 4)
    assert s1["fraud_suspect_count"] == 1 and s1["unmatched_count"] == 1
    s2 = rates["S0102"]
    assert s2["units_sold"] == 150                       # the return line on the sales fact is excluded
    assert s2["no_receipt_count"] == 1
    assert s2["restocked_count"] == 1


def test_return_rates_keep_return_only_groups(spark, frames):
    sales, returns = frames
    rows = rows_as_dicts(rr.return_rates(sales.where("sku_id != 'SKU0000118'"), returns, ["sku_id"]))
    jacket = [r for r in rows if r["sku_id"] == "SKU0000118"][0]
    assert jacket["units_sold"] == 0
    assert jacket["return_rate_units_pct"] is None


def test_reason_mix_falls_back_to_business_rule(frames):
    _, returns = frames
    mix = dict((r["store_id"], r) for r in rows_as_dicts(rr.reason_mix(returns, ["store_id"])))
    assert mix["S0101"]["quality_pct"] == 75.0
    assert mix["S0101"]["fit_pct"] == 25.0
    # group missing on the row -> derived from the reason code (NO_RECEIPT -> POLICY)
    assert mix["S0102"]["policy_pct"] == round(100 / 3.0, 2)
    assert mix["S0102"]["preference_pct"] == round(200 / 3.0, 2)
    assert set(k for k in mix["S0101"] if k.endswith("_pct")) == set("%s_pct" % g.lower() for g in rr.REASON_GROUPS)


def test_flag_high_return_skus(frames):
    sales, returns = frames
    sku = rr.return_rates(sales, returns, ["category_cd", "sku_id", "store_id"])
    cat = rr.return_rates(sales, returns, ["category_cd"])
    flagged = dict(((r["store_id"], r["sku_id"]), r)
                   for r in rows_as_dicts(rr.flag_high_return_skus(sku, cat, min_units=20, z_threshold=3.0)))
    hot = flagged[("S0101", "SKU0000124")]
    assert hot["category_return_rate_pct"] == 16.0
    assert hot["return_rate_zscore"] == pytest.approx((0.30 - 0.16) / (0.16 * 0.84 / 100) ** 0.5, abs=1e-3)
    assert hot["is_high_return"] is True
    assert flagged[("S0102", "SKU0000124")]["is_high_return"] is False
    # the jacket is the only SKU of its category -> its rate is the category rate
    assert flagged[("S0101", "SKU0000118")]["return_rate_zscore"] == 0.0
    strict = rows_as_dicts(rr.flag_high_return_skus(sku, cat, min_units=500))
    assert not any(r["is_high_return"] for r in strict)


def test_store_risk_band_col(spark):
    from sa_testkit.spark_helpers import create_df
    df = create_df(spark, [{"s": v} for v in (None, 0.0, 8.0, 15.0, 30.0)], "s DOUBLE")
    bands = [r["b"] for r in rows_as_dicts(df.withColumn("b", rr.store_risk_band_col("s")))]
    assert bands == ["LOW", "LOW", "MEDIUM", "HIGH", "CRITICAL"]


@pytest.fixture
def job_run(spark, job_config):
    def run(sales=None, returns=None):
        job = rr.ReturnRateAnalysisJob(spark, job_config, RUN_DATE)
        captured = stub_job_io(job, {
            Tables.FACT_SALES_LINE: sales if sales is not None else fact_sales_line_df(spark),
            Tables.FACT_RETURNS: returns if returns is not None else fact_returns_df(spark),
            Tables.V_PRODUCT_CURRENT: v_product_current_df(spark),
            Tables.DIM_STORE: dim_store_df(spark),
        })
        exports, summaries = {}, []
        job.write_export = lambda name, frame: exports.__setitem__(name, rows_as_dicts(frame))
        job.write_summary = lambda summary: summaries.append(json.loads(json.dumps(summary, default=str)))
        return job, job.run(), captured, exports, summaries
    return run


def test_job_on_sample_data(job_run):
    job, result, captured, exports, summaries = job_run()
    assert result.status == STATUS_SUCCESS, result.error
    assert list(exports) == ["category_return_rates", "store_return_risk", "high_return_skus",
                             "daily_store_anomalies"]
    categories = exports["category_return_rates"]
    assert categories and all(r["category_name"] for r in categories if r["category_cd"])
    stores = dict((r["store_id"], r) for r in exports["store_return_risk"])
    assert stores["S0101"]["store_name"] == "SynthMart Port Alder Hyper"
    assert stores["S0101"]["risk_band"] in ("LOW", "MEDIUM", "HIGH", "CRITICAL")
    summary = summaries[0]
    assert summary["lookback_days"] == 28
    assert summary["window_start"] == "2023-12-19"
    assert summary["units_returned"] > 0
    assert summary["status"] in ("GREEN", "AMBER", "RED")
    assert summary["target_return_rate_pct"] == 6.5
    assert result.metrics["return_rate_status"] == summary["status"]
    assert captured.tables_written() == []
    reads = dict((name, flt) for name, flt, _ in captured.reads)
    assert reads[Tables.FACT_RETURNS] == "return_dt BETWEEN '2023-10-18' AND '2024-01-15'"


def test_job_skips_empty_window(spark, job_run):
    _, result, _, exports, _ = job_run(sales=table_df(spark, Tables.FACT_SALES_LINE, []),
                                       returns=table_df(spark, Tables.FACT_RETURNS, []))
    assert result.status == STATUS_SKIPPED
    assert exports == {}


def test_daily_store_anomalies_flags_spike(spark, job_config):
    sales_rows, return_rows = [], []
    for i in range(40):
        day = str(RUN_DATE - datetime.timedelta(days=39 - i))
        sales_rows.append(sale(i, "S0101", "SKU0000101", 100, "1000.00", sale_dt=day))
        refund = "-400.00" if day == "2024-01-14" else "-%d.00" % (40 + (i % 4))
        return_rows.append(ret(i, "S0101", "SKU0000101", 4, refund, "DAMAGED", "QUALITY", return_dt=day))
    sales = table_df(spark, Tables.FACT_SALES_LINE, sales_rows)
    returns = table_df(spark, Tables.FACT_RETURNS, return_rows)
    job = rr.ReturnRateAnalysisJob(spark, job_config, RUN_DATE)
    anomalies = rows_as_dicts(job.daily_store_anomalies(sales, returns, datetime.date(2023, 12, 19)))
    assert [a["business_dt"] for a in anomalies] == ["2024-01-14"]
    assert anomalies[0]["return_rate_amt_pct"] == 40.0
