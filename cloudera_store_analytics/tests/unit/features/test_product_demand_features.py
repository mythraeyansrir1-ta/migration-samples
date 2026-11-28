"""Tests for store_analytics.features.product_demand_features."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.constants import STATUS_SKIPPED
from store_analytics.common.table_registry import Tables
from store_analytics.features import product_demand_features as pdf

from sa_testkit.builders import dim_store_df, v_product_current_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

D = datetime.date
WEEK_END = D(2024, 1, 13)       # Saturday, week 2024-01-07 .. 2024-01-13
WEEK_START = D(2024, 1, 7)


def sale(sku_id, store_id, sale_dt, qty, net, is_return=False):
    return {"sales_line_id": "%s-%s-%s" % (sku_id, store_id, sale_dt), "txn_id": "T", "sku_id": sku_id,
            "store_id": store_id, "qty": qty, "net_amt_usd": Decimal(str(net)), "is_return": is_return,
            "sale_dt": str(sale_dt)}


def hist(sku_id, store_id, week, units):
    return {"sku_id": sku_id, "store_id": store_id, "units_sold_wk": units, "week_start_dt": str(week)}


@pytest.fixture
def week_lines(spark):
    return table_df(spark, Tables.FACT_SALES_LINE, [
        sale("SKU0000101", "S0101", "2024-01-08", 3, 11.97),
        sale("SKU0000101", "S0101", "2024-01-12", 2, 7.98),
        sale("SKU0000101", "S0101", "2024-01-12", -1, -3.99, is_return=True),
        sale("SKU0000112", "S0102", "2024-01-13", 1, 5.99),
    ])


@pytest.fixture
def history(spark):
    return table_df(spark, Tables.FEAT_PRODUCT_DEMAND, [
        hist("SKU0000101", "S0101", D(2023, 12, 31), 4), hist("SKU0000101", "S0101", D(2023, 12, 24), 5),
        hist("SKU0000101", "S0101", D(2023, 12, 10), 6), hist("SKU0000101", "S0101", D(2023, 1, 8), 7),
        hist("SKU0000104", "S0101", D(2023, 12, 31), 2),
        # stale series: last sale 20 weeks ago, not active any more
        hist("SKU0000137", "S0103", D(2023, 8, 20), 9),
    ])


@pytest.fixture
def bridge(spark):
    rows = []
    for offset in range(7):
        day = WEEK_START + datetime.timedelta(days=offset)
        rows.append({"sku_id": "SKU0000101", "store_id": "S0101", "effective_price": Decimal("3.99") if offset < 3
                     else Decimal("4.99"), "is_on_promo": offset < 3, "calendar_dt": str(day)})
    return table_df(spark, Tables.BRIDGE_PRICE_PROMO_DAILY, rows)


@pytest.fixture
def inventory(spark):
    rows = [{"sku_id": "SKU0000104", "store_id": "S0101", "is_stockout": True, "snapshot_dt": "2024-01-09"},
            {"sku_id": "SKU0000104", "store_id": "S0101", "is_stockout": True, "snapshot_dt": "2024-01-10"},
            {"sku_id": "SKU0000104", "store_id": "S0101", "is_stockout": False, "snapshot_dt": "2024-01-11"}]
    return table_df(spark, Tables.FACT_INVENTORY_DAILY, rows)


def test_weekly_sales_excludes_returns_and_uses_sunday_weeks(week_lines):
    out = dict(((r["sku_id"], str(r["week_start_dt"])), r) for r in pdf.weekly_sales(week_lines).collect())
    assert out[("SKU0000101", "2024-01-07")]["units_sold_wk"] == 5
    assert out[("SKU0000101", "2024-01-07")]["net_amt_wk"] == pytest.approx(19.95)
    assert out[("SKU0000112", "2024-01-07")]["units_sold_wk"] == 1


def test_weekly_price_promo_and_stockouts(bridge, inventory, spark):
    price = pdf.weekly_price_promo(bridge).collect()[0]
    assert price["promo_days_in_week"] == 3
    assert price["avg_effective_price"] == pytest.approx((3 * 3.99 + 4 * 4.99) / 7)
    doubled = inventory.unionByName(inventory)       # re-delivered snapshot rows
    stock = pdf.weekly_stockouts(doubled).collect()[0]
    assert stock["stockout_days_in_week"] == 2


def test_active_series(history):
    active = sorted((r["sku_id"], r["store_id"]) for r in pdf.active_series(history, WEEK_START, 13).collect())
    assert active == [("SKU0000101", "S0101"), ("SKU0000104", "S0101")]


def _job(spark, job_config, tables, run_date=WEEK_END, **params):
    config = job_config.with_overrides({"features.write_metadata": False})
    job = pdf.ProductDemandFeaturesJob(spark, config, run_date, params=params)
    return job, stub_job_io(job, tables)


def _tables(spark, week_lines, history, bridge, inventory):
    return {Tables.FACT_SALES_LINE: week_lines, Tables.BRIDGE_PRICE_PROMO_DAILY: bridge,
            Tables.FACT_INVENTORY_DAILY: inventory, Tables.V_PRODUCT_CURRENT: v_product_current_df(spark),
            Tables.DIM_STORE: dim_store_df(spark), Tables.FEAT_PRODUCT_DEMAND: history}


def test_job_skips_mid_week(spark, job_config, week_lines, history, bridge, inventory):
    job, captured = _job(spark, job_config, _tables(spark, week_lines, history, bridge, inventory),
                         run_date=D(2024, 1, 15))
    assert job.execute()["status"] == STATUS_SKIPPED
    assert not captured


def test_job_builds_week_features(spark, job_config, week_lines, history, bridge, inventory):
    job, captured = _job(spark, job_config, _tables(spark, week_lines, history, bridge, inventory))
    metrics = job.execute()
    assert metrics["partition"] == "2024-01-07"
    out = captured[Tables.FEAT_PRODUCT_DEMAND]
    assert out.columns[-1] == "week_start_dt"
    rows = dict(((r["sku_id"], r["store_id"]), r) for r in rows_as_dicts(out))
    assert set(rows) == {("SKU0000101", "S0101"), ("SKU0000104", "S0101"), ("SKU0000112", "S0102")}

    apples = rows[("SKU0000101", "S0101")]
    assert apples["units_sold_wk"] == 5
    assert apples["net_amt_wk"] == Decimal("19.95")
    assert (apples["units_lag_1w"], apples["units_lag_2w"], apples["units_lag_4w"], apples["units_lag_52w"]) == \
        (4, 5, 6, 7)
    assert apples["units_ma_4w"] == Decimal("3.5000")          # weeks 12-17 (0), 12-24, 12-31, 01-07
    assert float(apples["units_ma_13w"]) == pytest.approx(20 / 13.0, abs=1e-4)
    assert apples["promo_days_in_week"] == 3
    assert apples["avg_effective_price"] == Decimal("4.56")
    assert apples["holiday_flag"] is False
    assert apples["seasonality_index"] == Decimal("1.000000")  # too little history for an index
    assert apples["product_sk"] == 1 and apples["store_sk"] == 1
    assert apples["category_cd"] == "C1010"
    assert float(apples["trend_slope_13w"]) > 0

    milk = rows[("SKU0000104", "S0101")]
    assert milk["units_sold_wk"] == 0
    assert milk["units_lag_1w"] == 2
    assert milk["units_lag_2w"] is None and milk["units_lag_52w"] is None   # series younger than the lag
    assert milk["stockout_days_in_week"] == 2
    assert milk["avg_effective_price"] is None

    water = rows[("SKU0000112", "S0102")]
    assert water["units_lag_1w"] is None
    assert water["units_ma_4w"] == Decimal("0.2500")
    assert job.metrics["holiday_week"] == 0
    assert job.metadata_extra()["fiscal_week_of_year"] == 50


def test_job_history_from_facts(spark, job_config, bridge, inventory):
    lines = table_df(spark, Tables.FACT_SALES_LINE, [
        sale("SKU0000101", "S0101", "2024-01-09", 2, 9.98),
        sale("SKU0000101", "S0101", "2024-01-02", 4, 19.96),
        sale("SKU0000101", "S0101", "2023-12-27", 1, 4.99)])
    tables = _tables(spark, lines, None, bridge, inventory)
    del tables[Tables.FEAT_PRODUCT_DEMAND]
    job, captured = _job(spark, job_config, tables, history_source="facts", use_seasonality="false")
    job.execute()
    row = rows_as_dicts(captured[Tables.FEAT_PRODUCT_DEMAND])[0]
    assert row["units_sold_wk"] == 2
    assert row["units_lag_1w"] == 4           # week of 2023-12-31
    assert row["units_lag_2w"] == 1           # 2023-12-27 belongs to the week of 2023-12-24
    assert Tables.FEAT_PRODUCT_DEMAND not in captured.tables_read()


def test_holiday_week_flag(spark, job_config):
    # week 2023-11-19 .. 2023-11-25 contains Thanksgiving and Black Friday
    lines = table_df(spark, Tables.FACT_SALES_LINE, [sale("SKU0000132", "S0101", "2023-11-24", 6, 120.0)])
    tables = {Tables.FACT_SALES_LINE: lines,
              Tables.BRIDGE_PRICE_PROMO_DAILY: table_df(spark, Tables.BRIDGE_PRICE_PROMO_DAILY, []),
              Tables.FACT_INVENTORY_DAILY: table_df(spark, Tables.FACT_INVENTORY_DAILY, []),
              Tables.V_PRODUCT_CURRENT: v_product_current_df(spark), Tables.DIM_STORE: dim_store_df(spark),
              Tables.FEAT_PRODUCT_DEMAND: table_df(spark, Tables.FEAT_PRODUCT_DEMAND, [])}
    job, captured = _job(spark, job_config, tables, run_date=D(2023, 11, 25))
    job.execute()
    row = rows_as_dicts(captured[Tables.FEAT_PRODUCT_DEMAND])[0]
    assert row["holiday_flag"] is True
    assert job.metrics["history_missing"] == 1


def test_invalid_history_source(spark, job_config):
    job, _ = _job(spark, job_config, {}, history_source="oracle")
    with pytest.raises(ValueError):
        job.settings()
