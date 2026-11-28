"""Tests for store_analytics.analytics.category_performance."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.analytics.category_performance import CategoryPerformanceAnalyzer
from store_analytics.common.table_registry import Tables

from sa_testkit.spark_helpers import create_df, filter_condition, rows_as_dicts, table_df

WEEK = datetime.date(2024, 1, 7)
PRIOR = "2023-12-31"
LY = "2023-01-08"
CATS = {"C1010": ("D10", "GROCERY", "Fresh Produce"), "C1020": ("D10", "GROCERY", "Dairy"),
        "C4010": ("D40", "ELECTRONICS", "Audio"), "C6010": ("D60", "TOYS", "Games")}


def mart_row(week, category_cd, region_cd, net, margin, promo=0, returns=0, stockout=2.0, units=10, channel="STORE"):
    dept_cd, dept_name, category_name = CATS[category_cd]
    return {"dept_cd": dept_cd, "dept_name": dept_name, "category_cd": category_cd, "category_name": category_name,
            "region_cd": region_cd, "channel": channel, "net_amt": Decimal(net), "units": units,
            "margin_amt": Decimal(margin), "promo_net_amt": Decimal(promo), "return_amt": Decimal(returns),
            "stockout_rate": Decimal(str(stockout)), "week_start_dt": week}


def mart_rows():
    current = str(WEEK)
    return [
        # produce: two regions, growing
        mart_row(current, "C1010", "R01", 600, 180, promo=120, returns=6, stockout=2.0),
        mart_row(current, "C1010", "R02", 400, 120, promo=80, returns=4, stockout=4.0),
        mart_row(PRIOR, "C1010", "R01", 500, 160), mart_row(PRIOR, "C1010", "R02", 400, 120),
        mart_row(LY, "C1010", "R01", 900, 270),
        # dairy: margin squeeze
        mart_row(current, "C1020", "R01", 500, 100), mart_row(PRIOR, "C1020", "R01", 520, 156),
        mart_row(LY, "C1020", "R01", 480, 140),
        # audio: post-holiday drop
        mart_row(current, "C4010", "R01", 300, 75), mart_row(PRIOR, "C4010", "R01", 600, 150),
        mart_row(LY, "C4010", "R01", 400, 100),
        # games: new category, no last year
        mart_row(current, "C6010", "R02", 100, 40), mart_row(PRIOR, "C6010", "R02", 80, 30),
        # outside the three weeks
        mart_row("2023-12-24", "C1010", "R01", 99999, 1),
    ]


@pytest.fixture
def analyzer(spark, job_config):
    frame = table_df(spark, Tables.MART_WEEKLY_CATEGORY_PERFORMANCE, mart_rows())
    reads = []

    def read_table(name, partition_filter=None):
        reads.append((name, partition_filter))
        assert name == Tables.MART_WEEKLY_CATEGORY_PERFORMANCE
        condition = filter_condition(partition_filter)
        return frame.where(condition) if condition is not None else frame

    a = CategoryPerformanceAnalyzer(spark, job_config, read_table_fn=read_table)
    a.reads = reads
    return a


def test_weeks_for_normalizes_to_sunday(analyzer):
    weeks = analyzer.weeks_for("2024-01-10")
    assert weeks["current"] == WEEK
    assert str(weeks["prior"]) == PRIOR
    assert str(weeks["ly"]) == LY


def test_summarize_week(analyzer):
    summary = dict((r["category_cd"], r) for r in rows_as_dicts(analyzer.summarize_week(WEEK)))
    assert set(summary) == {"C1010", "C1020", "C4010", "C6010"}
    produce = summary["C1010"]
    assert produce["net_amt"] == 1000.0
    assert produce["prior_net_amt"] == 900.0
    assert produce["wow_change_amt"] == 100.0
    assert produce["wow_growth_pct"] == round((1000 / 900.0 - 1) * 100, 2)
    assert produce["yoy_growth_pct"] == round((1000 / 900.0 - 1) * 100, 2)
    assert produce["margin_pct"] == 30.0
    assert produce["margin_bps_wow"] == int(round((30.0 - 280 / 900.0 * 100) * 100))
    assert produce["promo_share_pct"] == 20.0
    assert produce["return_rate_pct"] == 1.0
    assert produce["stockout_rate"] == pytest.approx((2.0 * 600 + 4.0 * 400) / 1000)
    assert produce["share_of_dept_pct"] == round(1000 / 1500.0 * 100, 2)
    assert produce["net_amt_rank_in_dept"] == 1
    assert summary["C1020"]["net_amt_rank_in_dept"] == 2
    assert produce["performance_flag"] == "GROWING"
    assert summary["C4010"]["performance_flag"] == "ALERT"          # -50 % week over week
    assert summary["C6010"]["performance_flag"] == "NEW"
    assert summary["C6010"]["yoy_growth_pct"] is None
    assert summary["C1020"]["margin_status"] == "RED"               # 20 % vs 31 % target
    assert produce["margin_status"] == "AMBER"                      # 30 % within 5 % of target
    assert summary["C6010"]["margin_status"] == "GREEN"
    assert analyzer.reads[0][1] == "week_start_dt IN ('2024-01-07', '2023-12-31', '2023-01-08')"


def test_summarize_week_by_region(analyzer):
    rows = rows_as_dicts(analyzer.summarize_week(WEEK, by=["region_cd"]))
    produce = dict((r["region_cd"], r) for r in rows if r["category_cd"] == "C1010")
    assert produce["R01"]["wow_growth_pct"] == 20.0
    assert produce["R02"]["wow_growth_pct"] == 0.0
    assert produce["R02"]["yoy_growth_pct"] is None
    assert produce["R01"]["share_of_dept_pct"] == round(600 / 1100.0 * 100, 2)


def test_top_movers(analyzer):
    summary = analyzer.summarize_week(WEEK)
    movers = rows_as_dicts(analyzer.top_movers(summary, n=3))
    # C1020 (-20) and C6010 (+20) tie on the absolute change; category code breaks the tie
    assert [m["category_cd"] for m in movers] == ["C4010", "C1010", "C1020"]
    assert list(movers[0].keys()) == ["category_cd", "category_name", "net_amt", "wow_change_amt",
                                      "wow_growth_pct", "yoy_growth_pct"]
    yoy = rows_as_dicts(analyzer.top_movers(summary, n=1, metric="yoy_change_amt"))
    # produce (+100) and audio (-100) tie; games has no last year and is left out
    assert (yoy[0]["category_cd"], yoy[0]["yoy_change_amt"]) == ("C1010", 100.0)
    with pytest.raises(ValueError):
        analyzer.top_movers(summary, metric="nope")


def test_department_rollup_and_underperformers(analyzer):
    summary = analyzer.summarize_week(WEEK)
    depts = dict((r["dept_cd"], r) for r in rows_as_dicts(analyzer.department_rollup(summary)))
    assert depts["D10"]["net_amt"] == 1500.0
    assert depts["D10"]["categories"] == 2
    assert depts["D10"]["wow_growth_pct"] == round((1500 / 1420.0 - 1) * 100, 2)
    flagged = [r["category_cd"] for r in rows_as_dicts(analyzer.underperformers(summary))]
    assert flagged == ["C4010", "C1020"]


def test_weekly_trend_and_slopes(analyzer):
    trend = analyzer.weekly_trend(WEEK, weeks=3, categories=["C1010"])
    rows = rows_as_dicts(trend)
    assert [r["week_start_dt"] for r in rows] == ["2023-12-24", PRIOR, str(WEEK)]
    slopes = analyzer.trend_slopes(analyzer.weekly_trend(WEEK, weeks=2))
    assert slopes["C1010"] == 100.0
    assert slopes["C4010"] == -300.0


def test_anomaly_scan_on_daily_series(spark, job_config):
    ddl = "category_cd STRING, region_cd STRING, sale_dt STRING, channel STRING, net_amt DECIMAL(18,2), " \
          "net_amt_usd DECIMAL(18,2), margin_amt DECIMAL(18,2)"
    rows = []
    for i in range(60):
        day = WEEK - datetime.timedelta(days=53 - i)
        margin = 30 + (i % 3) if day < WEEK else 18
        rows.append({"category_cd": "C1020", "region_cd": "R01", "sale_dt": str(day), "channel": "STORE",
                     "net_amt": Decimal(100), "net_amt_usd": Decimal(100), "margin_amt": Decimal(margin)})
        rows.append({"category_cd": "C1020", "region_cd": "R01", "sale_dt": str(day), "channel": "WEB",
                     "net_amt": Decimal(100), "net_amt_usd": Decimal(100), "margin_amt": Decimal(90)})
    daily = create_df(spark, rows, ddl)

    def read_table(name, partition_filter=None):
        assert name == Tables.V_SALES_ENRICHED
        return daily.where(partition_filter)

    analyzer = CategoryPerformanceAnalyzer(spark, job_config, read_table_fn=read_table)
    series = rows_as_dicts(analyzer.daily_series(WEEK - datetime.timedelta(days=3), WEEK))
    assert len(series) == 4 and series[0]["margin_rate"] == pytest.approx(0.3, abs=0.03)
    anomalies = rows_as_dicts(analyzer.anomaly_scan(WEEK, history_days=50))
    assert [a["sale_dt"] for a in anomalies][:1] == [str(WEEK)]
    assert all(a["anomaly_direction"] == "LOW" for a in anomalies)
    with pytest.raises(ValueError):
        analyzer.daily_series(WEEK, WEEK - datetime.timedelta(days=1))
