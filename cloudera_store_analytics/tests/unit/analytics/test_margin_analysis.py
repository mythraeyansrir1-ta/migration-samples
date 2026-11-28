"""Tests for store_analytics.analytics.margin_analysis."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.analytics import margin_analysis as ma
from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.date_utils import fiscal_period_bounds
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.table_registry import Tables

from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

PERIOD_END = datetime.date(2024, 2, 3)          # last day of FY2023 P12
LINES_DDL = ("dept_cd STRING, category_cd STRING, sku_id STRING, qty INT, net_amt DECIMAL(18,2), "
             "cost_amt DECIMAL(18,2), is_return BOOLEAN, sale_dt STRING")


def totals(rows):
    return ma.totals_by_category([{"dept_cd": d, "category_cd": c, "net_sales": n, "gross_margin": g,
                                   "promo_funding": f, "shrink": s} for d, c, n, g, f, s in rows])


TY = [("D10", "C1010", 600.0, 180.0, 12.0, 6.0), ("D20", "C2010", 400.0, 160.0, 0.0, 4.0)]
LY = [("D10", "C1010", 500.0, 140.0, 5.0, 5.0), ("D20", "C2010", 500.0, 175.0, 0.0, 2.0)]


def test_bridge_decomposes_rate_change():
    summary, lines, categories = ma.compute_margin_bridge(totals(TY), totals(LY))
    assert summary["gross_margin_change_bps"] == pytest.approx(250.0)
    assert summary["mix_bps"] == pytest.approx(-70.0)
    assert summary["rate_bps"] == pytest.approx(320.0)
    assert summary["funding_bps"] == pytest.approx(70.0)
    assert summary["shrink_bps"] == pytest.approx(-30.0)
    assert summary["net_margin_change_bps"] == pytest.approx(290.0)
    assert summary["bridge_residual_bps"] == pytest.approx(0.0, abs=1e-6)
    by_component = dict((line[1], line) for line in lines)
    assert by_component["ly_net_margin_rate"][2] == pytest.approx(3130.0)
    assert by_component["ty_net_margin_rate"][2] == pytest.approx(3420.0)
    # dollars: volume + mix + rate = gross margin change (340 - 315)
    dollars = sum(by_component[c][3] for c in ("volume", "category_mix", "category_rates"))
    assert dollars == pytest.approx(25.0)
    cat = dict(((row[0], row[1]), row) for row in categories)
    assert cat[("D10", "C1010")][8] == pytest.approx(-35.0)          # mix bps
    assert cat[("D20", "C2010")][9] == pytest.approx(200.0)          # rate bps


def test_bridge_closes_with_new_and_dropped_categories():
    ty = TY + [("D60", "C6010", 100.0, 45.0, 0.0, 0.0)]
    ly = LY + [("D70", "C7010", 80.0, 20.0, 1.0, 0.0)]
    summary, _, categories = ma.compute_margin_bridge(totals(ty), totals(ly))
    assert summary["mix_bps"] + summary["rate_bps"] == pytest.approx(summary["gross_margin_change_bps"], abs=0.02)
    assert summary["bridge_residual_bps"] == pytest.approx(0.0, abs=1e-6)
    new = [row for row in categories if row[1] == "C6010"][0]
    assert new[7] is None and new[3] == 0.0                        # no LY rate / sales


def test_bridge_needs_sales_in_both_periods():
    with pytest.raises(DataQualityError):
        ma.compute_margin_bridge(totals(TY), totals([]))


def test_ly_period_id():
    assert ma.ly_period_id("FY2023P12") == "FY2022P12"
    assert ma.ly_period_id("FY2024P1") == "FY2023P01"


def _margin_summary(spark):
    rows = []
    for period, data in (("FY2023P12", TY), ("FY2022P12", LY)):
        for dept, category, net, gm, funding, shrink in data:
            # split each category over two regions / channels so the job has to aggregate
            for region, channel, share in (("R01", "STORE", Decimal("0.75")), ("R02", "WEB", Decimal("0.25"))):
                rows.append({"region_cd": region, "store_format": "HYPER", "dept_cd": dept, "category_cd": category,
                             "channel": channel, "net_sales_amt": Decimal(str(net)) * share,
                             "gross_margin_amt": Decimal(str(gm)) * share,
                             "promo_funding_amt": Decimal(str(funding)) * share,
                             "shrink_proxy_amt": Decimal(str(shrink)) * share, "fiscal_period_id": period})
    return table_df(spark, Tables.MART_MARGIN_SUMMARY, rows)


def _lines(spark):
    ty_day = fiscal_period_bounds(2023, 12)[0].isoformat()
    ly_day = fiscal_period_bounds(2022, 12)[0].isoformat()
    rows = [("D10", "C1010", "SKU0000101", 10, Decimal("60.00"), Decimal("30.00"), False, ty_day),
            ("D10", "C1010", "SKU0000101", -1, Decimal("-6.00"), Decimal("-3.00"), True, ty_day),
            ("D10", "C1010", "SKU0000101", 10, Decimal("50.00"), Decimal("25.00"), False, ly_day),
            ("D20", "C2010", "SKU0000114", 2, Decimal("50.00"), Decimal("23.00"), False, ty_day)]
    return create_df(spark, rows, LINES_DDL)


def make_job(spark, job_config, run_date=PERIOD_END, params=None, summary=None):
    job = ma.MarginAnalysisJob(spark, job_config, run_date, params=params)
    stub_job_io(job, {Tables.MART_MARGIN_SUMMARY: summary if summary is not None else _margin_summary(spark),
                      Tables.V_SALES_ENRICHED: _lines(spark)})
    exports = {}
    job.write_export = lambda df, name: exports.__setitem__(name, rows_as_dicts(df))
    job.write_summary = lambda payload: exports.__setitem__("summary", dict(payload))
    return job, exports


def test_job_exports_bridge_for_period_end(spark, job_config):
    job, exports = make_job(spark, job_config)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    assert result.metrics["fiscal_period_id"] == "FY2023P12"
    assert result.metrics["net_margin_change_bps"] == pytest.approx(290.0)
    assert set(exports) == {"bridge", "categories", "regions", "summary"}
    assert [row["region_cd"] for row in exports["regions"]] == ["R01", "R02"]
    assert result.metrics["regions"] == 2
    bridge = dict((row["component"], row) for row in exports["bridge"])
    assert bridge["rate_price_effect"]["amount"] == pytest.approx(10.0)
    assert bridge["rate_cost_effect"]["amount"] == pytest.approx(-5.0)
    assert bridge["rate_other"]["amount"] == pytest.approx(bridge["category_rates"]["amount"] - 5.0)
    categories = dict((row["category_cd"], row) for row in exports["categories"])
    assert categories["C1010"]["price_effect_amt"] == pytest.approx(10.0)
    assert categories["C2010"]["price_effect_amt"] is None          # not sold in LY
    assert exports["summary"]["ly_fiscal_period_id"] == "FY2022P12"


def test_job_skips_mid_period(spark, job_config):
    job, exports = make_job(spark, job_config, run_date=datetime.date(2024, 1, 15))
    assert job.run(raise_on_failure=True).status == STATUS_SKIPPED
    assert exports == {}


def test_explicit_period_without_sku_level(spark, job_config):
    job, exports = make_job(spark, job_config, run_date=datetime.date(2024, 2, 10),
                            params={"fiscal_period_id": "FY2023P12", "sku_level": "false"})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    assert "rate_price_effect" not in [row["component"] for row in exports["bridge"]]


def test_missing_ly_partition_fails(spark, job_config):
    summary = _margin_summary(spark).where("fiscal_period_id = 'FY2023P12'")
    job, _ = make_job(spark, job_config, summary=summary)
    with pytest.raises(PartitionNotFoundError):
        job.run(raise_on_failure=True)


def test_totals_by_region_and_region_bridges():
    rows = [{"region_cd": r, "dept_cd": d, "category_cd": c, "net_sales": n * w, "gross_margin": g * w,
             "promo_funding": f * w, "shrink": k * w}
            for r, w in (("R01", 0.6), ("R02", 0.4)) for d, c, n, g, f, k in TY]
    by_region, chain = ma.totals_by_region(rows)
    assert sorted(by_region) == ["R01", "R02"]
    assert chain[("D10", "C1010")].net_sales == pytest.approx(600.0)
    ly_rows = [dict(row, region_cd="R01") for row in rows if row["region_cd"] == "R01"]
    ly_by_region, _ = ma.totals_by_region(ly_rows)
    bridges = ma.region_bridges(by_region, ly_by_region)
    assert [row[0] for row in bridges] == ["R01"]                    # R02 has no LY sales
    assert bridges[0][5] == pytest.approx(0.0)                       # identical periods
