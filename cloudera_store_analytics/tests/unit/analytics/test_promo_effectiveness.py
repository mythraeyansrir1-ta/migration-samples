"""Tests for store_analytics.analytics.promo_effectiveness."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.analytics import promo_effectiveness as pe
from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables

from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

D = datetime.date
RUN_DATE = D(2024, 1, 10)
PROMO_START, PROMO_END = D(2024, 1, 1), D(2024, 1, 7)
SKU_A, SKU_A2, SKU_B = "SKU0000101", "SKU0000102", "SKU0000104"
PARAMS = {"pre_days": "7", "post_days": "3", "reevaluation_days": "1", "use_seasonality": "false"}

DAILY_DDL = ("promo_id STRING, sku_id STRING, store_id STRING, calendar_dt STRING, period STRING, units INT, "
             "is_on_promo BOOLEAN, is_clearance BOOLEAN, category_cd STRING, regular_price DOUBLE, unit_cost DOUBLE")


def days(start, end):
    current = start
    while current <= end:
        yield current
        current += datetime.timedelta(days=1)


def promo_row(promo_id, start, end, promo_type="PCT_OFF", supplier="SUP10014", terms=None, budget="1000.00"):
    return {"promo_sk": 1, "promo_id": promo_id, "promo_name": "Test %s" % promo_id, "promo_type": promo_type,
            "discount_value": Decimal("20.0000"), "start_date": start, "end_date": end,
            "duration_days": (end - start).days + 1, "funding_supplier_id": supplier,
            "budget_amt": Decimal(budget), "terms": terms if terms is not None else {"funding_pct": "50"}}


# ---------------------------------------------------------------------------------------------------
# promos_to_evaluate
# ---------------------------------------------------------------------------------------------------
def test_promos_to_evaluate_selects_closed_post_windows(spark):
    promos = table_df(spark, Tables.DIM_PROMOTION, [
        promo_row("PRM900001", PROMO_START, PROMO_END),
        promo_row("PRM900002", D(2023, 12, 1), D(2023, 12, 20)),                     # evaluated long ago
        promo_row("PRM900003", PROMO_START, PROMO_END, promo_type="LOYALTY_MULTIPLIER"),
        promo_row("PRM900004", D(2023, 9, 1), PROMO_END),                           # evergreen, > 56 days
        promo_row("PRM900005", D(2024, 1, 5), D(2024, 1, 9)),                       # post window still open
    ])
    out = rows_as_dicts(pe.promos_to_evaluate(promos, RUN_DATE, pre_days=7, post_days=3, reevaluation_days=1))
    assert [r["promo_id"] for r in out] == ["PRM900001"]
    row = out[0]
    assert row["pre_start_dt"] == "2023-12-25"
    assert row["start_dt"] == "2024-01-01" and row["end_dt"] == "2024-01-07"
    assert row["post_end_dt"] == "2024-01-10"
    assert row["promo_days"] == 7 and row["pre_days"] == 7 and row["post_days"] == 3
    assert row["promo_end_month"] == "2024-01"
    assert row["funding_pct"] == 50.0


def test_promos_to_evaluate_explicit_ids_ignore_reevaluation_window(spark):
    promos = table_df(spark, Tables.DIM_PROMOTION, [
        promo_row("PRM900002", D(2023, 12, 1), D(2023, 12, 20)),
        promo_row("PRM900005", D(2024, 1, 5), D(2024, 1, 9)),
    ])
    out = pe.promos_to_evaluate(promos, RUN_DATE, pre_days=7, post_days=3, promo_ids=["PRM900002", "PRM900005"])
    assert [r["promo_id"] for r in out.collect()] == ["PRM900002"]


# ---------------------------------------------------------------------------------------------------
# estimate_baseline
# ---------------------------------------------------------------------------------------------------
def _baseline_frame(spark, pre_start, promo_start, promo_days=3):
    rows = []
    for index, day in enumerate(days(pre_start, pre_start + datetime.timedelta(days=6))):
        on_other_promo = index < 2
        rows.append(("P1", SKU_A, "S0101", day.isoformat(), "PRE", 50 if on_other_promo else 10, on_other_promo,
                     False, "C1010", 5.0, 2.0))
        rows.append(("P1", SKU_A2, "S0101", day.isoformat(), "PRE", 4, False, False, "C1010", 3.0, 1.0))
    for day in days(promo_start, promo_start + datetime.timedelta(days=promo_days - 1)):
        rows.append(("P1", SKU_A, "S0101", day.isoformat(), "PROMO", 30, True, False, "C1010", 5.0, 2.0))
        rows.append(("P1", SKU_A2, "S0101", day.isoformat(), "PROMO", 8, True, False, "C1010", 3.0, 1.0))
    return create_df(spark, rows, DAILY_DDL)


def test_estimate_baseline_uses_clean_pre_days(spark):
    daily = _baseline_frame(spark, D(2023, 12, 25), PROMO_START)
    row = pe.estimate_baseline(daily).collect()[0]
    assert row["baseline_method"] == "CLEAN_PRE"
    assert row["cells"] == 2 and row["promo_days"] == 3 and row["clean_pre_days"] == 7
    # clean: A 5 days x 10, A2 7 days x 4 = 78 units over 12 cell-days -> 6.5 x 2 cells
    assert row["baseline_units_per_day"] == pytest.approx(13.0)
    assert row["baseline_units"] == pytest.approx(39.0)
    assert row["seasonal_factor"] == pytest.approx(1.0)
    assert row["avg_regular_price"] == pytest.approx(4.0)
    assert row["baseline_net_amt"] == pytest.approx(39.0 * 4.0)
    assert row["baseline_margin_amt"] == pytest.approx(39.0 * (4.0 - 1.5))


def test_estimate_baseline_falls_back_to_full_pre_period(spark):
    daily = _baseline_frame(spark, D(2023, 12, 25), PROMO_START)
    row = pe.estimate_baseline(daily, min_clean_days=8).collect()[0]
    assert row["baseline_method"] == "PRE_ALL"
    assert row["baseline_units_per_day"] == pytest.approx((150 + 28) / 14.0 * 2)


def test_estimate_baseline_without_pre_period(spark):
    rows = [("P1", SKU_A, "S0101", "2024-01-01", "PROMO", 10, True, False, "C1010", 5.0, 2.0)]
    row = pe.estimate_baseline(create_df(spark, rows, DAILY_DDL)).collect()[0]
    assert row["baseline_method"] == "NONE"
    assert row["baseline_units"] is None


def test_estimate_baseline_accepts_notebook_frame(spark):
    """The promo deep-dive notebook passes a frame without category / cost columns."""
    ddl = ("sku_id STRING, store_id STRING, calendar_dt STRING, units BIGINT, is_on_promo BOOLEAN, "
           "is_clearance BOOLEAN, promo_id STRING, period STRING")
    rows = [(SKU_A, "S0101", d.isoformat(), 6, False, False, "P1", "PRE") for d in days(D(2023, 12, 25), D(2023, 12, 31))]
    rows += [(SKU_A, "S0101", d.isoformat(), 9, True, False, "P1", "PROMO") for d in days(PROMO_START, PROMO_END)]
    row = pe.estimate_baseline(create_df(spark, rows, ddl)).collect()[0]
    assert row["baseline_units"] == pytest.approx(42.0)
    assert "baseline_net_amt" not in row.asDict()


def test_estimate_baseline_applies_fiscal_week_seasonality(spark):
    from store_analytics.features.seasonality import fiscal_week_of_year
    pre_start, promo_start = D(2023, 12, 24), D(2023, 12, 31)        # Sunday-aligned fiscal weeks
    daily = _baseline_frame(spark, pre_start, promo_start)
    seasonality = create_df(spark, [("C1010", fiscal_week_of_year(pre_start), 1.0),
                                    ("C1010", fiscal_week_of_year(promo_start), 1.2)],
                            "category_cd STRING, week_of_year INT, seasonality_index DOUBLE")
    row = pe.estimate_baseline(daily, seasonality=pe.normalize_seasonality(seasonality)).collect()[0]
    assert row["seasonal_factor"] == pytest.approx(1.2)
    assert row["baseline_units"] == pytest.approx(13.0 * 3 * 1.2)


def test_estimate_baseline_bounds_the_seasonal_factor(spark):
    from store_analytics.features.seasonality import fiscal_week_of_year
    pre_start, promo_start = D(2023, 12, 24), D(2023, 12, 31)
    seasonality = create_df(spark, [("C1010", fiscal_week_of_year(pre_start), 0.5),
                                    ("C1010", fiscal_week_of_year(promo_start), 4.0)],
                            "category_cd STRING, week_of_year INT, seasonality_index DOUBLE")
    row = pe.estimate_baseline(_baseline_frame(spark, pre_start, promo_start), seasonality=seasonality).collect()[0]
    assert row["seasonal_factor"] == pytest.approx(pe.SEASONAL_FACTOR_MAX)


def test_normalize_seasonality_rejects_unusable_frames(spark):
    frame = create_df(spark, [("C1010", 3, 1.1)], "category_cd STRING, week_start_dt INT, idx DOUBLE")
    assert pe.normalize_seasonality(frame) is None
    assert pe.normalize_seasonality(None) is None
    fiscal = create_df(spark, [("C1010", 3, 1.1), ("C1010", 3, 0.9)],
                       "category_cd STRING, fiscal_week_of_year INT, seasonality_index DOUBLE")
    assert rows_as_dicts(pe.normalize_seasonality(fiscal)) == [
        {"category_cd": "C1010", "week_of_year": 3, "seasonality_index": pytest.approx(1.0)}]


def test_effectiveness_band_expr_matches_business_rules(spark):
    from store_analytics.common.business_rules import effectiveness_band
    cases = [(2.5, 30.0), (2.5, 20.0), (1.3, 12.0), (1.1, 2.0), (0.8, 6.0), (0.5, -3.0), (None, 10.0), (1.5, None)]
    df = create_df(spark, cases, "roi DOUBLE, uplift_pct DOUBLE")
    got = [row["band"] for row in df.select(pe.effectiveness_band_expr().alias("band")).collect()]
    assert got == [effectiveness_band(roi, uplift) for roi, uplift in cases]


# ---------------------------------------------------------------------------------------------------
# job end to end
# ---------------------------------------------------------------------------------------------------
def _bridge_rows():
    rows = []
    for day in days(D(2023, 12, 25), RUN_DATE):
        on_promo = PROMO_START <= day <= PROMO_END
        rows.append({"sku_id": SKU_A, "store_id": "S0101", "calendar_dt": day.isoformat(),
                     "regular_price": Decimal("5.00"), "effective_price": Decimal("4.00" if on_promo else "5.00"),
                     "price_type": "REGULAR", "active_promo_ids": ["PRM900001"] if on_promo else [],
                     "best_promo_id": "PRM900001" if on_promo else None, "is_on_promo": on_promo,
                     "is_clearance": False})
    return rows


def _line(txn_id, sku, day, qty, net, cost):
    return {"sales_line_id": "%s-%s" % (txn_id, sku), "txn_id": txn_id, "sku_id": sku, "store_id": "S0101",
            "qty": qty, "net_amt": Decimal(str(net)), "cost_amt": Decimal(str(cost)),
            "margin_amt": Decimal(str(net - cost)), "is_return": False, "sale_dt": day.isoformat()}


def _sales_rows():
    rows = []
    for day in days(D(2023, 12, 25), D(2023, 12, 31)):
        stamp = day.strftime("%Y%m%d")
        rows += [_line("TA%s1" % stamp, SKU_A, day, 10, 50, 20), _line("TA%s1" % stamp, SKU_B, day, 2, 10, 6),
                 _line("TC%s1" % stamp, SKU_A2, day, 4, 20, 8)]
    for day in days(PROMO_START, PROMO_END):
        stamp = day.strftime("%Y%m%d")
        rows += [_line("TA%s1" % stamp, SKU_A, day, 10, 40, 20), _line("TA%s1" % stamp, SKU_B, day, 2, 10, 6),
                 _line("TA%s2" % stamp, SKU_A, day, 10, 40, 20),
                 _line("TC%s1" % stamp, SKU_A2, day, 2, 10, 4)]
    for day in days(D(2024, 1, 8), RUN_DATE):
        rows.append(_line("TA%s1" % day.strftime("%Y%m%d"), SKU_A, day, 5, 25, 10))
    return rows


def _products():
    return [{"product_sk": 1, "sku_id": SKU_A, "category_cd": "C1010", "dept_cd": "D10", "unit_cost": Decimal("2.0")},
            {"product_sk": 2, "sku_id": SKU_A2, "category_cd": "C1010", "dept_cd": "D10", "unit_cost": Decimal("2.0")},
            {"product_sk": 3, "sku_id": SKU_B, "category_cd": "C1020", "dept_cd": "D10", "unit_cost": Decimal("3.0")}]


def _existing_mart(spark):
    base = dict((c, None) for c in pe.OUTPUT_COLUMNS)
    old = dict(base, promo_id="PRM800001", promo_name="Older promo", promo_type="AMT_OFF", category_cd="C2010",
               region_cd="R02", promo_days=5, effectiveness_band="MARGINAL", promo_end_month="2024-01")
    stale = dict(base, promo_id="PRM900001", promo_name="Stale", promo_type="PCT_OFF", category_cd="C1010",
                 region_cd="R01", roi=0.1, effectiveness_band="INEFFECTIVE", promo_end_month="2024-01")
    other_month = dict(base, promo_id="PRM700001", promo_name="December", promo_type="BOGO", category_cd="C6010",
                       region_cd="R01", promo_end_month="2023-12")
    return table_df(spark, Tables.MART_PROMO_EFFECTIVENESS, [old, stale, other_month])


@pytest.fixture
def job_inputs(spark):
    return {
        Tables.DIM_PROMOTION: table_df(spark, Tables.DIM_PROMOTION, [promo_row("PRM900001", PROMO_START, PROMO_END)]),
        Tables.BRIDGE_PRICE_PROMO_DAILY: table_df(spark, Tables.BRIDGE_PRICE_PROMO_DAILY, _bridge_rows()),
        Tables.FACT_SALES_LINE: table_df(spark, Tables.FACT_SALES_LINE, _sales_rows()),
        Tables.FEAT_PRICE_ELASTICITY: table_df(spark, Tables.FEAT_PRICE_ELASTICITY, [
            {"sku_id": SKU_A, "elasticity_coef": -1.5, "elasticity_band": "ELASTIC", "as_of_week": "2024-01-07"},
            {"sku_id": SKU_A, "elasticity_coef": -3.0, "elasticity_band": "HIGHLY_ELASTIC", "as_of_week": "2023-12-31"},
            {"sku_id": SKU_A, "elasticity_coef": 0.9, "elasticity_band": "INVALID", "as_of_week": "2024-01-07"}]),
        Tables.V_PRODUCT_CURRENT: table_df(spark, Tables.V_PRODUCT_CURRENT, _products()),
        Tables.DIM_STORE: table_df(spark, Tables.DIM_STORE, [{"store_sk": 1, "store_id": "S0101", "region_cd": "R01"}]),
        Tables.MART_PROMO_EFFECTIVENESS: _existing_mart(spark),
    }


def _run(spark, job_config, inputs, **params):
    merged = dict(PARAMS)
    merged.update(params)
    job = pe.PromoEffectivenessJob(spark, job_config, RUN_DATE, params=merged)
    captured = stub_job_io(job, inputs)
    result = job.run(raise_on_failure=True)
    return job, result, captured


def test_job_measures_uplift_halo_cannibalization_and_roi(spark, job_config, job_inputs):
    _, result, captured = _run(spark, job_config, job_inputs)
    assert result.status == STATUS_SUCCESS
    assert result.metrics["promos_evaluated"] == 1
    rows = dict((r["promo_id"], r) for r in rows_as_dicts(captured[Tables.MART_PROMO_EFFECTIVENESS]))
    assert set(rows) == {"PRM900001", "PRM800001"}           # older promo of the month kept, stale row replaced
    row = rows["PRM900001"]
    assert (row["category_cd"], row["region_cd"], row["promo_days"]) == ("C1010", "R01", 7)
    assert row["baseline_units"] == pytest.approx(70.0)
    assert row["promo_units"] == 140
    assert row["incremental_units"] == pytest.approx(70.0)
    assert row["uplift_pct"] == pytest.approx(100.0)
    assert row["baseline_net_amt"] == Decimal("350.00")
    assert row["promo_net_amt"] == Decimal("560.00")
    assert row["incremental_net_amt"] == Decimal("210.00")
    assert row["incremental_margin_amt"] == Decimal("70.00")
    assert row["discount_cost_amt"] == Decimal("140.00")
    assert row["supplier_funding_amt"] == Decimal("70.00")
    assert row["halo_net_amt"] == Decimal("35.00")
    assert row["cannibalization_net_amt"] == Decimal("70.00")
    assert row["post_promo_dip_pct"] == pytest.approx(-50.0)
    # 1 + (70 incremental + 14 halo - 42 cannibalized - 45 dip + 70 funding) / 140
    assert row["roi"] == pytest.approx(1 + 67.0 / 140, abs=1e-4)
    assert row["avg_elasticity"] == pytest.approx(-1.5)
    assert row["effectiveness_band"] == "EFFECTIVE"
    assert row["promo_end_month"] == "2024-01"
    assert captured.tables_written() == [Tables.MART_PROMO_EFFECTIVENESS]
    assert result.metrics["overlapping_cells"] == 0 and result.metrics["price_anomaly_rows"] == 0


def test_job_without_supplier_funding(spark, job_config, job_inputs):
    job_inputs[Tables.DIM_PROMOTION] = table_df(spark, Tables.DIM_PROMOTION, [
        promo_row("PRM900001", PROMO_START, PROMO_END, supplier=None, terms={})])
    _, _, captured = _run(spark, job_config, job_inputs)
    row = [r for r in rows_as_dicts(captured[Tables.MART_PROMO_EFFECTIVENESS]) if r["promo_id"] == "PRM900001"][0]
    assert row["supplier_funding_amt"] == Decimal("0.00")
    assert row["roi"] == pytest.approx(1 - 3.0 / 140, abs=1e-4)
    assert row["effectiveness_band"] == "MARGINAL"


def test_job_skips_when_nothing_finished(spark, job_config, job_inputs):
    job_inputs[Tables.DIM_PROMOTION] = table_df(spark, Tables.DIM_PROMOTION, [
        promo_row("PRM900009", D(2024, 1, 5), D(2024, 1, 20))])
    _, result, captured = _run(spark, job_config, job_inputs)
    assert result.status == STATUS_SKIPPED
    assert Tables.MART_PROMO_EFFECTIVENESS not in captured


def test_job_uses_seasonality_indices(spark, job_config, job_inputs, monkeypatch):
    from store_analytics.features import seasonality
    calls = []

    def fake_indices(df, group_cols, week_col, value_col, years=3):
        calls.append((list(group_cols), week_col, value_col, years, sorted(df.columns)))
        return create_df(spark, [("C1010", week, 1.0) for week in range(1, 53)],
                         "category_cd STRING, week_of_year INT, seasonality_index DOUBLE")

    monkeypatch.setattr(seasonality, "compute_seasonality_indices", fake_indices)
    _, _, captured = _run(spark, job_config, job_inputs, use_seasonality="true", seasonality_years="2")
    assert calls == [(["category_cd"], "week_start_dt", "units", 2, ["category_cd", "units", "week_start_dt"])]
    row = [r for r in rows_as_dicts(captured[Tables.MART_PROMO_EFFECTIVENESS]) if r["promo_id"] == "PRM900001"][0]
    assert row["baseline_units"] == pytest.approx(70.0)


def test_history_mode_is_refused(spark, job_config):
    job = pe.PromoEffectivenessJob(spark, job_config, RUN_DATE, params={"mode": "history"})
    with pytest.raises(ConfigError):
        job.settings()


def test_overlaps_and_price_anomalies(spark):
    cells = create_df(spark, [("P1", SKU_A, "S0101"), ("P2", SKU_A, "S0101"), ("P1", SKU_A2, "S0101")],
                      "promo_id STRING, sku_id STRING, store_id STRING")
    overlaps = rows_as_dicts(pe.overlapping_promotions(cells))
    assert overlaps == [{"sku_id": SKU_A, "store_id": "S0101", "promos": 2, "promo_ids": ["P1", "P2"]}]
    daily = create_df(spark, [("P1", "PROMO", True, 5.0, 5.0), ("P1", "PROMO", True, 5.0, 4.0),
                              ("P1", "PRE", True, 5.0, 5.0), ("P1", "PROMO", True, 5.0, None)],
                      "promo_id STRING, period STRING, is_on_promo BOOLEAN, regular_price DOUBLE, "
                      "effective_price DOUBLE")
    assert pe.bridge_price_anomalies(daily).count() == 2
