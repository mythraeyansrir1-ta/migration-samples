"""Tests for store_analytics.common.business_rules.

These rules are duplicated in HiveQL; the expected values below are the ones Finance and
the data science team signed off, so a failing test here usually means the SQL duplicate
has to change too.
"""
import datetime
import os
import subprocess
import sys
from collections import OrderedDict
from decimal import Decimal

import pytest

from store_analytics.common import business_rules as br

D = Decimal


# ---------------------------------------------------------------------------------------
# numeric helpers
# ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("value, expected", [
    (None, None),
    (D("1.005"), D("1.01")),
    (2.675, D("2.68")),          # binary float would round down to 2.67
    (1.115, D("1.12")),
    ("10", D("10.00")),
    ("1,234.565", D("1234.57")),
    (-0.005, D("-0.01")),         # half-up rounds away from zero
    (-2.675, D("-2.68")),
    (0, D("0.00")),
    (7, D("7.00")),
    (float("nan"), None),
    (float("inf"), None),
    ("", None),
])
def test_round_money(value, expected):
    assert br.round_money(value) == expected


def test_round_money_returns_cents_exponent():
    assert br.round_money(3).as_tuple().exponent == -2


def test_to_decimal_rejects_garbage():
    with pytest.raises(ValueError):
        br.to_decimal("12.3.4")


def test_to_decimal_bool_and_decimal_nan():
    assert br.to_decimal(True) == D(1)
    assert br.to_decimal(D("NaN")) is None


@pytest.mark.parametrize("value, expected", [
    (31.25, D("31.2500")),
    (D("12.34565"), D("12.3457")),
    (None, None),
])
def test_round_pct(value, expected):
    assert br.round_pct(value) == expected


def test_ratio_pct():
    assert br.ratio_pct(1, 3) == D("33.3333")
    assert br.ratio_pct(2, 3) == D("66.6667")
    assert br.ratio_pct(5, 0) is None
    assert br.ratio_pct(None, 4) is None


@pytest.mark.parametrize("current, prior, expected", [
    (110, 100, D("10.0000")),
    (90, 100, D("-10.0000")),
    (50, -100, D("150.0000")),
    (100, 0, None),
    (None, 100, None),
    (100, None, None),
])
def test_pct_change(current, prior, expected):
    assert br.pct_change(current, prior) == expected


def test_convert_amount():
    assert br.convert_amount(D("100.00"), D("0.74125000")) == D("74.13")
    assert br.convert_amount(None, D("0.74")) is None
    assert br.convert_amount(10, None) is None


# ---------------------------------------------------------------------------------------
# tax
# ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("amount, tax_code, region, expected", [
    (D("100.00"), "STD", "R01", D("6.50")),
    (D("100.00"), "STD", "R03", D("8.25")),
    (D("100.00"), None, "R02", D("7.00")),
    (D("100.00"), "STD", "CA", D("13.00")),
    (D("100.00"), "STD", "ONL", D("7.25")),     # no region rate -> default
    (D("100.00"), "STD", None, D("7.25")),
    (D("100.00"), "FOOD", "R03", D("0.00")),
    (D("100.00"), "rx", "R03", D("0.00")),
    (D("100.00"), "EXEMPT", "R01", D("0.00")),
    (D("-19.99"), "STD", "R01", D("-1.30")),
    (D("0.07"), "STD", "R01", D("0.00")),
    (D("0.08"), "STD", "R01", D("0.01")),
])
def test_compute_tax_default_rates(amount, tax_code, region, expected):
    assert br.compute_tax(amount, tax_code, region) == expected


def test_compute_tax_with_configured_float_rates():
    rates = {"default": 0.05, "R01": 0.065, "FOOD": 0.02}
    assert br.compute_tax(D("10.00"), "STD", "R01", rates) == D("0.65")
    assert br.compute_tax(D("10.00"), "FOOD", "R01", rates) == D("0.20")
    assert br.compute_tax(D("10.00"), "STD", "R09", rates) == D("0.50")
    # exempt code missing from the configured table is still exempt
    assert br.compute_tax(D("10.00"), "RX", "R01", rates) == D("0.00")


def test_compute_tax_none_amount():
    assert br.compute_tax(None, "STD", "R01") is None


def test_tax_rate_lookup_is_case_insensitive():
    assert br.tax_rate_for("std", "r04") == D("0.0600")


# ---------------------------------------------------------------------------------------
# discount allocation
# ---------------------------------------------------------------------------------------
def test_allocate_discount_pro_rata_exact():
    assert br.allocate_discount([D("60.00"), D("40.00")], D("10.00")) == [D("6.00"), D("4.00")]


def test_allocate_discount_remainder_goes_to_largest_line():
    shares = br.allocate_discount([D("10.00"), D("10.00"), D("10.00")], D("10.00"))
    assert shares == [D("3.34"), D("3.33"), D("3.33")]
    assert sum(shares) == D("10.00")


def test_allocate_discount_remainder_to_largest_not_first():
    shares = br.allocate_discount([D("1.00"), D("2.00"), D("2.00")], D("1.00"))
    assert shares == [D("0.20"), D("0.40"), D("0.40")]
    shares = br.allocate_discount([D("3.00"), D("5.00"), D("1.00")], D("1.00"))
    assert sum(shares) == D("1.00")
    assert shares[1] == max(shares)


def test_allocate_discount_skips_non_positive_lines():
    shares = br.allocate_discount([D("20.00"), D("-5.00"), D("0.00"), D("30.00")], D("5.00"))
    assert shares == [D("2.00"), D("0.00"), D("0.00"), D("3.00")]


def test_allocate_discount_even_split_without_positive_lines():
    shares = br.allocate_discount([D("0.00"), D("0.00"), D("0.00")], D("1.00"))
    assert shares == [D("0.34"), D("0.33"), D("0.33")]


@pytest.mark.parametrize("discount", [None, 0, D("0.00")])
def test_allocate_discount_without_discount(discount):
    assert br.allocate_discount([D("5.00"), D("7.50")], discount) == [D("0.00"), D("0.00")]


def test_allocate_discount_empty_and_float_inputs():
    assert br.allocate_discount([], D("5.00")) == []
    shares = br.allocate_discount([19.99, 5.01, None], 2.5)
    assert sum(shares) == D("2.50")
    assert shares[2] == D("0.00")


def test_allocate_discount_many_lines_always_balances():
    lines = [D("0.99")] * 7 + [D("12.49"), D("3.33")]
    shares = br.allocate_discount(lines, D("4.44"))
    assert sum(shares) == D("4.44")
    assert all(s >= 0 for s in shares)


# ---------------------------------------------------------------------------------------
# margin
# ---------------------------------------------------------------------------------------
def test_margin_and_margin_pct():
    assert br.margin(D("100.00"), D("68.755")) == D("31.25")
    assert br.margin_pct(D("100.00"), D("68.75")) == D("31.2500")
    assert br.margin_pct(D("200"), D("250")) == D("-25.0000")
    assert br.margin_pct(D("-50.00"), D("-30.00")) == D("40.0000")


def test_margin_handles_missing_and_zero():
    assert br.margin(None, 5) is None
    assert br.margin(5, None) is None
    assert br.margin_pct(0, 10) is None
    assert br.margin_pct(None, 10) is None


# ---------------------------------------------------------------------------------------
# codes and ranks
# ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("source, channel", [
    ("POS_STORELINE", "STORE"),
    ("ECOM_WEBSTORE", "WEB"),
    ("ecom_app", "APP"),
    (" ECOM_APP ", "APP"),
    ("LEGACY_KIOSK", None),
    (None, None),
    ("", None),
])
def test_channel_from_source(source, channel):
    assert br.channel_from_source(source) == channel


@pytest.mark.parametrize("tier, rank", [
    ("BASIC", 1), ("SILVER", 2), ("GOLD", 3), ("PLATINUM", 4), ("platinum", 4), ("DIAMOND", 0), (None, 0),
])
def test_loyalty_tier_rank(tier, rank):
    assert br.loyalty_tier_rank(tier) == rank


@pytest.mark.parametrize("amount, tier, multiplier, points", [
    (D("10.99"), "BASIC", 1, 10),
    (D("10.99"), "SILVER", 1, 12),
    (D("100.00"), "GOLD", 1, 150),
    (D("100.00"), "PLATINUM", 2, 400),
    (D("0.99"), "PLATINUM", 1, 0),
    (D("-25.00"), "GOLD", 1, 0),
    (None, "GOLD", 1, 0),
    (D("10.00"), None, 1, 10),
])
def test_loyalty_points_earned(amount, tier, multiplier, points):
    assert br.loyalty_points_earned(amount, tier, multiplier) == points


@pytest.mark.parametrize("reason, group", [
    ("DAMAGED", "QUALITY"),
    ("DEFECTIVE", "QUALITY"),
    ("NOT_AS_DESCRIBED", "QUALITY"),
    ("WRONG_SIZE", "FIT"),
    ("WRONG_ITEM", "FULFILLMENT"),
    ("LATE_DELIVERY", "FULFILLMENT"),
    ("changed_mind", "PREFERENCE"),
    ("NO_RECEIPT", "POLICY"),
    ("OTHER", "OTHER"),
    ("SOMETHING_NEW", "OTHER"),
    (None, "OTHER"),
])
def test_return_reason_group(reason, group):
    assert br.return_reason_group(reason) == group


# ---------------------------------------------------------------------------------------
# comparable stores (4-5-4 calendar; FY2023 = 2023-01-29 .. 2024-02-03)
# ---------------------------------------------------------------------------------------
def test_store_open_on_fiscal_year_start_is_comparable_after_13_periods():
    # FY2023 P1 starts 2023-01-29; 12 periods end 2024-02-03, P1 of FY2024 ends 2024-03-02
    assert br.is_comparable_store(datetime.date(2023, 1, 29), datetime.date(2024, 3, 2)) is True
    assert br.is_comparable_store(datetime.date(2023, 1, 29), datetime.date(2024, 3, 1)) is False


def test_partial_opening_period_does_not_count():
    # opened mid-P1 FY2023 -> counting starts at P2 (2023-02-26)
    assert br.is_comparable_store(datetime.date(2023, 2, 1), datetime.date(2024, 3, 2)) is False
    assert br.is_comparable_store(datetime.date(2023, 2, 1), datetime.date(2024, 4, 6)) is True


def test_comparable_store_edge_cases():
    run_date = datetime.date(2024, 1, 15)
    assert br.is_comparable_store(None, run_date) is False
    assert br.is_comparable_store(datetime.date(2024, 2, 1), run_date) is False
    assert br.is_comparable_store("2019-03-10", "2024-01-15") is True
    assert br.is_comparable_store("20231001", "20240115") is False
    assert br.is_comparable_store(datetime.datetime(2023, 12, 31, 8, 0), run_date, min_periods=0) is True
    # P12 of FY2023 (2023-12-31 .. 2024-02-03) is complete on 2024-02-03 only
    assert br.is_comparable_store(datetime.date(2023, 12, 31), datetime.date(2024, 2, 3), min_periods=1) is True
    assert br.is_comparable_store(datetime.date(2023, 12, 31), datetime.date(2024, 2, 2), min_periods=1) is False


# ---------------------------------------------------------------------------------------
# RFM
# ---------------------------------------------------------------------------------------
FREQ_CUTS = [1, 2, 4, 8]
RECENCY_CUTS = [7, 30, 90, 180]


@pytest.mark.parametrize("value, score", [
    (0, 1), (1, 1), (2, 2), (3, 3), (4, 3), (5, 4), (8, 4), (9, 5), (100, 5), (None, 1),
])
def test_rfm_score_higher_is_better(value, score):
    assert br.rfm_score(value, FREQ_CUTS) == score


@pytest.mark.parametrize("days, score", [
    (0, 5), (7, 5), (8, 4), (30, 4), (31, 3), (90, 3), (120, 2), (180, 2), (181, 1), (None, 1),
])
def test_rfm_score_recency_lower_is_better(days, score):
    assert br.rfm_score(days, RECENCY_CUTS, higher_is_better=False) == score


def test_rfm_score_validates_thresholds():
    with pytest.raises(ValueError):
        br.rfm_score(3, [1, 2, 3])
    with pytest.raises(ValueError):
        br.rfm_score(3, [5, 2, 3, 4])
    assert br.rfm_score(D("12.50"), [D("1"), D("5"), D("10"), D("20")]) == 4


@pytest.mark.parametrize("r, f, m, segment", [
    (5, 5, 5, "CHAMPIONS"),
    (5, 4, 4, "CHAMPIONS"),
    (4, 5, 5, "CHAMPIONS"),
    (4, 4, 4, "LOYAL"),
    (3, 5, 4, "LOYAL"),
    (5, 3, 2, "POTENTIAL_LOYALIST"),
    (4, 2, 2, "POTENTIAL_LOYALIST"),
    (5, 1, 1, "NEW"),
    (5, 1, 2, "POTENTIAL_LOYALIST"),   # fm = round_half_up(1.5) = 2
    (4, 1, 1, "PROMISING"),
    (3, 3, 3, "NEED_ATTENTION"),
    (3, 1, 1, "NEED_ATTENTION"),
    (2, 5, 5, "AT_RISK"),
    (1, 3, 3, "AT_RISK"),
    (2, 2, 2, "HIBERNATING"),
    (2, 1, 2, "HIBERNATING"),
    (1, 1, 1, "LOST"),
    (1, 2, 2, "LOST"),
    (None, None, None, "LOST"),
])
def test_rfm_segment(r, f, m, segment):
    assert br.rfm_segment(r, f, m) == segment


def test_rfm_segment_covers_whole_grid():
    segments = set()
    for r in range(1, 6):
        for f in range(1, 6):
            for m in range(1, 6):
                segments.add(br.rfm_segment(r, f, m))
    assert segments == {"CHAMPIONS", "LOYAL", "POTENTIAL_LOYALIST", "NEW", "PROMISING", "NEED_ATTENTION",
                        "AT_RISK", "HIBERNATING", "LOST"}


@pytest.mark.parametrize("bad", [(0, 3, 3), (3, 6, 3), (3, 3, -1)])
def test_rfm_segment_rejects_out_of_range(bad):
    with pytest.raises(ValueError):
        br.rfm_segment(*bad)


# ---------------------------------------------------------------------------------------
# scoring bands
# ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("score, band", [
    (0.0, "LOW"), (0.349, "LOW"), (0.35, "MEDIUM"), (0.599, "MEDIUM"), (0.6, "HIGH"), (0.8, "CRITICAL"),
    (0.97, "CRITICAL"), (1.2, "CRITICAL"), (-0.1, "LOW"), (None, None), (float("nan"), None),
])
def test_churn_risk_band_defaults(score, band):
    assert br.churn_risk_band(score) == band


def test_churn_risk_band_custom_bands_any_order():
    bands = OrderedDict([("HIGH", 0.5), ("LOW", 0.0), ("CRITICAL", 0.9)])
    assert br.churn_risk_band(0.55, bands) == "HIGH"
    assert br.churn_risk_band(0.95, bands) == "CRITICAL"
    assert br.churn_risk_band(D("0.2"), bands) == "LOW"
    with pytest.raises(ValueError):
        br.churn_risk_band(0.5, {})


@pytest.mark.parametrize("coef, r2, band", [
    (-0.5, 0.6, "INELASTIC"),
    (-0.79, None, "INELASTIC"),
    (0.1, 0.5, "INELASTIC"),          # small positive within the noise tolerance
    (-0.8, 0.4, "UNIT_ELASTIC"),
    (-1.2, 0.4, "UNIT_ELASTIC"),
    (-1.21, 0.4, "ELASTIC"),
    (-3.0, 0.4, "ELASTIC"),
    (-3.5, 0.4, "HIGHLY_ELASTIC"),
    (-12.0, 0.9, "INVALID"),
    (0.6, 0.9, "INVALID"),
    (-1.5, 0.05, "INVALID"),
    (None, 0.9, "INVALID"),
    (float("nan"), 0.9, "INVALID"),
])
def test_elasticity_band(coef, r2, band):
    assert br.elasticity_band(coef, r2) == band


# ---------------------------------------------------------------------------------------
# inventory
# ---------------------------------------------------------------------------------------
def test_days_of_supply():
    assert br.days_of_supply(100, D("12.5")) == D("8.00")
    assert br.days_of_supply(10, 3) == D("3.33")
    assert br.days_of_supply(-4, 2) == D("0.00")
    assert br.days_of_supply(50, 0) is None
    assert br.days_of_supply(None, 2) is None
    assert br.days_of_supply(10 ** 6, D("0.01")) == D("999.99")


@pytest.mark.parametrize("dos, lead, band", [
    (0, 7, "CRITICAL"),
    (-1, 7, "CRITICAL"),
    (3, 7, "CRITICAL"),
    (3.5, 7, "HIGH"),
    (6.9, 7, "HIGH"),
    (7, 7, "MEDIUM"),
    (13.9, 7, "MEDIUM"),
    (14, 7, "LOW"),
    (None, 7, "LOW"),
    (5, None, "HIGH"),     # default lead time 7 days
    (5, 0, "HIGH"),
    (D("20.00"), 14, "MEDIUM"),
])
def test_stockout_risk_band(dos, lead, band):
    assert br.stockout_risk_band(dos, lead) == band


@pytest.mark.parametrize("share, cls", [
    (0.10, "A"), (0.80, "A"), (0.8001, "B"), (0.95, "B"), (0.951, "C"), (1.0, "C"), (None, "C"),
])
def test_abc_class(share, cls):
    assert br.abc_class(share) == cls


@pytest.mark.parametrize("cv, cls", [
    (0.0, "X"), (0.5, "X"), (0.51, "Y"), (1.0, "Y"), (1.01, "Z"), (None, "Z"), (float("nan"), "Z"),
])
def test_xyz_class(cv, cls):
    assert br.xyz_class(cv) == cls


# ---------------------------------------------------------------------------------------
# KPI, promotions, suppliers
# ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("value, target, higher, band", [
    (31.5, 31.0, True, "GREEN"),
    (31.0, 31.0, True, "GREEN"),
    (29.5, 31.0, True, "AMBER"),     # within 5 % of target (>= 29.45)
    (29.4, 31.0, True, "RED"),
    (3.9, 4.0, False, "GREEN"),      # stock-out rate: lower is better
    (4.15, 4.0, False, "AMBER"),
    (4.3, 4.0, False, "RED"),
    (0.03, 0.0, True, "GREEN"),
    (-0.03, 0.0, True, "AMBER"),     # absolute tolerance when the target is 0
    (-0.06, 0.0, True, "RED"),
    (None, 31.0, True, None),
    (30.0, None, True, None),
])
def test_rag_status(value, target, higher, band):
    assert br.rag_status(value, target, higher_is_better=higher) == band


def test_rag_status_custom_tolerance():
    assert br.rag_status(90, 100, amber_tolerance=0.10) == "AMBER"
    assert br.rag_status(89, 100, amber_tolerance=0.10) == "RED"


@pytest.mark.parametrize("roi, uplift, band", [
    (2.5, 30.0, "HIGHLY_EFFECTIVE"),
    (2.0, 25.0, "HIGHLY_EFFECTIVE"),
    (2.5, 20.0, "EFFECTIVE"),
    (1.25, 10.0, "EFFECTIVE"),
    (1.24, 40.0, "MARGINAL"),
    (1.0, 2.0, "MARGINAL"),
    (0.4, 6.0, "MARGINAL"),
    (0.4, 4.9, "INEFFECTIVE"),
    (-0.5, -3.0, "INEFFECTIVE"),
    (None, 10.0, "INSUFFICIENT_DATA"),
    (1.5, None, "INSUFFICIENT_DATA"),
])
def test_effectiveness_band(roi, uplift, band):
    assert br.effectiveness_band(roi, uplift) == band


@pytest.mark.parametrize("rating, band", [
    (D("5.00"), "PREFERRED"),
    (D("4.50"), "PREFERRED"),
    (D("4.49"), "APPROVED"),
    ("3.50", "APPROVED"),
    (3.2, "WATCHLIST"),
    (D("2.50"), "WATCHLIST"),
    (D("2.49"), "PROBATION"),
    (0, "PROBATION"),
    (None, "UNRATED"),
])
def test_rating_band(rating, band):
    assert br.rating_band(rating) == band


def test_module_imports_without_pyspark():
    """The rules run in Oozie shell actions where pyspark is not on the path."""
    src_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "src"))
    code = "import sys; import store_analytics.common.business_rules; print('pyspark' in sys.modules)"
    env = dict(os.environ, PYTHONPATH=src_dir, PYTHONDONTWRITEBYTECODE="1")
    output = subprocess.check_output([sys.executable, "-c", code], env=env)
    assert output.decode("utf-8").strip() == "False"
