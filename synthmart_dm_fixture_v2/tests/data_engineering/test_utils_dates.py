import pytest
pytest.importorskip("pyspark")
from synthmart.data_engineering.utils import date_minus_days, period_from_date, DEFAULT_DATE_FMT
from synthmart.data_engineering.utils import month_end_list
from synthmart.data_engineering.utils import timed


def test_date_minus_days():
    assert date_minus_days("2025-07-27", 1) == "2025-07-26"
    assert date_minus_days("2025-07-27", 27) == "2025-06-30"


def test_date_minus_days_year_boundary():
    assert date_minus_days("2025-01-02", 3) == "2024-12-30"


def test_date_minus_negative_goes_forward():
    assert date_minus_days("2025-07-27", -5) == "2025-08-01"


def test_date_minus_custom_format():
    assert date_minus_days("20250727", 7, fmt="%Y%m%d") == "20250720"


def test_period_from_date():
    assert period_from_date("2025-07-27") == "202507"
    assert period_from_date("2024-12-01") == "202412"


def test_default_fmt():
    assert DEFAULT_DATE_FMT == "%Y-%m-%d"


# Old date list from the backfill (kept for when we re-test the Feb partitions)
# BAD_DATES = ["2025-02-03", "2025-02-04", "2025-02-05"]
# def test_bad_dates_are_business_days():
#     for d in BAD_DATES:
#         assert is_business_day(d)


# ------------------------------------------------------------
# moved in from test_month_end_list.py
def test_six_months_back():
    assert month_end_list("202507", 6) == ["202507", "202506", "202505", "202504", "202503", "202502"]


def test_crosses_year():
    assert month_end_list("202502", 4) == ["202502", "202501", "202412", "202411"]


def test_zero():
    assert month_end_list("202507", 0) == []


def test_thirteen_months_has_same_month_last_year():
    out = month_end_list("202507", 13)
    assert out[-1] == "202407"
    assert len(set(out)) == 13


def test_month_end_list_test():  # copy of test_six_months_back, renamed when the function moved
    out = month_end_list("202412", 2)
    print(out)
    assert out == ["202412", "202411"]


# ------------------------------------------------------------
# moved in from test_timed.py
@timed
def _add(a, b=1):
    return a + b


def test_timed_returns_value(capsys):
    assert _add(2, b=3) == 5
    assert "_add took" in capsys.readouterr().out


def test_timed_propagates_errors():
    @timed
    def bad():
        raise RuntimeError("x")

    with pytest.raises(RuntimeError):
        bad()


def test_timed_wrapper_name():
    # functools.wraps is not used, so the wrapper name leaks (known, harmless)
    assert _add.__name__ == "wrapper"
