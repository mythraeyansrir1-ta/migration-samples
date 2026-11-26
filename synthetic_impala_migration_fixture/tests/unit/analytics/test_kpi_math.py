import pytest

from synthmart.analytics import kpi_math as k


def test_safe_divide_handles_zero_and_none():
    assert k.safe_divide(1, 0) is None
    assert k.safe_divide(None, 5, default=0.0) == 0.0
    assert k.safe_divide(3, 4) == 0.75


def test_growth_rate():
    assert k.growth_rate(110, 100) == pytest.approx(0.10)
    assert k.growth_rate(90, -100) == pytest.approx(1.9)
    assert k.growth_rate(5, 0) is None


def test_total_skips_none():
    assert k.total([1, None, 2.5]) == 3.5
    assert k.total([]) == 0


def test_weighted_average():
    assert k.weighted_average([10, 20], [1, 3]) == pytest.approx(17.5)
    assert k.weighted_average([None, 4], [1, 0]) is None


def test_moving_average_and_median():
    assert k.moving_average([1, 2, 3, 4], 2) == [1.0, 1.5, 2.5, 3.5]
    with pytest.raises(ValueError):
        k.moving_average([1], 0)
    assert k.median([5, None, 1, 3]) == 3.0
    assert k.median([4, 1, 3, 2]) == 2.5
    assert k.median([]) is None


def test_compound_growth_and_approval_rate():
    assert k.compound_monthly_growth(100, 121, 2) == pytest.approx(0.10)
    assert k.compound_monthly_growth(0, 10, 3) is None
    assert k.approval_rate(0, 0) == 0.0
    assert k.approval_rate(3, 4) == 0.75
