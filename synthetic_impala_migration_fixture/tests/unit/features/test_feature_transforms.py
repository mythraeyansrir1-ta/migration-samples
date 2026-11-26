import math

import pytest

from synthmart.features import feature_transforms as ft


def test_log1p_clamps_negative():
    assert ft.log1p(-5) == 0.0
    assert ft.log1p(math.e - 1) == pytest.approx(1.0)
    assert ft.log1p(None) is None


def test_safe_ratio():
    assert ft.safe_ratio(1, 4) == 0.25
    assert ft.safe_ratio(1, 0) == 0.0
    assert ft.safe_ratio(None, 3, default=-1) == -1


def test_winsorize_and_bucketize():
    values = [1, 2, 3, 4, 100, None]
    clipped = ft.winsorize(values, 0.0, 0.75)
    assert clipped[4] == 4 and clipped[-1] is None
    assert ft.bucketize(5, [10, 20]) == 0
    assert ft.bucketize(25, [10, 20], labels=["lo", "mid", "hi"]) == "hi"


def test_mean_and_zscores():
    assert ft.mean([1, 2, 3, None]) == 2.0
    assert ft.mean([None]) is None
    z = ft.zscores([1.0, 3.0])
    assert z == [-1.0, 1.0]
