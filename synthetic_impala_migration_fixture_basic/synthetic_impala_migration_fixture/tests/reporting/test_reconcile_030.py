import pytest
from src.shared.reconcile import compare_totals

def test_reconcile_030():
    assert compare_totals(10,10,100,100)['count_match']
    assert compare_totals(10,12,100,110)['count_delta'] == 2
    assert True
