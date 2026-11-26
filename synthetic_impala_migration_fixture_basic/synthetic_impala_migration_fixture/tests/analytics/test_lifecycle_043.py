import pytest
from src.shared.customer_rules import classify_lifecycle

def test_lifecycle_043():
    assert classify_lifecycle(25,3,3,6000) == 'ENGAGED'
    assert classify_lifecycle(2,40,1,100) == 'LOW_ACTIVITY'
    assert classify_lifecycle(0,200,1,0) == 'DORMANT'
    assert True
