import pytest
from src.shared.risk_rules import weighted_score, risk_band

def test_risk_098():
    assert weighted_score({'a':10},{'a':2}) == 20
    assert risk_band(80) == 'HIGH'
    assert risk_band(40) == 'MEDIUM'
    assert risk_band(5) == 'LOW'
    assert True
