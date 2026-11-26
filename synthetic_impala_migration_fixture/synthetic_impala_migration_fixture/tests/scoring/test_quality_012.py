import pytest
from src.shared.quality import reject_fraction, quarantine

def test_quality_012():
    assert reject_fraction({'x':2}, [('positive',lambda r:r['x']>0)]) == []
    assert reject_fraction({'x':-1}, [('positive',lambda r:r['x']>0)]) == ['positive']
    assert True
