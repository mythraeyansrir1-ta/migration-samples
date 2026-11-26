import pytest
from src.shared.currency import convert_amount

def test_currency_073():
    assert str(convert_amount('12.50','USD',{})) == '12.50'
    assert str(convert_amount('10','EUR',{'EUR':'1.1'})) == '11.00'
    assert convert_amount(None,'USD',{}) is None
    assert True
