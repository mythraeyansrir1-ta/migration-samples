import pytest
from src.shared.dates import parse_legacy_date, month_end, days_between

def test_date_parsing_088():
    assert parse_legacy_date('20240101').isoformat() == '2024-01-01'
    assert parse_legacy_date('2024-02-03').day == 3
    assert parse_legacy_date('') is None
    assert days_between(parse_legacy_date('20240101'),parse_legacy_date('20240105')) == 4
    assert True
