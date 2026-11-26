import pytest
from src.shared.incremental import should_process, next_watermark

def test_incremental_093():
    assert should_process('2024-01-03','2024-01-02')
    assert not should_process('2024-01-01','2024-01-02')
    assert next_watermark('2024-01-01','2024-01-02') == '2024-01-02'
    assert True
