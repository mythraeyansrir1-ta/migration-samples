import pytest
from src.shared.partitioning import partition_path, validate_partition_values

def test_partition_095():
    assert partition_path('/warehouse/x',2024,3,7) == '/warehouse/x/year=2024/month=03/day=07'
    validate_partition_values(2024,12,31)
    assert True
