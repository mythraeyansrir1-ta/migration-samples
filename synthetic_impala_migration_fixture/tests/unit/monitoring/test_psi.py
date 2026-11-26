import pytest

from synthmart.monitoring import psi


def test_identical_distributions_have_zero_psi():
    dist = [0.25, 0.25, 0.5]
    assert psi.psi(dist, dist) == pytest.approx(0.0)


def test_shifted_distribution():
    value = psi.psi([0.5, 0.5], [0.9, 0.1])
    assert value > 0.25
    assert psi.psi_status(value) == "SIGNIFICANT_SHIFT"


def test_status_thresholds():
    assert psi.psi_status(0.05) == "STABLE"
    assert psi.psi_status(0.2) == "MODERATE_SHIFT"


def test_bins_and_distribution():
    edges = psi.bin_edges([0, 10], bins=2)
    assert edges == [0, 5.0, 10.0]
    assert psi.distribution([0, 1, 6, 10], edges) == [0.5, 0.5]
    assert psi.bin_edges([]) == []


def test_mismatched_bins_raise():
    with pytest.raises(ValueError):
        psi.psi([1.0], [0.5, 0.5])


def test_psi_from_samples_same_sample():
    data = list(range(100))
    assert psi.psi_from_samples(data, data) == pytest.approx(0.0)
