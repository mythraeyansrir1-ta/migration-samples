import pytest

pytest.importorskip("pyspark")

from synthmart.ingestion import file_watcher as job  # noqa: E402


def test_expected_markers():
    markers = job.expected_markers("2024-03-31", sources=("accounts", "transactions"))
    assert markers["accounts"] == "/data/landing/accounts/load_date=2024-03-31/_SUCCESS"
    assert markers["transactions"].endswith("transactions/load_date=2024-03-31/_SUCCESS")


def test_missing_sources_sorted():
    assert job.missing_sources({"b": False, "a": False, "c": True}) == ["a", "b"]


def test_dry_run_returns_missing_count_without_sleeping(monkeypatch):
    monkeypatch.setattr(job, "check_once", lambda spark, run_date: {"accounts": True, "customers": False})
    slept = []
    assert job.run(None, "2024-03-31", dry_run=True, sleep=slept.append) == 1
    assert slept == []


def test_inputs_are_landing_paths():
    assert all(p.startswith("/data/landing/") for p in job.INPUTS)
