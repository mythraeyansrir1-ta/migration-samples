import pytest

pytest.importorskip("pyspark")

from synthmart.ingestion import landing_archiver as job  # noqa: E402


def test_archive_moves():
    moves = dict(job.archive_moves("2024-03-31", sources=("accounts",)))
    assert moves == {"/data/landing/accounts/load_date=2024-03-31":
                     "/data/landing/_archive/accounts/load_date=2024-03-31"}


def test_bureau_is_not_archived():
    assert "bureau" not in job.ARCHIVED_SOURCES
    assert "transactions" in job.ARCHIVED_SOURCES


def test_run_only_builds_commands(monkeypatch):
    monkeypatch.delenv("SYNTH_EXECUTE_SHELL", raising=False)
    n = job.run(None, "2024-03-31", dry_run=False)
    assert n == 2 * len(job.ARCHIVED_SOURCES)
