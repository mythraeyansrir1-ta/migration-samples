import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.ingestion import partition_registrar as job  # noqa: E402


def test_statements_use_landing_locations():
    stmts = job.partition_statements("2024-03-31")
    assert len(stmts) == len(job.DATE_PARTITIONED)
    accounts = [s for s in stmts if tn.RAW_ACCOUNTS in s][0]
    assert "PARTITION (load_date='2024-03-31')" in accounts
    assert "LOCATION '/data/landing/accounts/load_date=2024-03-31'" in accounts
    interactions = [s for s in stmts if tn.RAW_INTERACTIONS in s][0]
    assert "event_date='2024-03-31'" in interactions


def test_outputs_are_raw_tables():
    assert all(t.startswith("synth_raw.") for t in job.OUTPUTS)


def test_dry_run_executes_nothing():
    class Boom(object):
        def sql(self, _):
            raise AssertionError("should not run SQL in dry run")
    assert job.run(Boom(), "2024-03-31", dry_run=True) == len(job.DATE_PARTITIONED)
