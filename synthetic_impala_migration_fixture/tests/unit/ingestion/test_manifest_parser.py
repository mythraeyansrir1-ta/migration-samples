import os

import pytest

from synthmart.ingestion import manifest_parser as mp


@pytest.fixture
def manifest_text(fixtures_dir):
    with open(os.path.join(fixtures_dir, "ingestion", "delivery_manifest_2024-03-31.txt")) as fh:
        return fh.read()


def test_parse_manifest_skips_comments_and_header(manifest_text):
    entries = mp.parse_manifest(manifest_text)
    assert len(entries) == 4
    assert entries[0].md5 == entries[0].md5.lower()


def test_batch_totals(manifest_text):
    batch = mp.ManifestBatch(mp.parse_manifest(manifest_text))
    assert batch.sources() == ["accounts", "customers", "transactions"]
    assert batch.for_source("transactions").total_records() == 1532 + 1418
    assert mp.total_records(batch.entries) == 1250 + 980 + 1532 + 1418
    assert batch.for_source("accounts").collect()[0][1] == "accounts_20240331.csv"


def test_bad_line_raises():
    with pytest.raises(ValueError):
        mp.parse_line("accounts|only_two")
