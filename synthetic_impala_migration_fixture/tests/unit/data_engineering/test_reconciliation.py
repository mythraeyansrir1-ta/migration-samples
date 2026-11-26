import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.data_engineering import reconciliation as job  # noqa: E402


@pytest.mark.parametrize("src,tgt,expected", [(100, 100, "MATCH"), (1000, 997, "WITHIN_TOLERANCE"),
                                              (100, 90, "MISMATCH"), (0, 5, "MISMATCH")])
def test_recon_status(src, tgt, expected):
    assert job.recon_status(src, tgt) == expected


def test_recon_row_matches_audit_table_layout():
    row = job.recon_row(tn.STG_TRANSACTIONS, tn.CORE_FACT_TRANSACTION, "2024-03-31", 10, 8, "2024-03-31")
    assert len(row) == len(column_names(tn.AUDIT_ROW_COUNT_RECONCILIATION))
    assert row[5] == 2


def test_pairs_reference_inputs():
    for src, _, _, tgt, _ in job.RECON_PAIRS:
        assert src in job.INPUTS and tgt in job.INPUTS
