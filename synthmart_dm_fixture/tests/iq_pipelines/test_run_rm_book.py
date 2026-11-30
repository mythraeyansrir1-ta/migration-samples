import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_rm_book as rb


@pytest.fixture
def extract(spark):
    rows = [
        ("U1", "C*****345", "PRI", 1500.0, 12.0),
        ("U1", "C00000777", "TM", 200.0, 1.0),
        ("U2", "C*****999", "PRI", 0.0, 0.0),
    ]
    return spark.createDataFrame(rows, ["CBM", "cust_id", "rm_role_cd", "book_bal", "book_rev"])


def test_unmasked_ids_dev(extract, capsys):
    assert rb.unmasked_ids_check(extract, "dev") == 1
    assert "unmasked customer ids" in capsys.readouterr().out


def test_unmasked_ids_prod_skipped(extract):
    assert rb.unmasked_ids_check(extract, "prod") == 0


def test_book_threshold_check_needs_rows(extract):
    # MIN_ROWS for IQ_RMBook is 500, three rows is not enough
    with pytest.raises(AssertionError, match="only has 3 rows"):
        rb.book_threshold_check(extract, "IQ_RMBook")


def test_book_threshold_check_small_table(extract):
    # unknown table -> floor of 1, PRI balance 1500 > 0
    rb.book_threshold_check(extract, "IQ_Whatever")


def test_book_threshold_no_pri_balance(extract):
    with pytest.raises(AssertionError, match="no PRI balance"):
        rb.book_threshold_check(extract.where("rm_role_cd = 'TM'"), "IQ_Whatever")


def test_top_n_print():
    assert rb.TOP_N_PRINT == 10
