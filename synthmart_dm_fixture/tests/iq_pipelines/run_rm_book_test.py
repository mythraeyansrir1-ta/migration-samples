# Copied from test_run_rm_book.py when the portfolio snapshot extract was split out.
# The names still say portfolio_snapshot; the assertions are about the rm book helpers.
import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_rm_book as rb
from synthmart.iq_pipelines import run_portfolio_snapshot as ps


def test_portfolio_snapshot_unmasked(spark):
    df = spark.createDataFrame([("C00012345",), ("C*****345",)], ["cust_id"])
    assert rb.unmasked_ids_check(df, "sit") == 1


def test_portfolio_snapshot_role_mix(spark, capsys):
    df = spark.createDataFrame([("U1", "PRI", 1.0), ("U1", "TM", 2.0), ("U2", "PRI", 3.0)],
                               ["CBM", "rm_role_cd", "book_rev"])
    rb.role_mix(df)
    out = capsys.readouterr().out
    print("eeeee", out[:80])
    assert "PRI" in out


def test_portfolio_snapshot_checking_values(spark):
    df = spark.createDataFrame([("U1",)], ["CBM"])
    ps.checking_dataframe_values(df, "IQ_PortfolioSnapshot")


# def test_portfolio_snapshot_main(spark):
#     ps.main(spark)
