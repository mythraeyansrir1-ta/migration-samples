import datetime
import pytest
pytest.importorskip("pyspark")
from synthmart.iq_pipelines import iq_utils as iu
from synthmart.iq_pipelines.schema_constants import AUD_ROW_COUNTS
import os
import time
from synthmart.iq_pipelines.iq_utils import log_load, stopwatch


@pytest.fixture
def book(spark):
    rows = [
        ("U1", "C1", "PRI", 1000.0, 10.0),
        ("U1", "C2", "PRI", 2000.0, None),
        ("U2", "C1", "TM", 1e19, 5.0),
        ("U2", "C1", "TM", 50.0, 5.0),
    ]
    return spark.createDataFrame(rows, ["a_user_id", "cust_id", "rm_role_cd", "book_bal", "book_rev"])


def test_rename_rm(book):
    out = iu.rename_rm(book)
    assert "CBM" in out.columns and "a_user_id" not in out.columns
    # second call is a no-op
    assert iu.rename_rm(out).columns == out.columns


def test_schema_check(book):
    iu.schema_check(book, ["cust_id", "book_bal"], "IQ_RMBook")
    with pytest.raises(AssertionError, match="CBM"):
        iu.schema_check(book, ["CBM"], "IQ_RMBook")


def test_select_iq_cols(book):
    assert iu.select_iq_cols(book, ["cust_id", "rm_role_cd"]).columns == ["cust_id", "rm_role_cd"]


def test_duplicate_key_check(book):
    df = iu.rename_rm(book)
    assert iu.duplicate_key_check(df, "IQ_RMBook") == 1
    assert iu.duplicate_key_check(df, "IQ_NotKeyed") == 0


def test_null_rate_check(book):
    rates = iu.null_rate_check(book, ["cust_id"], "IQ_RMBook")
    assert rates == {"cust_id": 0.0}
    with pytest.raises(AssertionError, match="null rate"):
        iu.null_rate_check(book, ["book_rev"], "IQ_RMBook", max_rate=0.1)


def test_null_rate_check_empty(book):
    with pytest.raises(AssertionError, match="empty"):
        iu.null_rate_check(book.limit(0), ["cust_id"], "IQ_RMBook")


def test_decimal_overflow_check(book):
    out = iu.decimal_overflow_check(book, {"book_bal": (18, 2), "not_here": (5, 2)}, "IQ_RMBook")
    assert out == {"book_bal": 1}


def test_union_all(book):
    a = book.limit(2)
    b = book.select(*reversed(book.columns))
    assert iu.union_all([a, b]).count() == 6


def test_row_count_vs_audit(spark, fake_spark_cls, book):
    aud = spark.createDataFrame(
        [("IQ_RMBook", "2025-07-25", 4, datetime.datetime(2025, 7, 25, 6)),
         ("IQ_RMBook", "2025-07-25", 40, datetime.datetime(2025, 7, 25, 1))],
        ["table_nm", "business_date", "row_cnt", "check_ts"])
    s = fake_spark_cls(tables={AUD_ROW_COUNTS: aud})
    # newest audit row (4) is used
    assert iu.row_count_vs_audit(s, book, "IQ_RMBook", "2025-07-25") is True
    assert iu.row_count_vs_audit(s, book.limit(1), "IQ_RMBook", "2025-07-25") is False
    # no audit row -> True
    assert iu.row_count_vs_audit(s, book, "IQ_Other", "2025-07-25") is True


# ------------------------------------------------------------
# moved in from test_iq_utils_log.py
def test_log_load_appends(tmp_path):
    d = str(tmp_path / "iq_loads")
    p1 = log_load("IQ_RMBook", 120, 3.25, log_dir=d)
    p2 = log_load("IQ_DepositTrends", 7, 0.5, log_dir=d)
    assert p1 == p2
    lines = open(p1).read().splitlines()
    assert len(lines) == 2
    parts = lines[0].split("\t")
    assert parts[1:] == ["IQ_RMBook", "120", "3.2"] or parts[1:] == ["IQ_RMBook", "120", "3.3"]


def test_log_file_named_by_day(tmp_path):
    p = log_load("IQ_X", 1, 1.0, log_dir=str(tmp_path))
    assert os.path.basename(p) == time.strftime("%Y%m%d") + ".log"


def test_default_dir_is_relative(in_tmp):
    p = log_load("IQ_X", 1, 1.0)
    assert p.startswith("logs")
    assert os.path.exists(os.path.join(str(in_tmp), p))


def test_stopwatch(capsys):
    t0 = time.time() - 2
    t1 = stopwatch("load", t0)
    assert t1 >= t0
    assert "load:" in capsys.readouterr().out


def test_decimal_overflow_all_clean(book, capsys):
    out = iu.decimal_overflow_check(book.where("book_bal < 1e10"), {"book_bal": (18, 2), "book_rev": (18, 2)}, "x")
    assert out == {"book_bal": 0, "book_rev": 0}
    assert "WARNING" not in capsys.readouterr().out


def test_rename_rm_keeps_order(book):
    out = iu.rename_rm(book)
    assert out.columns[0] == "CBM"
    assert out.columns[1:] == book.columns[1:]


def test_schema_check_extra_columns_ok(book):
    # extra columns are allowed, select_iq_cols drops them later
    iu.schema_check(book.withColumn("junk", book["book_bal"]), ["cust_id"], "IQ_RMBook")
