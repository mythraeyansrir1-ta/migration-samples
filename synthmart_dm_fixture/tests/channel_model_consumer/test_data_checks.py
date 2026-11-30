import pytest

pytest.importorskip("pyspark")

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

from synthmart.channel_model_consumer import data_checks as dc

SCHEMA = StructType([
    StructField("cust_id", StringType()),
    StructField("mobile_sessions", IntegerType()),
    StructField("pref_channel", StringType()),
])


@pytest.fixture
def ftr(spark):
    return spark.createDataFrame([("C1", 3, "MOB"), ("C2", -1, "WEB"), ("C3", 0, "UNK")], SCHEMA)


def test_check_not_empty(ftr):
    dc.check_not_empty(ftr, "ftr")
    with pytest.raises(AssertionError):
        dc.check_not_empty(ftr.limit(0), "ftr")


def test_check_required(ftr):
    dc.check_required(ftr, ["cust_id"])
    with pytest.raises(ValueError, match="web_sessions"):
        dc.check_required(ftr, ["cust_id", "web_sessions"])


def test_check_no_negatives(ftr):
    assert dc.check_no_negatives(ftr, ["mobile_sessions", "pref_channel", "missing"]) == {"mobile_sessions": 1}


def test_check_labels(ftr):
    rows = dc.check_labels(ftr)
    assert rows == {"MOB": 1, "WEB": 1, "UNK": 1}


def test_check_labels_bad_label(spark):
    df = spark.createDataFrame([("C1", 1, "PIGEON")], SCHEMA)
    with pytest.raises(ValueError):
        dc.check_labels(df)


def test_check_labels_warns_on_unk(spark, capsys):
    df = spark.createDataFrame([("C1", 1, "UNK"), ("C2", 1, "UNK"), ("C3", 1, "MOB")], SCHEMA)
    dc.check_labels(df, max_unk_share=0.5)
    assert "WARNING UNK share" in capsys.readouterr().out


def test_run_checks_without_spark(ftr):
    # spark=None skips the period row count check (needs the hive table)
    dc.run_checks(ftr)


def test_check_period_rows(spark, fake_spark_cls):
    counts = spark.createDataFrame([("202507", 120), ("202506", 100)], "period string, n bigint")

    class _S(fake_spark_cls):
        def sql(self, stmt):
            self.statements.append(stmt)
            return counts

    s = _S()
    by_p = dc.check_period_rows(s, "202507")
    assert by_p == {"202507": 120, "202506": 100}
    assert "'202507'" in s.statements[0]


def test_check_period_rows_single_period(spark, fake_spark_cls, capsys):
    counts = spark.createDataFrame([("202507", 120)], "period string, n bigint")

    class _S(fake_spark_cls):
        def sql(self, stmt):
            return counts

    assert dc.check_period_rows(_S(), "202507") == {"202507": 120}
    assert "WARNING" not in capsys.readouterr().out


def test_check_period_rows_big_move(spark, fake_spark_cls, capsys):
    counts = spark.createDataFrame([("202507", 300), ("202506", 100)], "period string, n bigint")

    class _S(fake_spark_cls):
        def sql(self, stmt):
            return counts

    dc.check_period_rows(_S(), "202507", tolerance=0.2)
    assert "WARNING row count moved more than 20%" in capsys.readouterr().out
