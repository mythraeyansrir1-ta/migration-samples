import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import monthly_rollups as mr


@pytest.mark.parametrize(
    "period,expected",
    [
        ("202507", ("2025-07-01", "2025-08-01")),
        ("202512", ("2025-12-01", "2026-01-01")),
        ("202402", ("2024-02-01", "2024-03-01")),
    ],
)
def test_period_bounds(period, expected):
    assert mr.period_bounds(period) == expected


def test_nii_rates_cover_families():
    for fam in ("DDA", "SAV", "CD", "LOAN", "MORT", "CARD"):
        assert 0 < mr.NII_RATES[fam] < 1


def test_txn_type_lists_do_not_overlap():
    assert not set(mr.DEBIT_TYPES) & set(mr.CREDIT_TYPES)


def test_rollup_names_match_catalog():
    from lakeio.get_schema import load_catalog
    cat = load_catalog()
    for name in mr.ROLLUPS:
        assert (mr.CORE + ".CORE_" + name).upper() in cat


def test_check_against_catalog(spark):
    from lakeio.get_schema import get_schema
    schema = get_schema(mr.CORE + ".core_txn_monthly")
    good = spark.createDataFrame([], schema)
    bad = good.drop("debit_cnt").withColumnRenamed("credit_cnt", "cr_cnt")
    problems = mr.check_against_catalog({"txn_monthly": good}, "202507")
    assert problems == []
    problems = mr.check_against_catalog({"txn_monthly": bad}, "202507")
    name, extra, missing = problems[0]
    assert name == "txn_monthly"
    assert extra == ["cr_cnt"]
    assert sorted(missing) == ["credit_cnt", "debit_cnt"]


def test_channel_mix_shares(spark):
    tm = spark.createDataFrame(
        [("C1", "MOB", 30), ("C2", "MOB", 10), ("C1", "BR", 60)], ["cust_id", "channel_cd", "txn_cnt"])
    mix = mr.channel_mix({"txn_monthly": tm}, "202507")
    shares = {r["channel_cd"]: r["share"] for r in mix.take(10)}
    assert shares == {"BR": 0.6, "MOB": 0.4}


def test_fee_types_are_debits_or_fees():
    assert "FEE" in mr.FEE_TXN_TYPES
    assert not set(mr.FEE_TXN_TYPES) & set(mr.CREDIT_TYPES)


def test_default_period():
    assert mr.DEFAULT_PERIOD == "202507"
    assert mr.N_PERIODS >= 1


def test_holdings_per_customer_prints(spark, capsys):
    ph = spark.createDataFrame([("C1", "DDA", 1), ("C1", "SAV", 1), ("C2", "DDA", 1)],
                               ["cust_id", "product_family", "holding_flag"])
    mr.holdings_per_customer({"product_holdings": ph})
    out = capsys.readouterr().out
    assert "avg_families" in out and "1.5" in out


def test_channel_mix_empty_total(spark):
    tm = spark.createDataFrame([("C1", "MOB", 0)], ["cust_id", "channel_cd", "txn_cnt"])
    # total of 0 falls back to 1 so the share is 0, not a division error
    mix = mr.channel_mix({"txn_monthly": tm}, "202507")
    assert mix.first()["share"] == 0.0
