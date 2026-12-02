import pytest

pytest.importorskip("pyspark")
pytest.importorskip("pandas")

from synthmart.insights import revenue_attribution as ra


@pytest.fixture
def rev(spark):
    rows = [
        ("C1", "DDA", 100.0),
        ("C1", "CARD", 100.0),
        ("C2", "LOAN", -20.0),
        ("C3", "SAV", 50.0),
        ("C3", "MORT", -10.0),
    ]
    return spark.createDataFrame(rows, ["cust_id", "product_family", "rev_amt"])


@pytest.fixture
def ftp(spark):
    return spark.createDataFrame(ra.FTP_FALLBACK, ra.FTP_SCHEMA)


def test_attribute_shares(rev, ftp):
    pdf = ra.attribute(rev, ftp).toPandas()
    c1 = pdf[pdf.cust_id == "C1"].set_index("product_family")
    # DDA 105 vs CARD 110 after the ftp factors
    assert c1.loc["DDA", "rev_amt"] == pytest.approx(105.0)
    assert c1.loc["CARD", "attribution_pct"] == pytest.approx(110 / 215.0, rel=1e-6)
    c3 = pdf[pdf.cust_id == "C3"].set_index("product_family")
    assert c3.loc["MORT", "attribution_pct"] == 0.0
    assert c3.loc["SAV", "attribution_pct"] == pytest.approx(1.0)


def test_pct_sums(rev, ftp):
    out = ra.attribute(rev, ftp)
    assert ra.check_pct_sums(out) == 0


def test_zero_customers(rev, ftp):
    assert ra.zero_customers(ra.attribute(rev, ftp)) == 1


def test_unknown_family_factor_is_one(spark, ftp):
    rev = spark.createDataFrame([("C9", "TM", 40.0)], ["cust_id", "product_family", "rev_amt"])
    r = ra.attribute(rev, ftp).first()
    assert r["rev_amt"] == 40.0
    assert r["attribution_pct"] == 1.0


def test_ftp_schema():
    assert ra.FTP_SCHEMA.fieldNames() == ["product_family", "ftp_factor"]
    assert ra.FTP_TABLE.startswith("LEDGER.")


def test_family_mix_prints(rev, ftp, capsys):
    ra.family_mix(ra.attribute(rev, ftp))
    out = capsys.readouterr().out
    assert "CARD" in out and "share" in out


def test_check_pct_sums_flags_bad(spark):
    df = spark.createDataFrame([("C1", 0.6), ("C1", 0.6), ("C2", 1.0)], ["cust_id", "attribution_pct"])
    assert ra.check_pct_sums(df) == 1


def test_lookback_and_fallback():
    assert ra.LOOKBACK == 3
    fams = [f for f, _ in ra.FTP_FALLBACK]
    assert len(fams) == len(set(fams))
    assert all(0.5 < v < 1.5 for _, v in ra.FTP_FALLBACK)
