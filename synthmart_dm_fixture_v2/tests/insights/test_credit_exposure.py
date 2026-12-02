import pytest
pytest.importorskip("pyspark")
from synthmart.insights import credit_exposure as ce
from synthmart.insights import product_penetration as pp


def test_band_expression_text():
    expr = ce.band_expression()
    assert expr.startswith("CASE WHEN bureau_score >= 740")
    assert expr.endswith("ELSE 'HIGH' END")
    assert "dpd_max < 60" in expr


@pytest.fixture(scope="module")
def exposure_view(spark):
    rows = [
        ("C1", 780, 0.20, 0),
        ("C2", 780, 0.50, 0),     # util too high for LOW -> MED
        ("C3", 700, 0.60, 10),
        ("C4", 700, 0.60, 75),    # dpd -> HIGH
        ("C5", 600, 0.10, 0),
    ]
    spark.createDataFrame(rows, "cust_id string, bureau_score int, util_calc double, dpd_max int") \
        .createOrReplaceTempView("ce_exposure_rows")
    yield "ce_exposure_rows"
    spark.catalog.dropTempView("ce_exposure_rows")


def test_band_expression_in_spark(spark, exposure_view):
    df = spark.sql("SELECT cust_id, bureau_score, util_calc, dpd_max FROM ce_exposure_rows")
    out = df.selectExpr("cust_id", ce.band_expression() + " AS risk_band")
    bands = {r["cust_id"]: r["risk_band"] for r in out.take(10)}
    assert bands == {"C1": "LOW", "C2": "MED", "C3": "MED", "C4": "HIGH", "C5": "HIGH"}


def test_over_limit(spark):
    df = spark.createDataFrame([("C1", 1.2), ("C2", 0.4), ("C3", None)], "cust_id string, utilization_pct double")
    assert ce.over_limit(df) == 1


def test_band_mix_prints(spark, capsys):
    df = spark.createDataFrame([("C1", "LOW", 100.0, 0.1)], ["cust_id", "risk_band", "total_exposure", "utilization_pct"])
    ce.band_mix(df)
    assert "LOW" in capsys.readouterr().out


def test_constants():
    assert ce.CCF_UNDRAWN == 0.5
    assert [b[0] for b in ce.RISK_BANDS] == ["LOW", "MED", "HIGH"]
    assert ce.OUT_TABLE.endswith("mart_credit_exposure")


# ------------------------------------------------------------
# moved in from test_product_penetration.py
@pytest.fixture
def pen(spark):
    rows = [("NE", "CARD", 0.4, 100), ("SE", "CARD", 1.2, 80), ("NE", "DDA", 0.9, 100), ("MW", "SAV", -0.1, 30)]
    return spark.createDataFrame(rows, ["region_cd", "product_family", "penetration_pct", "cust_cnt"])


def test_range_check(pen):
    assert pp.range_check(pen) == 2


def test_family_coverage(pen):
    assert pp.family_coverage(pen) == ["CD", "LOAN", "MORT"]


def test_families_constant():
    assert pp.FAMILIES == ["DDA", "SAV", "CD", "LOAN", "MORT", "CARD"]
    assert pp.MIN_REGION_CUSTOMERS == 25


def test_region_sizes_prints(spark, capsys):
    cust = spark.createDataFrame([("C%d" % i, "NE") for i in range(30)] + [("X1", "SE")], ["cust_id", "region_cd"])
    pp.region_sizes(cust)
    assert "regions below the minimum: 1" in capsys.readouterr().out


def test_product_penetration_copy(pen):  # copied from the old revenue tests, name never fixed
    assert pp.range_check(pen.where("region_cd = 'NE'")) == 0
