import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_customer_360_extract as x


def test_c360_path():
    assert x.c360_path("2025-07-27", "202507") == "/tables/SYNTH_MART/C360/FD_C360_2025-07-27/202507.parquet"


def test_band_sql_text():
    sql = x.band_sql("age_yrs", [(25, "18-24")], "25+")
    assert sql == "CASE WHEN age_yrs IS NULL THEN 'UNKNOWN' WHEN age_yrs < 25 THEN '18-24' ELSE '25+' END"


@pytest.fixture(scope="module")
def c360_view(spark):
    rows = [("C1", 19, 3), ("C2", 40, 50), ("C3", 70, 400), ("C4", None, None)]
    spark.createDataFrame(rows, "cust_id string, age_yrs int, tenure_months int") \
        .createOrReplaceTempView("c360_band_rows")
    yield "c360_band_rows"
    spark.catalog.dropTempView("c360_band_rows")


def test_bands_in_spark(spark, c360_view):
    base = spark.sql("SELECT cust_id, age_yrs, tenure_months FROM c360_band_rows")
    out = base.selectExpr(
        "cust_id",
        x.band_sql("age_yrs", x.AGE_BANDS, "65+") + " AS age_band",
        x.band_sql("tenure_months", x.TENURE_BANDS, "10Y+") + " AS tenure_band",
    )
    got = {r["cust_id"]: (r["age_band"], r["tenure_band"]) for r in out.take(10)}
    assert got == {
        "C1": ("18-24", "<1Y"),
        "C2": ("35-44", "3-5Y"),
        "C3": ("65+", "10Y+"),
        "C4": ("UNKNOWN", "UNKNOWN"),
    }


def test_bands_sorted():
    assert [b[0] for b in x.AGE_BANDS] == sorted(b[0] for b in x.AGE_BANDS)
    assert [b[0] for b in x.TENURE_BANDS] == sorted(b[0] for b in x.TENURE_BANDS)


def test_input_columns_check(spark):
    df = spark.createDataFrame([tuple(range(len(x.C360_COLS)))], x.C360_COLS)
    x.check_input_columns(df)
    with pytest.raises(AssertionError):
        x.check_input_columns(df.drop(x.C360_COLS[-1]))


def test_digital_share_by_segment(spark):
    df = spark.createDataFrame([("COMM", 1), ("COMM", 0), ("CONS", 1)], ["segment_cd", "digital_flag"])
    assert x.digital_share_by_segment(df) == {"COMM": 0.5, "CONS": 1.0}


def test_region_check_warns(spark, capsys):
    df = spark.createDataFrame([("C1", "UNK"), ("C2", "NE")], ["cust_id", "region_cd"])
    x.region_check(df)
    assert "WARNING: region missing" in capsys.readouterr().out
    x.region_check(df, max_unk=0.9)
    assert "WARNING" not in capsys.readouterr().out


def test_check_output_columns_case_insensitive(spark):
    from synthmart.iq_pipelines.schema_constants import IQ_C360_COLS
    upper = [c.upper() for c in IQ_C360_COLS]
    df = spark.createDataFrame([tuple(range(len(upper)))], upper)
    x.check_output_columns(df)
    with pytest.raises(AssertionError):
        x.check_output_columns(df.drop(upper[0]))


def test_band_distribution_prints(spark, capsys):
    df = spark.createDataFrame([("18-24", "<1Y"), ("65+", "10Y+")], ["age_band", "tenure_band"])
    x.band_distribution(df)
    out = capsys.readouterr().out
    assert "UNKNOWN" in out
