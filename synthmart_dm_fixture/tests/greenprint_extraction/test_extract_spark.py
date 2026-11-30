import math
import pytest
pytest.importorskip("pyspark")
from synthmart.greenprint_extraction import extract as gx
from synthmart.greenprint_extraction.section_mapping import metric_to_section


@pytest.fixture
def wide(spark):
    rows = [
        ("C1", 12.0, 3.0, 2.0, 45.0, 0.42, 1.3, 712.0),
        ("C2", 1.0, 1.0, None, 30.0, 0.10, 0.2, -999.0),
    ]
    cols = ["cust_id", "tenure_yrs", "products_held", "hh_size", "age_yrs", "utilization_pct", "deposit_share",
            "bureau_score"]
    return spark.createDataFrame(rows, cols)


def test_present_metrics(wide):
    assert gx.present_metrics(wide, "RELATIONSHIP") == ["tenure_yrs", "products_held", "hh_size", "age_yrs"]
    assert gx.present_metrics(wide, "SERVICE") == []


def test_map_sections(wide):
    long_df = gx.map_sections(wide, ["RELATIONSHIP", "RISK"])
    rows = long_df.where("cust_id = 'C1'").collect()
    by_metric = {r["metric_nm"]: (r["blueprint_section"], r["metric_val"]) for r in rows}
    assert by_metric["tenure_yrs"] == ("RELATIONSHIP", 12.0)
    assert by_metric["bureau_score"] == ("RISK", 712.0)
    assert len(rows) == 6


def test_stack_sections(spark, wide):
    long_df = gx.stack_sections(spark, wide, ["RELATIONSHIP"])
    assert long_df.columns == ["cust_id", "blueprint_section", "metric_nm", "metric_val"]
    assert long_df.count() == 8


def test_drop_sentinels(spark):
    df = spark.createDataFrame([("C1", "x", -999.0), ("C1", "y", float("nan")), ("C1", "z", 5.0)],
                               ["cust_id", "metric_nm", "metric_val"])
    vals = {r["metric_nm"]: r["metric_val"] for r in gx.drop_sentinels(df).take(5)}
    assert vals["x"] is None and vals["y"] is None
    assert vals["z"] == 5.0


def test_drop_empty_customers(spark):
    df = spark.createDataFrame([("C1", "x", None), ("C2", "x", None), ("C2", "y", 1.0)],
                               "cust_id string, metric_nm string, metric_val double")
    out = gx.drop_empty_customers(df)
    assert sorted({r["cust_id"] for r in out.take(10)}) == ["C2"]


def test_clean_values(spark):
    rows = [("C1", "utilization_pct", 1.7), ("C1", "deposit_share", 0.123456), ("C1", "products_held", 2.6),
            ("C1", "retired_metric", 1.0)]
    df = spark.createDataFrame(rows, ["cust_id", "metric_nm", "metric_val"])
    vals = {r["metric_nm"]: r["metric_val"] for r in gx.clean_values(df, metric_to_section()).take(10)}
    assert vals["utilization_pct"] is None       # share above 1
    assert vals["deposit_share"] == 0.1235
    assert vals["products_held"] == 3.0
    assert "retired_metric" not in vals


def test_customers_complete(spark):
    secs = list(gx.SECTION_METRICS)
    rows = [("C1", s) for s in secs] + [("C2", secs[0])]
    df = spark.createDataFrame(rows, ["cust_id", "blueprint_section"])
    assert gx.customers_complete(df) == 1


def test_checking_dataframe_values(wide):
    gx.checking_dataframe_values(wide, "gp")
    with pytest.raises(AssertionError):
        gx.checking_dataframe_values(wide.limit(0), "gp")
    assert not math.isnan(1.0)


# ------------------------------------------------------------
# moved in from test_extract_paths.py
def test_greenprint_path():
    assert gx.greenprint_path("2025-07-27", "202507") == \
        "/tables/SYNTH_MART/GREENPRINT/FD_GREENPRINT_2025-07-27/202507.parquet"


def test_sections_cover_layout():
    assert sorted(gx.STACK_SECTIONS + gx.MAP_SECTIONS) == sorted(gx.SECTION_METRICS)


def test_sources_are_qualified():
    for key, tbl in gx.SOURCES.items():
        assert "." in tbl, key


def test_out_table():
    assert gx.OUT_TABLE.split(".")[1] == "mart_greenprint_extract"


def test_sentinels():
    assert -999.0 in gx.SENTINELS


def test_label_report(capsys):
    gx.label_report()
    out = capsys.readouterr().out
    assert "RELATIONSHIP" in out and "Bureau score" in out


def test_null_share_and_value_ranges(spark, capsys):
    df = spark.createDataFrame([("C1", "RISK", "bureau_score", 700.0), ("C2", "RISK", "bureau_score", None)],
                               "cust_id string, blueprint_section string, metric_nm string, metric_val double")
    gx.null_share(df)
    gx.value_ranges(df)
    out = capsys.readouterr().out
    assert "bureau_score" in out


def test_section_counts_prints(spark, capsys):
    df = spark.createDataFrame([("C1", "RISK"), ("C1", "WALLET"), ("C2", "RISK")], ["cust_id", "blueprint_section"])
    gx.section_counts(df)
    out = capsys.readouterr().out
    assert "RISK" in out and "WALLET" in out


def test_map_and_stack_agree(spark, wide):
    a = gx.map_sections(wide, ["RELATIONSHIP"])
    b = gx.stack_sections(spark, wide, ["RELATIONSHIP"])
    key = ["cust_id", "metric_nm"]
    va = {(r["cust_id"], r["metric_nm"]): r["metric_val"] for r in a.select(*key, "metric_val").take(50)}
    vb = {(r["cust_id"], r["metric_nm"]): r["metric_val"] for r in b.select(*key, "metric_val").take(50)}
    assert va == vb
