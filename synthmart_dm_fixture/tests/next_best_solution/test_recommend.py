import pytest

pytest.importorskip("pyspark")

from synthmart.next_best_solution import recommend as rec

REASON_COLS = "cust_id string, product_family string, affinity double, score double, seg_wgt double, " \
              "tenure_months int, digital_flag int, total_bal double"


def test_nbs_path():
    assert rec.nbs_path("2025-07-27", "202507") == "/tables/SYNTH_MART/NBS/FD_NBS_2025-07-27/202507.parquet"


def test_reason_codes(spark):
    rows = [
        ("C1", "CARD", 0.3, 0.7, 1.15, 24, 0, 300000.0),
        ("C2", "SAV", 0.1, 0.1, 1.0, 13, 1, 10.0),
    ]
    df = spark.createDataFrame(rows, REASON_COLS)
    out = {r["cust_id"]: r["reason_cd"] for r in rec.reason_codes(df).take(5)}
    assert out["C1"] == "R01;R02;R03;R04;R05;R07"
    assert out["C2"] == "R00"


def test_remove_held(spark):
    cand = spark.createDataFrame([("C1", "CARD"), ("C1", "LOAN"), ("C2", "CARD")], ["cust_id", "product_family"])
    held = spark.createDataFrame([("C1", "CARD", 1)], ["cust_id", "product_family", "acct_cnt"])
    out = sorted((r["cust_id"], r["product_family"]) for r in rec.remove_held(cand, held).take(10))
    assert out == [("C1", "LOAN"), ("C2", "CARD")]


def test_rank_recommendations(spark):
    rows = [("C1", "U1", f, p) for f, p in [("CARD", 0.9), ("LOAN", 0.5), ("CD", 0.4), ("SAV", 0.1)]]
    rows += [("C2", None, "DDA", 0.3)]
    df = spark.createDataFrame(rows, ["cust_id", "a_user_id", "product_family", "propensity"])
    out = rec.rank_recommendations(df)
    c1 = sorted((r["rec_rank"], r["product_family"]) for r in out.where("cust_id = 'C1'").take(10))
    assert c1 == [(1, "CARD"), (2, "LOAN"), (3, "CD")]
    # customers without an RM are kept
    assert out.where("cust_id = 'C2'").count() == 1
    assert dict(out.dtypes)["rec_rank"] == "tinyint"


def test_candidate_products():
    assert rec.CANDIDATE_PRODUCTS == ["DDA", "SAV", "CD", "LOAN", "MORT", "CARD"]
    assert rec.TOP_N == 3


def test_segment_weights_positive():
    assert min(rec.SEGMENT_WEIGHT.values()) > 0


def test_checking_dataframe_values(spark):
    df = spark.createDataFrame([("C1",)], ["cust_id"])
    rec.checking_dataframe_values(df, "nbs")


# ------------------------------------------------------------
@pytest.fixture
def cand(spark):
    rows = [
        ("C1", "DDA", 0.80, "AFFLUENT"),
        ("C1", "CARD", 0.80, "AFFLUENT"),
        ("C2", "SAV", 0.10, "MASS"),
        ("C3", "MORT", 0.10, "UNKNOWN_SEG"),
    ]
    return spark.createDataFrame(rows, ["cust_id", "product_family", "score", "segment_cd"])


@pytest.fixture
def cust_aff(spark):
    return spark.createDataFrame([("C1", "DDA", 0.9), ("C1", "CARD", 0.2), ("C2", "SAV", 0.3)],
                                 ["cust_id", "product_family", "affinity"])


def test_propensity_components(cand, cust_aff):
    out = {(r["cust_id"], r["product_family"]): r for r in rec.propensity(cand, cust_aff).take(10)}
    dda = out[("C1", "DDA")]
    assert dda["seg_wgt"] == rec.SEGMENT_WEIGHT["AFFLUENT"]
    assert dda["retention_adj"] == 1.20
    # 0.9 * 1.15 * 1.2 = 1.242 -> capped
    assert dda["propensity"] == 0.99
    card = out[("C1", "CARD")]
    assert card["retention_adj"] == 1.05
    assert card["propensity"] == pytest.approx(0.2 * 1.15 * 1.05, abs=1e-6)


def test_propensity_defaults(cand, cust_aff):
    out = {(r["cust_id"], r["product_family"]): r for r in rec.propensity(cand, cust_aff).take(10)}
    mort = out[("C3", "MORT")]
    # no affinity row -> MIN_PROPENSITY; unknown segment -> weight 1.0
    assert mort["affinity"] == rec.MIN_PROPENSITY
    assert mort["seg_wgt"] == 1.0
    assert mort["retention_adj"] == 1.0
    assert out[("C2", "SAV")]["propensity"] == pytest.approx(0.3)


def test_drop_helper_cols(spark, capsys):
    df = spark.createDataFrame([("C1", "U1", 1, "DDA", 0.5, "R01", "2025-07-27", 0.9)],
                               ["cust_id", "a_user_id", "rec_rank", "product_family", "propensity", "reason_cd",
                                "run_date", "affinity"])
    assert rec.drop_helper_cols(df).columns == ["cust_id", "a_user_id", "rec_rank", "product_family", "propensity",
                                                "reason_cd", "run_date"]
    short = rec.drop_helper_cols(df.drop("run_date"))
    assert "run_date" not in short.columns
    assert "missing output column run_date" in capsys.readouterr().out


def test_family_share_prints(spark, capsys):
    df = spark.createDataFrame([("C1", 1, "DDA"), ("C2", 1, "DDA"), ("C3", 1, "CARD"), ("C3", 2, "SAV")],
                               ["cust_id", "rec_rank", "product_family"])
    rec.family_share(df)
    out = capsys.readouterr().out
    assert "0.667" in out
    assert "SAV" not in out
