"""Tests for the IQ build_* jobs (rm book + portfolio snapshot) helper functions.

The build jobs themselves read half the warehouse, so only the DataFrame-in / value-out helpers
are covered here, on frames of a handful of rows.
"""
import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import build_rm_book as brb
from synthmart.iq_pipelines import build_portfolio_snapshot as bps

BOOK_COLS = ["a_user_id", "cust_id", "rm_role_cd", "book_bal", "book_rev"]


@pytest.fixture
def book(spark):
    rows = [
        ("U1", "C1", "PRI", 1000.0, 10.0),
        ("U1", "C2", "PRI", 0.0, 4.0),       # fee only customer
        ("U2", "C1", "TM", 500.0, 2.5),
        ("U3", "C1", "SPEC", 0.0, 2.5),
        ("U4", "C1", "XX", 0.0, 0.0),        # unknown role code
        ("U5", "C1", "TM", 500.0, 2.5),
    ]
    return spark.createDataFrame(rows, BOOK_COLS)


# ---------------------------------------------------------------- rm book

def test_credit_frame(spark):
    rows = {r["rm_role_cd"]: (r["bal_credit"], r["rev_credit"]) for r in brb.credit_frame(spark).take(10)}
    assert rows == {"PRI": (1.0, 1.0), "TM": (0.5, 0.25), "SPEC": (0.0, 0.25)}


def test_credit_constants():
    assert brb.BAL_CREDIT["PRI"] == 1.0
    assert set(brb.BAL_CREDIT) == set(brb.REV_CREDIT)
    assert brb.REV_MONTHS == 12


def test_check_book_ok(book):
    stats = {r["rm_role_cd"]: r["rows"] for r in brb.check_book(book).take(10)}
    assert stats["PRI"] == 2
    assert stats["TM"] == 2


def test_check_book_two_pri(spark, book):
    extra = spark.createDataFrame([("U9", "C1", "PRI", 1.0, 1.0)], BOOK_COLS)
    with pytest.raises(AssertionError, match="more than one PRI"):
        brb.check_book(book.unionByName(extra))


def test_check_book_empty(book):
    with pytest.raises(AssertionError, match="rm book empty"):
        brb.check_book(book.limit(0))


def test_book_size_bands(spark):
    rows = [("U1", "C%04d" % i, "PRI", 1.0, 0.0) for i in range(80)] + [("U2", "X1", "PRI", 1.0, 0.0)]
    df = spark.createDataFrame(rows, BOOK_COLS)
    bands = {r["a_user_id"]: r["size_band"] for r in brb.book_size_bands(df).take(10)}
    assert bands == {"U1": "M", "U2": "S"}


def test_role_code_check(book):
    assert brb.role_code_check(book) == ["XX"]


def test_shadow_credit_ratio(book):
    # TM 1000 vs PRI 1000
    assert brb.shadow_credit_ratio(book) == pytest.approx(1.0)


def test_shadow_credit_ratio_no_pri(book):
    # no PRI rows -> divides by 1, not by zero
    assert brb.shadow_credit_ratio(book.where("rm_role_cd = 'TM'")) == 1000.0


def test_revenue_without_balance(book):
    assert brb.revenue_without_balance(book) == 1


def test_book_overlap(book):
    # C1 is on U1, U2, U3, U4, U5
    assert brb.book_overlap(book) == 1


# ---------------------------------------------------------------- portfolio snapshot

SNAP_COLS = ["a_user_id", "region_cd", "cust_cnt", "total_bal", "total_rev", "gid"]


@pytest.fixture
def snap(spark):
    all_key = bps.ALL_KEY
    rows = [
        ("U1", "NE", 300, 9000.0, 90.0, 0),
        ("U2", "NE", 30, 1000.0, 10.0, 0),
        ("U3", "SE", 10, -50.0, 1.0, 0),
        ("U1", all_key, 300, 9000.0, 90.0, 1),
        ("U2", all_key, 30, 1000.0, 10.0, 1),
        ("U3", all_key, 10, -50.0, 1.0, 1),
        ("U4", all_key, 600, 10.0, 0.0, 1),     # total row but no region rows
        (all_key, "NE", 330, 10000.0, 100.0, 2),
        (all_key, "SE", 10, -50.0, 1.0, 2),
    ]
    return spark.createDataFrame(rows, SNAP_COLS)


def test_rank_within_region(snap):
    ranked = {(r["a_user_id"], r["region_cd"]): (r["bal_rank"], r["bal_share"]) for r in
              bps.rank_within_region(snap).take(20)}
    assert ranked[("U1", "NE")] == (1, pytest.approx(0.9))
    assert ranked[("U2", "NE")][0] == 2
    assert ranked[("U3", "SE")] == (1, pytest.approx(1.0))


def test_region_mix(snap):
    mix = {r["region_cd"]: r["cust_share"] for r in bps.region_mix(snap).take(10)}
    assert mix == {"NE": pytest.approx(330 / 340.0, abs=1e-4), "SE": pytest.approx(10 / 340.0, abs=1e-4)}


def test_concentration(snap):
    share = bps.concentration(snap, top_n=1)
    assert share == pytest.approx(9000.0 / 9960.0)


def test_concentration_no_rows(snap):
    assert bps.concentration(snap.where("cust_cnt < 0")) == 0.0


def test_negative_totals(snap):
    assert bps.negative_totals(snap) == 3


def test_rm_without_region(snap):
    assert bps.rm_without_region(snap) == 1


def test_cust_count_bands(snap):
    bands = {r["a_user_id"]: r["book_band"] for r in bps.cust_count_bands(snap).take(10)}
    assert bands["U1"] == "250-499"
    assert bands["U2"] == "25-99"
    assert bands["U3"] == "<25"
    assert bands["U4"] == "500+"


def test_min_customers():
    assert bps.MIN_CUSTOMERS >= 1
    assert bps.ALL_KEY == "ALL"


# def test_build_snapshot_grouping_sets(spark):
#     # needs SYNTH_MART.mart_rm_book + core dims in a metastore
#     inputs = bps.load_inputs(spark, "2025-07-25")
#     snap = bps.build_snapshot(spark, inputs, "2025-07-25")
#     assert snap.count() > 0
