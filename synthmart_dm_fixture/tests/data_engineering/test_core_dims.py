import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import core_dims as cd


@pytest.fixture
def cust_dim(spark):
    rows = [
        ("C1", "NE", 34, 120),
        ("C2", None, 150, 12),
        ("C3", "XX", -1, 2000),
        ("C4", "UNK", None, None),
    ]
    return spark.createDataFrame(rows, "cust_id string, region_cd string, age_yrs int, tenure_months int")


def test_null_rate_profile(cust_dim):
    shares = cd.null_rate_profile(cust_dim, cols=["region_cd", "age_yrs"])
    assert shares == {"region_cd": 0.25, "age_yrs": 0.25}


def test_null_rate_profile_all_columns(cust_dim):
    shares = cd.null_rate_profile(cust_dim)
    assert set(shares) == {"cust_id", "region_cd", "age_yrs", "tenure_months"}
    assert shares["cust_id"] == 0.0


def test_null_rate_profile_empty(spark, cust_dim):
    assert cd.null_rate_profile(cust_dim.limit(0)) == {}


def test_age_tenure_sanity(cust_dim):
    assert cd.age_tenure_sanity(cust_dim) == (2, 1)
    assert cd.age_tenure_sanity(cust_dim, max_age=200, max_tenure=5000) == (1, 0)


def test_region_rollup_check(spark, cust_dim):
    br = spark.createDataFrame([("B1", "NE")], ["branch_id", "region_cd"])
    # XX is an orphan; UNK is ignored and NULL drops out of the != filter
    assert cd.region_rollup_check(cust_dim, br) == 1


def test_household_size_hist(spark):
    hh = spark.createDataFrame(
        [("H1", "C1", "P", 2), ("H1", "C2", "S", 2), ("H2", "C3", "P", 1)],
        ["household_id", "cust_id", "hh_role_cd", "hh_size"])
    hist = {r["hh_size"]: r["hh_cnt"] for r in cd.household_size_hist(hh).take(10)}
    assert hist == {1: 1, 2: 1}


def test_dim_keys():
    assert cd.DIM_KEYS["core_customer_dim"] == ["cust_id"]
    assert cd.DEFAULT_LOAD_DATE == "2025-07-27"


def test_duplicate_key_report(spark, cust_dim):
    dup = cust_dim.unionByName(cust_dim.where("cust_id = 'C1'"))
    hh = spark.createDataFrame([("H1", "C1", "P", 1)], ["household_id", "cust_id", "hh_role_cd", "hh_size"])
    rep = dict(cd.duplicate_key_report(spark, {"core_customer_dim": dup, "core_household": hh}))
    assert rep["core_customer_dim"] == 1
    assert rep["core_household"] == 0


def test_line_of_business_mix(spark):
    acct = spark.createDataFrame([("A1", "RETAIL", 1), ("A2", "RETAIL", 1), ("A3", "COMMERCIAL", 0)],
                                 ["acct_id", "line_of_business", "is_open"])
    mix = {r["line_of_business"]: r["open_accts"] for r in cd.line_of_business_mix(acct).take(5)}
    assert mix == {"RETAIL": 2}


def test_inactive_status_codes():
    assert set(cd.INACTIVE_STATUS) == {"C", "O"}
    assert cd.MAX_HH_SIZE >= 10
