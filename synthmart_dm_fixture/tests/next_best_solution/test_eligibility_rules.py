import pytest

pytest.importorskip("pyspark")

from synthmart.next_best_solution import eligibility_rules as er

CAND_COLS = "cust_id string, product_family string, age_yrs int, tenure_months int, segment_cd string"


@pytest.fixture
def cand(spark):
    rows = [
        ("C1", "MORT", 80, 120, "MASS"),       # too old for a mortgage
        ("C2", "CARD", 17, 12, "MINOR"),       # minor
        ("C3", "LOAN", 40, 3, "MASS"),         # tenure too short
        ("C4", "MORT", 30, 24, "STUDENT"),     # blocked segment
        ("C5", "CARD", 45, 60, "AFFLUENT"),    # ok
        ("C6", "SAV", 45, 1, "MASS"),          # deposits: no tenure / credit rule
    ]
    return spark.createDataFrame(rows, CAND_COLS)


@pytest.fixture
def credit(spark):
    rows = [("C1", 700, 0.1, 0), ("C3", 700, 0.1, 0), ("C4", 700, 0.1, 0), ("C5", 650, 0.95, 0), ("C6", 0, 0.0, 90)]
    return spark.createDataFrame(rows, "cust_id string, bureau_score int, utilization_pct double, dpd_max int")


def test_age_rule(cand):
    flags = {r["cust_id"]: r["elig_age"] for r in er.age_rule(cand).collect()}
    assert flags == {"C1": False, "C2": False, "C3": True, "C4": True, "C5": True, "C6": True}


def test_tenure_rule(cand):
    flags = {r["cust_id"]: r["elig_tenure"] for r in er.tenure_rule(cand).take(10)}
    assert flags["C3"] is False
    assert flags["C6"] is True


def test_segment_rule(cand):
    flags = {r["cust_id"]: r["elig_segment"] for r in er.segment_rule(cand).take(10)}
    assert flags["C2"] is False and flags["C4"] is False
    assert flags["C5"] is True


def test_credit_rule(cand, credit):
    df = cand.join(credit, "cust_id", "left").fillna(0, ["bureau_score", "utilization_pct", "dpd_max"])
    flags = {r["cust_id"]: r["elig_credit"] for r in er.credit_rule(df).take(10)}
    assert flags["C5"] is False        # utilisation above the card max
    assert flags["C6"] is True         # deposit product, dpd ignored
    assert flags["C2"] is False        # no bureau -> score 0 < 600


def test_apply_rules(spark, cand, credit):
    ov = spark.createDataFrame([("C6", "SAV", 1)], er.OVERRIDE_SCHEMA.fieldNames()[:2] + ["suppress_flag"])
    out = er.apply_rules(cand, credit, ov)
    assert out.count() == 0
    ok = er.apply_rules(cand, credit, ov.limit(0))
    assert [r["cust_id"] for r in ok.take(10)] == ["C6"]
    assert not [c for c in ok.columns if c.startswith("elig_")]


def test_rule_flags_cover_rules():
    assert set(er.RULE_FLAGS) == {r.__name__ for r in er.RULES}


def test_constants():
    assert er.MIN_AGE == 18
    assert er.OVERRIDE_TABLE.startswith("dbo.")


def test_rule_failure_counts(cand, credit, capsys):
    res = er.rule_failure_counts(cand, credit)
    # rules evaluated independently, so C2 counts for age, segment and credit
    assert res == {"age_rule": 2, "tenure_rule": 1, "segment_rule": 2, "credit_rule": 2}
    assert "rejections by rule" in capsys.readouterr().out


def test_max_util_and_bureau_keys():
    assert set(er.MAX_UTIL) <= set(er.MIN_BUREAU)
    assert er.MAX_DPD == 30
    assert er.MAX_AGE_MORT > er.MIN_AGE


def test_override_schema():
    assert er.OVERRIDE_SCHEMA.fieldNames()[:2] == ["cust_id", "product_family"]
    assert er.OVERRIDE_SCHEMA["cust_id"].nullable is False
