# Checks that SegmentRules.to_sql_case() and SegmentRules.classify() agree.
# The CASE runs through spark.sql on a temp view; the python rules run on the same rows.
import pytest

pytest.importorskip("pyspark")

from synthmart.channel_model_commercial.segment_rules import SegmentRules, DEFAULT_RULES

COLS = ["cust_id", "branch_visits", "online_sessions", "rm_contacts", "wire_cnt", "ach_cnt", "total_bal",
        "has_primary_rm"]
ROWS = [
    ("C01", 0, 1, 0, 0, 0, 10.0, 0),
    ("C02", 0, 0, 0, 0, 0, 3e6, 0),
    ("C03", 1, 2, 0, 9, 6, 1e5, 0),
    ("C04", 1, 1, 3, 0, 0, 1e5, 1),
    ("C05", 1, 8, 0, 0, 0, 1e5, 0),
    ("C06", 6, 4, 0, 0, 0, 1e5, 0),
    ("C07", 6, 0, 0, 5, 0, 1e5, 0),
    ("C08", 0, 0, 0, 5, 0, 1e5, 0),
]


@pytest.fixture(scope="module")
def comm_view(spark):
    df = spark.createDataFrame(ROWS, COLS)
    df.createOrReplaceTempView("comm_rule_rows")
    yield "comm_rule_rows"
    spark.catalog.dropTempView("comm_rule_rows")


def test_sql_case_matches_python(spark, comm_view):
    base = spark.sql("SELECT * FROM comm_rule_rows ORDER BY cust_id")
    out = base.selectExpr("cust_id", DEFAULT_RULES.to_sql_case() + " AS rule_pref")
    sql_labels = {r["cust_id"]: r["rule_pref"] for r in out.take(20)}
    py_labels = {r[0]: DEFAULT_RULES.classify(dict(zip(COLS, r))) for r in ROWS}
    # the SQL ELSE branch always says RM; the python fallback picks the biggest share.
    # C08 is the one row here where they differ (only payments, under the minimum)
    diff = sorted(k for k in py_labels if py_labels[k] != sql_labels[k])
    assert diff == ["C08"]
    assert sql_labels["C08"] == "RM" and py_labels["C08"] == "PAYMENTS"
    print(sql_labels)


def test_custom_threshold_in_sql():
    sql = SegmentRules(payments_min=3).to_sql_case()
    assert ">= 3 AND" in sql
    assert sql.startswith("CASE WHEN") and sql.endswith("END")


def test_every_label_in_sql():
    sql = DEFAULT_RULES.to_sql_case()
    for lbl in ("'BRANCH'", "'ONLINE'", "'RM'", "'PAYMENTS'", "'UNK'"):
        assert lbl in sql
