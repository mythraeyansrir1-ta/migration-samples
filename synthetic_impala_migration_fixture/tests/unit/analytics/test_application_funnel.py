import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import application_funnel as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402


def test_references_hql_file():
    assert job.SQL_FILE == "sql/marts/mart_application_funnel.hql"
    assert job.INPUTS == [tn.MART_APPLICATION_FUNNEL]


def test_sql_variables(run_date):
    v = job.sql_variables(run_date)
    assert v["application_month"] == "2024-03"
    assert v["month_start"] == "2024-03-01"


@pytest.mark.parametrize("submitted,approved,declined,rate,expected", [
    (10, 6, 4, 0.6, True),
    (10, 6, 5, 0.6, False),
    (10, 6, 4, 0.5, False),
    (0, 0, 0, 0.0, True),
    (None, 1, 1, 0.5, False),
])
def test_funnel_is_consistent(submitted, approved, declined, rate, expected):
    assert job.funnel_is_consistent(submitted, approved, declined, rate) is expected


def test_check_partition(spark):
    df = spark.createDataFrame([("WEB", "CARDS", 10, 5, 5, 0.5), ("BRANCH", "LOANS", 4, 4, 1, 1.0)],
                               "channel string, product_family string, submitted bigint, approved bigint, "
                               "declined bigint, approval_rate double")
    assert job.check_partition(df) == [("BRANCH", "LOANS")]
