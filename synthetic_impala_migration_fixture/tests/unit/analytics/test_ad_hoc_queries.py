import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import ad_hoc_queries as q  # noqa: E402


def test_build_filter_orders_columns():
    where = q.build_filter({"segment": "MASS", "active_accounts": 2, "region": ["NORTH", "EAST"]})
    assert where == "active_accounts = 2 AND region IN ('NORTH', 'EAST') AND segment = 'MASS'"


def test_build_query():
    sql = q.build_query("synth_mart.customer_360", "segment = 'MASS'", ["customer_id"], limit=5,
                        order_by="customer_id")
    assert sql == ("SELECT customer_id FROM synth_mart.customer_360 WHERE segment = 'MASS' "
                   "ORDER BY customer_id LIMIT 5")
    assert q.build_query("t") == "SELECT * FROM t"


def test_run_query_on_temp_view(spark):
    spark.createDataFrame([("C1", "MASS"), ("C2", "PRIVATE")], "customer_id string, segment string") \
        .createOrReplaceTempView("adhoc_customers")
    rows = q.run_query(spark, "adhoc_customers", q.build_filter({"segment": "MASS"})).collect()
    assert [r.customer_id for r in rows] == ["C1"]
