import pytest

pytest.importorskip("pyspark")

from minimart.analytics import marts  # noqa: E402
from minimart.common import tables as tn  # noqa: E402
from minimart.features import risk_features  # noqa: E402
from minimart.monitoring import dq_audit  # noqa: E402
from minimart.reporting import exports  # noqa: E402
from minimart.scoring import batch_score  # noqa: E402


@pytest.mark.parametrize("module", [risk_features, batch_score, marts, dq_audit, exports])
def test_declared_io(module):
    tables = [x for x in module.INPUTS + module.OUTPUTS if not x.startswith(("/", "jdbc:"))]
    assert set(tables) <= set(tn.ALL_TABLES)


def test_clip():
    assert risk_features.clip(5, 0, 1) == 1 and risk_features.clip(None, 0, 1) is None


def test_scoring_maths():
    assert batch_score.logistic(0) == 0.5
    coefs = {"intercept": -3.0, "max_dpd_90d": 0.05}
    low = batch_score.score_row({"max_dpd_90d": 0}, coefs)
    high = batch_score.score_row({"max_dpd_90d": 90}, coefs)
    assert low < high
    assert batch_score.band_for(0.01) == "A" and batch_score.band_for(0.5) == "E"
    assert batch_score.arm_for(12345) == batch_score.arm_for(12345)


def test_month_end_and_impala_followups():
    assert marts.is_month_end("2024-06-30") and not marts.is_month_end("2024-06-29")
    cmds = marts.impala_followups("2024-06-30", dry_run=True)
    assert len(cmds) == 2 and "mart_monthly_impala.sql" in cmds[0] and "REFRESH" in cmds[1]
    assert marts.monthly_variables("2024-06-30") == {"month_id": "2024-06", "run_dt": "2024-06-30"}


def test_dq_helpers():
    bag = dq_audit.MetricBag()
    bag.add("rows", 3)
    assert bag.collect() == {"rows": 3}
    ok = dq_audit.Check("a", True, 0)
    warn = dq_audit.Check("f_txn_merchant_key_not_null", False, 2)
    assert dq_audit.verdict([ok]) == "PASS" and dq_audit.verdict([ok, warn]) == "WARN"
    assert dq_audit.verdict([dq_audit.Check("x", False, 1)]) == "FAIL"
    sql = dq_audit.merge_batch_sql("b01", "txn_events", "2024-06-30", "CLOSED", 7)
    assert sql.startswith("MERGE INTO synth_audit.batch_ctrl") and "7 AS row_cnt" in sql


def test_export_paths():
    assert exports.export_dir("kpi_board", "2024-06-30") == "/data/curated/exports/kpi_board/run_dt=2024-06-30"


def test_daily_channel_kpi(spark):
    from decimal import Decimal
    rows = [("2024-06-30", "POS", "PURCHASE", 1, Decimal("10.00")),
            ("2024-06-30", "POS", "PURCHASE", 2, Decimal("5.50")),
            ("2024-06-30", "WEB", "FEE", 1, Decimal("1.00")),
            ("2024-06-29", "POS", "PURCHASE", 1, Decimal("99.00"))]
    df = spark.createDataFrame(rows, "txn_dt string, channel string, txn_kind string, cust_key long, "
                                     "amt_usd decimal(18,2)")
    df.createOrReplaceTempView("f_txn_test")
    spark.table = lambda name, _orig=spark.table: _orig("f_txn_test") if name == tn.CORE_F_TXN else _orig(name)
    try:
        out = {(r.channel, r.txn_kind): r for r in marts.daily_channel_kpi(spark, "2024-06-30").collect()}
    finally:
        del spark.table
    assert out[("POS", "PURCHASE")].txn_cnt == 2 and out[("POS", "PURCHASE")].customers == 2
    assert out[("POS", "PURCHASE")].amt_usd == Decimal("15.50")
