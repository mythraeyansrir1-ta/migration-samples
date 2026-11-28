"""Unit tests for engineering.core.fact_sales_builder (FactSalesBuildJob and its helpers)."""
import collections
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.business_rules import allocate_discount
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.table_registry import Tables

from sa_testkit import builders, sample_rows
from sa_testkit.spark_helpers import assert_rows_equal, create_df, rows_as_dicts, stub_job_io

F = pytest.importorskip("pyspark.sql.functions")
fsb = pytest.importorskip("store_analytics.engineering.core.fact_sales_builder")

pytestmark = pytest.mark.spark

D = Decimal
LoadWindow = collections.namedtuple("LoadWindow", "start_date end_date")

LINE_SCHEMA = ("txn_id STRING, line_nbr INT, gross_amt DECIMAL(18,2), line_discount_amt DECIMAL(18,2), "
               "txn_discount_amt DECIMAL(18,2)")


class FakeLoadManager(object):
    def __init__(self, start="2024-01-15", end="2024-01-15"):
        self.window = LoadWindow(datetime.date(*map(int, start.split("-"))), datetime.date(*map(int, end.split("-"))))
        self.set_calls = []

    def compute_load_window(self, job_name, run_date, lookback_days=0, max_days=31):
        return self.window

    def set_watermark(self, job_name, value, run_id=None):
        self.set_calls.append((job_name, value))


@pytest.fixture(scope="module")
def core_frames(spark):
    return builders.core_sales_frames(spark)


def _job(spark, job_config, run_date, frames, params=None, manager=None):
    job = fsb.FactSalesBuildJob(spark, job_config, run_date, params=params or {})
    job._load_manager = manager or FakeLoadManager()
    captured = stub_job_io(job, frames)
    return job, captured


# ---------------------------------------------------------------------------------------------
# discount allocation (BR-03)
# ---------------------------------------------------------------------------------------------
ALLOCATION_CASES = [
    # (gross, line discounts, header discount)
    (["4.49", "39.99", "22.98"], ["0.90", "0.00", "0.00"], "5.90"),
    (["12.99", "3.49", "3.49", "7.99"], ["0.00", "0.00", "0.00", "1.00"], "3.00"),
    (["10.00", "10.00", "10.00"], ["0.00", "0.00", "0.00"], "1.00"),
    (["25.00", "-5.00", "5.00"], ["0.00", "0.00", "0.00"], "2.50"),
    (["-4.00", "-6.00"], ["0.00", "0.00"], "1.00"),
    (["9.99"], ["0.00"], "0.00"),
]


@pytest.mark.parametrize("gross,line_disc,header_disc", ALLOCATION_CASES)
def test_allocation_matches_business_rule(spark, gross, line_disc, header_disc):
    rows = [{"txn_id": "T1", "line_nbr": i + 1, "gross_amt": D(g), "line_discount_amt": D(l),
             "txn_discount_amt": D(header_disc)} for i, (g, l) in enumerate(zip(gross, line_disc))]
    result = fsb.allocate_transaction_discounts(create_df(spark, rows, LINE_SCHEMA))
    actual = [r["allocated_txn_discount_amt"] for r in rows_as_dicts(result, order_by="line_nbr")]
    coupon = D(header_disc) - sum(D(l) for l in line_disc)
    expected = allocate_discount([D(g) - D(l) for g, l in zip(gross, line_disc)], coupon)
    assert actual == expected
    assert sum(actual) == coupon


def test_allocation_is_per_transaction_and_keeps_columns(spark):
    rows = [
        {"txn_id": "A", "line_nbr": 1, "gross_amt": D("10.00"), "line_discount_amt": D("0"), "txn_discount_amt": D("3.00")},
        {"txn_id": "A", "line_nbr": 2, "gross_amt": D("20.00"), "line_discount_amt": D("0"), "txn_discount_amt": D("3.00")},
        {"txn_id": "B", "line_nbr": 1, "gross_amt": D("20.00"), "line_discount_amt": D("0"), "txn_discount_amt": None},
    ]
    result = fsb.allocate_transaction_discounts(create_df(spark, rows, LINE_SCHEMA))
    assert result.columns == ["txn_id", "line_nbr", "gross_amt", "line_discount_amt", "txn_discount_amt",
                              "allocated_txn_discount_amt"]
    assert_rows_equal(result, [
        {"txn_id": "A", "line_nbr": 1, "allocated_txn_discount_amt": D("1.00")},
        {"txn_id": "A", "line_nbr": 2, "allocated_txn_discount_amt": D("2.00")},
        {"txn_id": "B", "line_nbr": 1, "allocated_txn_discount_amt": D("0.00")},
    ])


def test_remainder_goes_to_largest_then_first_line(spark):
    rows = [{"txn_id": "T", "line_nbr": n, "gross_amt": D("5.00"), "line_discount_amt": D("0"),
             "txn_discount_amt": D("0.10")} for n in (1, 2, 3)]
    result = fsb.allocate_transaction_discounts(create_df(spark, rows, LINE_SCHEMA))
    assert [r["allocated_txn_discount_amt"] for r in rows_as_dicts(result, order_by="line_nbr")] == \
        [D("0.04"), D("0.03"), D("0.03")]


# ---------------------------------------------------------------------------------------------
# channel extraction
# ---------------------------------------------------------------------------------------------
def test_build_pos_lines_filters_types_and_flags_late(spark):
    txns = builders.stg_pos_transactions_df(spark)
    lines = builders.stg_pos_line_items_df(spark)
    pos = fsb.build_pos_lines(txns, lines)
    assert pos.where("txn_id = 'TS01032024011500031'").count() == 0  # VOID
    late = rows_as_dicts(pos.where("is_late_arrival").select("txn_id").distinct())
    assert late == [{"txn_id": "TS01022024011400002"}]
    coupon_line = rows_as_dicts(pos.where("txn_id = 'TS01012024011500012' AND line_nbr = 1"))[0]
    assert coupon_line["txn_discount_amt"] == D("5.90")
    assert coupon_line["channel"] == "STORE"
    assert coupon_line["business_dt"] == "2024-01-15"
    assert pos.count() == sum(1 for r in sample_rows.fact_sales_line_rows() if r["channel"] == "STORE")


def test_build_pos_lines_keeps_latest_resend_and_derives_gross(spark):
    base = sample_rows.stg_pos_transactions_rows()[0]
    resend = dict(base, load_ts=base["load_ts"] + datetime.timedelta(hours=5), loyalty_id="L000100200")
    line = dict(sample_rows.stg_pos_line_items_rows()[0], ext_price=None)
    txns = builders.stg_pos_transactions_df(spark, [base, resend])
    lines = builders.stg_pos_line_items_df(spark, [line])
    result = rows_as_dicts(fsb.build_pos_lines(txns, lines))
    assert len(result) == 1
    assert result[0]["loyalty_id"] == "L000100200"
    assert result[0]["gross_amt"] == D(line["qty"]) * line["unit_price"]


def test_find_orphan_lines(spark):
    txns = builders.stg_pos_transactions_df(spark, sample_rows.stg_pos_transactions_rows()[1:])
    lines = builders.stg_pos_line_items_df(spark)
    orphans = rows_as_dicts(fsb.find_orphan_lines(txns, lines).select("txn_id").distinct())
    assert orphans == [{"txn_id": sample_rows.stg_pos_transactions_rows()[0]["txn_id"]}]


def test_build_ecom_lines(spark):
    lines = fsb.build_ecom_lines(builders.stg_ecom_orders_df(spark))
    assert_rows_equal(lines, [
        {"txn_id": "W5100040001", "line_nbr": 1, "sku_id": "SKU0000124", "channel": "WEB", "store_id": "S0900",
         "gross_amt": D("79.99"), "line_discount_amt": D("10.00"), "source_system": "ECOM_WEBSTORE",
         "tender_type": "CREDIT", "ship_region_cd": "R01"},
        {"txn_id": "W5100040001", "line_nbr": 2, "sku_id": "SKU0000128", "channel": "WEB", "store_id": "S0900",
         "gross_amt": D("16.99"), "line_discount_amt": D("0.00"), "source_system": "ECOM_WEBSTORE",
         "tender_type": "CREDIT", "ship_region_cd": "R01"},
        {"txn_id": "W5100040002", "line_nbr": 1, "sku_id": "SKU0000112", "channel": "APP", "store_id": "S0900",
         "gross_amt": D("11.98"), "line_discount_amt": D("0.00"), "source_system": "ECOM_APP",
         "tender_type": "MOBILE_WALLET", "ship_region_cd": "R02"},
        {"txn_id": "W5100040002", "line_nbr": 2, "sku_id": "SKU0000141", "channel": "APP", "store_id": "S0900",
         "gross_amt": D("11.49"), "line_discount_amt": D("0.00"), "source_system": "ECOM_APP",
         "tender_type": "MOBILE_WALLET", "ship_region_cd": "R02"},
    ], order_by=["txn_id", "line_nbr"])


def test_build_ecom_lines_custom_exclusions_and_default_store(spark):
    rows = sample_rows.stg_ecom_orders_rows()
    rows[0]["fulfillment_store_id"] = None
    lines = fsb.build_ecom_lines(builders.stg_ecom_orders_df(spark, rows), excluded_statuses=("SHIPPED",))
    assert sorted(set(r["txn_id"] for r in rows_as_dicts(lines))) == ["W5100040003"]
    lines = fsb.build_ecom_lines(builders.stg_ecom_orders_df(spark, rows), excluded_statuses=())
    assert rows_as_dicts(lines.where("txn_id = 'W5100040001'").select("store_id").distinct()) == \
        [{"store_id": "S0900"}]


def test_unify_channels_builds_ids_and_return_flag(spark):
    pos = fsb.build_pos_lines(builders.stg_pos_transactions_df(spark), builders.stg_pos_line_items_df(spark))
    unified = fsb.unify_channels(pos, fsb.build_ecom_lines(builders.stg_ecom_orders_df(spark)))
    row = rows_as_dicts(unified.where("txn_id = 'TS01012024011500013'"))[0]
    assert row["sales_line_id"] == "TS01012024011500013-001"
    assert row["is_return"] is True
    assert fsb.duplicate_line_ids(unified).count() == 0
    with pytest.raises(ValueError):
        fsb.unify_channels(None, None)


# ---------------------------------------------------------------------------------------------
# keys, tax inputs, tax
# ---------------------------------------------------------------------------------------------
def _keyed_lines(spark, rows):
    schema = "txn_id STRING, line_nbr INT, store_id STRING, sku_id STRING, loyalty_id STRING, sale_ts TIMESTAMP, " \
             "promo_id STRING"
    frame = create_df(spark, rows, schema)
    return fsb.attach_dimension_keys(frame, builders.dim_store_df(spark), builders.dim_product_df(spark),
                                     builders.dim_customer_df(spark), builders.dim_promotion_df(spark))


def test_attach_dimension_keys_scd2_as_of(spark):
    rows = [
        {"txn_id": "T1", "line_nbr": 1, "store_id": "S0101", "sku_id": "SKU0000124", "loyalty_id": "L000100608",
         "sale_ts": datetime.datetime(2023, 11, 20, 8, 0, 0), "promo_id": None},
        {"txn_id": "T2", "line_nbr": 1, "store_id": "S0109", "sku_id": "SKU0000124", "loyalty_id": "L000100608",
         "sale_ts": datetime.datetime(2024, 1, 15, 9, 0, 0), "promo_id": "PRM240122"},
        {"txn_id": "T3", "line_nbr": 1, "store_id": "S9999", "sku_id": "SKU9999999", "loyalty_id": None,
         "sale_ts": datetime.datetime(2024, 1, 15, 9, 0, 0), "promo_id": "PRM999999"},
    ]
    keyed = _keyed_lines(spark, rows)
    assert_rows_equal(keyed, [
        {"txn_id": "T1", "store_sk": 1, "product_sk": 8, "customer_sk": 8, "promo_sk": None,
         "unit_cost_usd": D("36.0000"), "date_sk": 20231120, "store_country_cd": "US"},
        {"txn_id": "T2", "store_sk": 9, "product_sk": 13, "customer_sk": 10, "promo_sk": 2,
         "unit_cost_usd": D("34.0000"), "date_sk": 20240115, "store_country_cd": "CA"},
        {"txn_id": "T3", "store_sk": -1, "product_sk": -1, "customer_sk": -1, "promo_sk": -1,
         "unit_cost_usd": None, "date_sk": 20240115, "store_country_cd": None},
    ], order_by="txn_id")


def test_tax_codes_and_regions(spark):
    schema = ("channel STRING, tax_code STRING, dept_cd STRING, product_attributes MAP<STRING,STRING>, "
              "store_region_cd STRING, store_country_cd STRING, ship_region_cd STRING, ship_country_cd STRING")
    rows = [
        {"channel": "STORE", "tax_code": "STD", "dept_cd": "D10", "store_region_cd": "R04", "store_country_cd": "CA"},
        {"channel": "WEB", "tax_code": None, "dept_cd": "D10", "store_region_cd": "ONL", "store_country_cd": "US",
         "ship_region_cd": "R02", "ship_country_cd": "US"},
        {"channel": "APP", "tax_code": None, "dept_cd": "D40", "product_attributes": {"tax_code": "exempt"},
         "store_region_cd": "ONL", "store_country_cd": "US", "ship_region_cd": "R04", "ship_country_cd": "CA"},
        {"channel": "WEB", "tax_code": "", "dept_cd": "D30", "store_region_cd": "ONL", "store_country_cd": "US"},
    ]
    frame = fsb.derive_tax_regions(fsb.resolve_tax_codes(create_df(spark, rows, schema)))
    assert [(r["tax_code"], r["tax_region"]) for r in rows_as_dicts(frame)] == \
        [("STD", "CA"), ("FOOD", "R02"), ("EXEMPT", "CA"), ("STD", "ONL")]


@pytest.mark.parametrize("tax_code,region,net,expected", [
    ("STD", "R01", "69.99", "4.55"),
    ("STD", "R03", "-159.98", "-13.20"),
    ("FOOD", "R01", "7.98", "0.00"),
    ("STD", "CA", "44.98", "5.85"),
    ("STD", "ZZZ", "10.00", "0.73"),
    (None, "R02", "10.00", "0.70"),
])
def test_compute_line_tax(spark, tax_code, region, net, expected):
    schema = ("gross_amt DECIMAL(18,2), line_discount_amt DECIMAL(18,2), allocated_txn_discount_amt DECIMAL(18,2), "
              "tax_code STRING, tax_region STRING")
    frame = create_df(spark, [{"gross_amt": D(net), "line_discount_amt": D("0"), "allocated_txn_discount_amt": None,
                               "tax_code": tax_code, "tax_region": region}], schema)
    row = rows_as_dicts(fsb.compute_line_tax(frame, fsb.DEFAULT_TAX_RATES))[0]
    assert row["net_amt"] == D(net)
    assert row["tax_amt"] == D(expected)


def test_apply_fx_conversion_converts_cost_into_transaction_currency(spark):
    from store_analytics.engineering.core.currency_conversion import load_fx_rates

    fx_frame = builders.fx_rates_df(spark)
    fx = load_fx_rates(lambda table, flt=None, columns=None: fx_frame.where(flt) if flt else fx_frame,
                       "2024-01-14", "2024-01-15")
    schema = "currency_cd STRING, business_dt STRING, net_amt DECIMAL(18,2), unit_cost_usd DECIMAL(18,4)"
    rows = [{"currency_cd": "CAD", "business_dt": "2024-01-14", "net_amt": D("66.99"), "unit_cost_usd": D("21.0000")},
            {"currency_cd": "USD", "business_dt": "2024-01-15", "net_amt": D("10.00"), "unit_cost_usd": D("2.6500")}]
    result = rows_as_dicts(fsb.apply_fx_conversion(create_df(spark, rows, schema), fx), order_by="currency_cd")
    cad, usd = result
    assert cad["fx_rate_to_usd"] == D("0.74610162")
    assert cad["unit_cost"] == (D("21.0000") / D("0.74610162")).quantize(D("0.0001"))
    assert cad["net_amt_usd"] == (D("66.99") * D("0.74610162")).quantize(D("0.01"))
    assert usd["fx_rate_to_usd"] == D("1.00000000")
    assert usd["unit_cost"] == D("2.6500")


def test_compute_margins(spark):
    schema = "unit_cost DECIMAL(18,4), qty INT, net_amt DECIMAL(18,2)"
    rows = [{"unit_cost": D("28.1458"), "qty": 1, "net_amt": D("66.99")},
            {"unit_cost": D("34.0000"), "qty": -2, "net_amt": D("-159.98")}]
    result = rows_as_dicts(fsb.compute_margins(create_df(spark, rows, schema)), order_by="qty")
    assert (result[0]["cost_amt"], result[0]["margin_amt"]) == (D("-68.00"), D("-91.98"))
    assert (result[1]["cost_amt"], result[1]["margin_amt"]) == (D("28.15"), D("38.84"))


# ---------------------------------------------------------------------------------------------
# header, reconciliation, exceptions
# ---------------------------------------------------------------------------------------------
def test_build_txn_header_and_reconcile(spark):
    lines = builders.fact_sales_line_df(spark).withColumn("tender_type", F.lit("CASH"))
    categories = spark.createDataFrame([(r["sku_id"], r["category_cd"]) for r in sample_rows.stg_product_rows()],
                                       "sku_id STRING, category_cd STRING")
    header = fsb.build_txn_header(lines.join(categories, "sku_id", "left"))
    expected = [dict(r, tender_type="CASH") for r in sample_rows.fact_sales_txn_rows()]
    assert_rows_equal(header, expected, order_by="txn_id", ignore_columns=("load_ts",))

    pos = builders.stg_pos_transactions_df(spark)
    assert fsb.reconcile_with_pos_totals(header, pos).count() == 0
    tampered = pos.withColumn("tax_amt", F.when(F.col("txn_id") == "TS01022024011500021", F.col("tax_amt") + 1)
                              .otherwise(F.col("tax_amt")))
    mismatches = rows_as_dicts(fsb.reconcile_with_pos_totals(header, tampered))
    assert [m["txn_id"] for m in mismatches] == ["TS01022024011500021"]
    assert mismatches[0]["tax_diff"] == D("-1.00")


def test_price_exceptions_and_promo_window(spark):
    lines = builders.fact_sales_line_df(spark)
    odd = lines.withColumn("unit_price", F.when(F.col("sales_line_id") == "TS01042024011500051-001",
                                                F.lit(D("99.00")).cast("decimal(18,2)")).otherwise(F.col("unit_price")))
    flagged = rows_as_dicts(fsb.flag_price_exceptions(odd, builders.dim_product_df(spark)))
    assert [(r["sales_line_id"], r["exception_cd"]) for r in flagged] == \
        [("TS01042024011500051-001", "PRICE_OVERRIDE")]

    promos = builders.dim_promotion_df(spark).withColumn(
        "end_date", F.when(F.col("promo_id") == "PRM240122", F.lit("2024-01-13").cast("date"))
        .otherwise(F.col("end_date")))
    violations = rows_as_dicts(fsb.promo_window_violations(lines, promos), order_by="sales_line_id")
    assert {(v["promo_id"], v["violation_cd"]) for v in violations} == {("PRM240122", "AFTER_END")}
    assert len(violations) == 3  # TS...0001 on 01-14, the 01-15 return and the web order


def test_line_quality_counts(spark):
    lines = builders.fact_sales_line_df(spark).withColumn("txn_type", F.lit("SALE"))
    counts = fsb.line_quality_counts(lines)
    assert counts["lines"] == len(sample_rows.fact_sales_line_rows())
    assert counts["unknown_store"] == counts["unknown_product"] == counts["missing_fx"] == 0
    assert counts["late_lines"] == 2
    assert counts["return_lines"] == 3
    assert fsb.pct(1, 8) == 12.5 and fsb.pct(1, 0) == 0.0


# ---------------------------------------------------------------------------------------------
# the job
# ---------------------------------------------------------------------------------------------
def test_job_declares_lineage():
    described = fsb.FactSalesBuildJob.describe()
    assert described["job_name"] == "build_fact_sales"
    assert described["pipeline"] == "daily_sales"
    assert Tables.STG_POS_TRANSACTIONS in described["input_tables"]
    assert described["output_tables"] == [Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN]


def test_job_daily_run_rebuilds_late_partition(spark, job_config, run_date, core_frames):
    manager = FakeLoadManager()
    job, captured = _job(spark, job_config, run_date, core_frames, manager=manager)
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    assert result.metrics["late_partitions"] == "2024-01-14"
    assert manager.set_calls == [("build_fact_sales", "2024-01-15")]
    assert captured.tables_written() == [Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN]
    assert captured.calls[0][2] == ("sale_dt",)
    reads = [r[0] for r in captured.reads]
    assert reads.count(Tables.STG_POS_TRANSACTIONS) >= 3  # pre-check, late scan, build
    written = captured[Tables.FACT_SALES_LINE]
    canadian = rows_as_dicts(written.where("sales_line_id = 'TS01092024011500041-001'"))[0]
    assert canadian["currency_cd"] == "CAD"
    assert canadian["tax_amt"] == D("3.51")  # 26.99 CAD at 13 % HST
    assert result.metrics["exceptions_price_override"] == 0
    assert result.metrics["txns.2024-01-15.STORE"] == 8  # nine receipts minus the VOID


def test_job_range_mode_chunks_and_keeps_watermark(spark, job_config, run_date, core_frames):
    manager = FakeLoadManager()
    params = {"mode": "range", "start_date": "2024-01-14", "end_date": "2024-01-15", "range_chunk_days": "1"}
    job, captured = _job(spark, job_config, run_date, core_frames, params=params, manager=manager)
    result = job.run(raise_on_failure=True)
    assert result.metrics["chunks"] == 2
    assert result.metrics["mode"] == "range"
    assert manager.set_calls == []
    assert [c[0] for c in captured.calls] == [Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN] * 2
    days = sorted(r["sale_dt"] for r in rows_as_dicts(captured[Tables.FACT_SALES_TXN].select("sale_dt").distinct()))
    assert days == ["2024-01-15"]  # second chunk overwrote the captured frame of the first


def test_job_unknown_store_is_blocking(spark, job_config, run_date, core_frames):
    frames = dict(core_frames)
    frames[Tables.DIM_STORE] = builders.dim_store_df(
        spark, [r for r in sample_rows.dim_store_rows() if r["store_id"] != "S0109"])
    job, captured = _job(spark, job_config, run_date, frames, params={"late_arrivals": "false"})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "FSL_STORE_SK"
    assert not captured.tables_written()


def test_job_missing_fx_rate_is_blocking(spark, job_config, run_date, core_frames):
    frames = dict(core_frames)
    frames[Tables.STG_FX_RATES] = builders.fx_rates_df(
        spark, [r for r in sample_rows.stg_fx_rates_rows() if r["rate_dt"] < "2024-01-10"])
    job, _ = _job(spark, job_config, run_date, frames, params={"late_arrivals": "false"})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "FSL_FX_RATE"


def test_job_reconciliation_threshold(spark, job_config, run_date, core_frames):
    frames = dict(core_frames)
    frames[Tables.STG_POS_TRANSACTIONS] = core_frames[Tables.STG_POS_TRANSACTIONS].withColumn(
        "total_amt", F.when(F.col("txn_id") == "TS01042024011500051", F.col("total_amt") + 5).otherwise(F.col("total_amt")))
    job, _ = _job(spark, job_config, run_date, frames, params={"late_arrivals": "false"})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "FST_POS_RECON"

    job, captured = _job(spark, job_config, run_date, frames,
                         params={"late_arrivals": "false", "max_recon_mismatch_pct": "50"})
    result = job.run(raise_on_failure=True)
    assert result.status == "PARTIAL"
    assert result.metrics["recon_mismatches"] == 1
    assert Tables.FACT_SALES_TXN in captured


def test_job_calendar_gap_is_config_error(spark, job_config, run_date, core_frames):
    frames = dict(core_frames)
    frames[Tables.DIM_DATE] = builders.dim_date_df(spark, datetime.date(2023, 1, 1), datetime.date(2024, 1, 14))
    job, _ = _job(spark, job_config, run_date, frames, params={"late_arrivals": "false"})
    with pytest.raises(ConfigError):
        job.run(raise_on_failure=True)


def test_job_parameter_validation(spark, job_config, run_date):
    with pytest.raises(ConfigError):
        fsb.FactSalesBuildJob(spark, job_config, run_date, params={"late_window_days": "-1"})
    job = fsb.FactSalesBuildJob(spark, job_config, run_date, params={"mode": "weekly"})
    with pytest.raises(ConfigError):
        job.mode
    job = fsb.FactSalesBuildJob(spark, job_config, run_date,
                                params={"mode": "range", "start_date": "2023-01-01", "end_date": "2024-01-15"})
    with pytest.raises(ConfigError):
        job.pre_checks()
    job = fsb.FactSalesBuildJob(spark, job_config, run_date, params={"mode": "range"})
    with pytest.raises(ConfigError):
        job.resolve_target_dates()


def test_extra_dates_and_disabled_late_detection(spark, job_config, run_date):
    job = fsb.FactSalesBuildJob(spark, job_config, run_date,
                                params={"late_arrivals": "false", "extra_dates": "20240110,2024-01-12"})
    assert job.resolve_target_dates() == ["2024-01-10", "2024-01-12", "2024-01-15"]
    assert job.settings.tax_rates["CA"] == D("0.13")
    assert job.settings.late_window_days == 7
