"""Unit tests for engineering.core.price_promo_bridge."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.table_registry import Tables

from sa_testkit import builders, sample_rows
from sa_testkit.spark_helpers import assert_rows_equal, create_df, rows_as_dicts, stub_job_io, table_df

F = pytest.importorskip("pyspark.sql.functions")
ppb = pytest.importorskip("store_analytics.engineering.core.price_promo_bridge")

pytestmark = pytest.mark.spark

D = Decimal
day = datetime.date
RUN_DAY = day(2024, 1, 15)


def _price(sku, store, price_type, price, start, end="9999-12-31", change_ts="2024-01-01 10:00:00", reason="TEST"):
    return {"sku_id": sku, "store_id": store, "price_type": price_type, "price": D(price),
            "effective_start_date": start, "effective_end_date": end, "change_reason": reason,
            "change_ts": change_ts, "is_chain_wide": store == "ALL", "load_ts": "2024-01-02 02:10:00",
            "ingest_dt": "2024-01-01"}


def _store(store_id, sk, currency="USD", store_format="SUPER", open_date="2010-01-01", close_date=None):
    return {"store_sk": sk, "store_id": store_id, "store_format": store_format, "currency_cd": currency,
            "open_date": open_date, "close_date": close_date, "is_active": close_date is None}


def _promo(promo_id, promo_type, value, skus, stores=(), channels=("STORE", "WEB", "APP"), terms=None,
           start="2024-01-01", end="2024-01-31"):
    return {"promo_id": promo_id, "promo_name": promo_id, "promo_type": promo_type, "discount_value": D(value),
            "start_date": start, "end_date": end, "channels": list(channels), "eligible_skus": list(skus),
            "eligible_stores": list(stores), "funding_supplier_id": None, "budget_amt": D("1000.00"),
            "terms": terms or {}, "ingest_dt": "2023-12-28", "load_ts": "2023-12-29 02:10:00"}


TOY_PRICES = [
    _price("SKU0003318", "ALL", "REGULAR", "7.49", "2023-11-05", change_ts="2024-01-08 10:00:00"),
    _price("SKU0003318", "S0107", "REGULAR", "6.99", "2024-01-14", change_ts="2024-01-15 08:15:39"),
    _price("SKU0003318", "ALL", "MARKDOWN", "5.99", "2024-01-12", "2024-01-13", change_ts="2024-01-10 17:30:00"),
]
TOY_STORES = [_store("S0104", 104), _store("S0107", 107), _store("S0109", 109, currency="CAD"),
              _store("S0111", 111, close_date="2024-01-14")]


@pytest.fixture(scope="module")
def toy_stores(spark):
    return table_df(spark, Tables.DIM_STORE, TOY_STORES)


# ---------------------------------------------------------------------------------------------
# expansion and precedence
# ---------------------------------------------------------------------------------------------
def test_normalize_prices(spark):
    rows = [
        _price("SKU1", " all ", "regular", "5.00", "2024-01-01", change_ts="2024-01-01 08:00:00"),
        _price("SKU1", "ALL", "REGULAR", "4.50", "2024-01-01", change_ts="2024-01-01 09:00:00"),
        _price("SKU1", "", "REGULAR", "0.00", "2024-01-05"),
        _price("SKU1", "S0101", "PROMO", "3.00", "2024-01-05"),
    ]
    result = rows_as_dicts(ppb.normalize_prices(builders.stg_price_history_df(spark, rows)))
    assert [(r["store_id"], r["price_type"], r["price"]) for r in result] == [("ALL", "REGULAR", D("4.50"))]


def test_expand_price_ranges_clips_and_ends_superseded_rows(spark):
    rows = TOY_PRICES + [_price("SKU0009999", "ALL", "REGULAR", "1.00", "2024-01-01"),
                         _price("SKU0009999", "ALL", "REGULAR", "1.20", "2024-01-13")]
    expanded = ppb.expand_price_ranges(builders.stg_price_history_df(spark, rows), "2024-01-11", "2024-01-15")
    counts = dict(((r["sku_id"], r["store_id"], r["price_type"]), r["count"]) for r in
                  rows_as_dicts(expanded.groupBy("sku_id", "store_id", "price_type").count()))
    assert counts == {("SKU0003318", "ALL", "REGULAR"): 5, ("SKU0003318", "S0107", "REGULAR"): 2,
                      ("SKU0003318", "ALL", "MARKDOWN"): 2, ("SKU0009999", "ALL", "REGULAR"): 5}
    prices = [(r["calendar_dt"], r["price"]) for r in
              rows_as_dicts(expanded.where("sku_id = 'SKU0009999'"), order_by="calendar_dt")]
    assert prices == [(day(2024, 1, 11), D("1.00")), (day(2024, 1, 12), D("1.00")), (day(2024, 1, 13), D("1.20")),
                      (day(2024, 1, 14), D("1.20")), (day(2024, 1, 15), D("1.20"))]


def test_resolve_chain_vs_store_prices_matches_design_notebook(spark, toy_stores):
    expanded = ppb.expand_price_ranges(builders.stg_price_history_df(spark, TOY_PRICES), "2024-01-11", "2024-01-15")
    resolved = ppb.resolve_chain_vs_store_prices(expanded, toy_stores)
    rows = rows_as_dicts(resolved, order_by=["store_id", "calendar_dt"])
    assert [(r["store_id"], r["calendar_dt"].day, r["price_type"], r["shelf_price"], r["regular_price"])
            for r in rows] == [
        ("S0104", 11, "REGULAR", D("7.49"), D("7.49")),
        ("S0104", 12, "MARKDOWN", D("5.99"), D("7.49")),
        ("S0104", 13, "MARKDOWN", D("5.99"), D("7.49")),
        ("S0104", 14, "REGULAR", D("7.49"), D("7.49")),
        ("S0104", 15, "REGULAR", D("7.49"), D("7.49")),
        ("S0107", 11, "REGULAR", D("7.49"), D("7.49")),
        ("S0107", 12, "MARKDOWN", D("5.99"), D("7.49")),
        ("S0107", 13, "MARKDOWN", D("5.99"), D("7.49")),
        ("S0107", 14, "REGULAR", D("6.99"), D("6.99")),
        ("S0107", 15, "REGULAR", D("6.99"), D("6.99")),
        ("S0111", 11, "REGULAR", D("7.49"), D("7.49")),
        ("S0111", 12, "MARKDOWN", D("5.99"), D("7.49")),
        ("S0111", 13, "MARKDOWN", D("5.99"), D("7.49")),
    ]
    assert not any(r["store_id"] == "S0109" for r in rows)  # CAD store: no USD chain prices


def test_resolve_markdown_only_uses_shelf_as_regular(spark, toy_stores):
    rows = [_price("SKU0001000", "S0104", "MARKDOWN", "3.00", "2024-01-15")]
    expanded = ppb.expand_price_ranges(builders.stg_price_history_df(spark, rows), RUN_DAY, RUN_DAY)
    row = rows_as_dicts(ppb.resolve_chain_vs_store_prices(expanded, toy_stores))[0]
    assert (row["regular_price"], row["missing_regular"]) == (D("3.00"), True)


# ---------------------------------------------------------------------------------------------
# promotions on the sample data (2024-01-15)
# ---------------------------------------------------------------------------------------------
@pytest.fixture(scope="module")
def sample_grid(spark):
    grid = ppb.build_bridge(builders.stg_price_history_df(spark), builders.stg_promotions_df(spark),
                            builders.dim_store_df(spark), builders.dim_product_df(spark), RUN_DAY, RUN_DAY)
    return grid.cache()


def test_sample_grid_shape(sample_grid):
    assert sample_grid.count() == 12 * 7  # every SKU at the six USD stores (chain) and S0109 (own CAD prices)
    counts = ppb.invariant_counts(sample_grid)
    assert counts["duplicate_keys"] == counts["above_regular"] == counts["non_positive"] == 0
    assert counts["unknown_product"] == 0


def test_sample_grid_promotions(sample_grid):
    pick = sample_grid.where(F.col("store_id").isin("S0101", "S0103", "S0109", "S0900") &
                             F.col("sku_id").isin("SKU0000101", "SKU0000124", "SKU0000132"))
    assert_rows_equal(pick, [
        {"store_id": "S0101", "sku_id": "SKU0000101", "effective_price": D("3.99"), "best_promo_id": "PRM240121",
         "best_promo_discount_pct": D("0.2004"), "is_on_promo": True},
        {"store_id": "S0101", "sku_id": "SKU0000124", "effective_price": D("69.99"), "best_promo_id": "PRM240122",
         "best_promo_discount_pct": D("0.1250"), "is_on_promo": True},
        {"store_id": "S0101", "sku_id": "SKU0000132", "effective_price": D("17.24"), "best_promo_id": "PRM240123",
         "best_promo_discount_pct": D("0.2501"), "is_on_promo": True},
        {"store_id": "S0103", "sku_id": "SKU0000101", "effective_price": D("3.99"), "best_promo_id": "PRM240121",
         "best_promo_discount_pct": D("0.2004"), "is_on_promo": True},
        {"store_id": "S0103", "sku_id": "SKU0000124", "effective_price": D("79.99"), "best_promo_id": None,
         "best_promo_discount_pct": D("0.0000"), "is_on_promo": False},
        {"store_id": "S0103", "sku_id": "SKU0000132", "effective_price": D("17.24"), "best_promo_id": "PRM240123",
         "best_promo_discount_pct": D("0.2501"), "is_on_promo": True},
        {"store_id": "S0109", "sku_id": "SKU0000101", "effective_price": D("5.19"), "best_promo_id": "PRM240121",
         "best_promo_discount_pct": D("0.2003"), "is_on_promo": True},
        {"store_id": "S0109", "sku_id": "SKU0000124", "effective_price": D("106.99"), "best_promo_id": None,
         "best_promo_discount_pct": D("0.0000"), "is_on_promo": False},
        {"store_id": "S0109", "sku_id": "SKU0000132", "effective_price": D("30.99"), "best_promo_id": None,
         "best_promo_discount_pct": D("0.0000"), "is_on_promo": False},
        {"store_id": "S0900", "sku_id": "SKU0000101", "effective_price": D("3.99"), "best_promo_id": "PRM240121",
         "best_promo_discount_pct": D("0.2004"), "is_on_promo": True},
        {"store_id": "S0900", "sku_id": "SKU0000124", "effective_price": D("69.99"), "best_promo_id": "PRM240122",
         "best_promo_discount_pct": D("0.1250"), "is_on_promo": True},
        {"store_id": "S0900", "sku_id": "SKU0000132", "effective_price": D("22.99"), "best_promo_id": None,
         "best_promo_discount_pct": D("0.0000"), "is_on_promo": False},
    ], order_by=["store_id", "sku_id"])
    regular = rows_as_dicts(sample_grid.where("store_id = 'S0101' AND sku_id = 'SKU0000124'"))[0]
    assert regular["regular_price"] == D("79.99") and regular["active_promo_ids"] == ["PRM240122"]
    assert regular["price_type"] == "REGULAR" and regular["product_sk"] == 13
    assert regular["days_since_price_change"] == (RUN_DAY - day(2023, 11, 26)).days


def _grid_for(spark, prices, promos, stores=None, products=None):
    return ppb.build_bridge(builders.stg_price_history_df(spark, prices), builders.stg_promotions_df(spark, promos),
                            stores if stores is not None else table_df(spark, Tables.DIM_STORE, TOY_STORES[:2]),
                            products if products is not None else builders.dim_product_df(spark), RUN_DAY, RUN_DAY)


def test_clearance_is_final_and_markdown_can_beat_promo(spark):
    prices = [_price("SKU0000137", "ALL", "REGULAR", "19.99", "2023-07-02"),
              _price("SKU0000137", "S0104", "CLEARANCE", "12.99", "2024-01-15"),
              _price("SKU0000118", "ALL", "REGULAR", "49.99", "2023-07-02"),
              _price("SKU0000118", "ALL", "MARKDOWN", "39.99", "2024-01-10")]
    promos = [_promo("PRM900001", "PCT_OFF", "50", ["SKU0000137"]), _promo("PRM900002", "PCT_OFF", "5", ["SKU0000118"])]
    grid = _grid_for(spark, prices, promos)
    assert_rows_equal(grid, [
        {"store_id": "S0104", "sku_id": "SKU0000137", "price_type": "CLEARANCE", "effective_price": D("12.99"),
         "is_clearance": True, "is_on_promo": False, "best_promo_id": None, "active_promo_ids": ["PRM900001"],
         "price_change_flag": True, "days_since_price_change": 0},
        {"store_id": "S0107", "sku_id": "SKU0000137", "price_type": "REGULAR", "effective_price": D("10.00"),
         "is_clearance": False, "is_on_promo": True, "best_promo_id": "PRM900001", "active_promo_ids": ["PRM900001"],
         "price_change_flag": False, "days_since_price_change": 197},
        {"store_id": "S0104", "sku_id": "SKU0000118", "price_type": "MARKDOWN", "effective_price": D("39.99"),
         "is_clearance": False, "is_on_promo": False, "best_promo_id": None, "active_promo_ids": ["PRM900002"],
         "price_change_flag": False, "days_since_price_change": 5},
        {"store_id": "S0107", "sku_id": "SKU0000118", "price_type": "MARKDOWN", "effective_price": D("39.99"),
         "is_clearance": False, "is_on_promo": False, "best_promo_id": None, "active_promo_ids": ["PRM900002"],
         "price_change_flag": False, "days_since_price_change": 5},
    ], order_by=["sku_id", "store_id"])


@pytest.mark.parametrize("promo_type,value,terms,expected_price,on_promo", [
    ("PCT_OFF", "20", {"max_discount_amt": "3.00"}, "17.00", True),
    ("AMT_OFF", "25", {}, "0.01", True),
    ("BOGO", "100", {}, "10.00", True),
    ("BOGO", "50", {"buy_qty": "3", "get_pct_off": "60"}, "16.00", True),
    ("BUNDLE", "0", {"bundle_price": "45.00", "bundle_qty": "3"}, "15.00", True),
    ("BUNDLE", "0", {"bundle_price": "70.00", "bundle_qty": "3"}, "20.00", False),
    ("LOYALTY_MULTIPLIER", "3", {}, "20.00", False),
])
def test_promo_unit_price_rules(spark, promo_type, value, terms, expected_price, on_promo):
    grid = _grid_for(spark, [_price("SKU0000128", "ALL", "REGULAR", "20.00", "2023-07-02")],
                     [_promo("PRM900010", promo_type, value, ["SKU0000128"], stores=["S0104"], terms=terms)])
    row = rows_as_dicts(grid.where("store_id = 'S0104'"))[0]
    assert row["effective_price"] == D(expected_price)
    assert row["is_on_promo"] is on_promo
    assert row["active_promo_ids"] == ["PRM900010"]


def test_channel_and_department_scoped_promotions(spark):
    stores = table_df(spark, Tables.DIM_STORE, [_store("S0104", 104), _store("S0900", 900, store_format="ONLINE_DC")])
    prices = [_price("SKU0000101", "ALL", "REGULAR", "4.99", "2023-07-02"),
              _price("SKU0000104", "ALL", "REGULAR", "3.79", "2023-07-02"),
              _price("SKU0000114", "ALL", "REGULAR", "24.99", "2023-07-02")]
    promos = [_promo("PRM900020", "AMT_OFF", "1", [], channels=["WEB"], terms={"dept_cd": "D10"}),
              _promo("PRM900021", "PCT_OFF", "10", ["SKU0000114"], channels=["STORE"])]
    grid = _grid_for(spark, prices, promos, stores=stores)
    on_promo = sorted((r["store_id"], r["sku_id"], r["best_promo_id"]) for r in
                      rows_as_dicts(grid.where("is_on_promo")))
    assert on_promo == [("S0104", "SKU0000114", "PRM900021"), ("S0900", "SKU0000101", "PRM900020"),
                        ("S0900", "SKU0000104", "PRM900020")]


# ---------------------------------------------------------------------------------------------
# change markers
# ---------------------------------------------------------------------------------------------
GRID_SCHEMA = "sku_id STRING, store_id STRING, calendar_dt DATE, regular_price DECIMAL(18,2), price_type STRING, " \
              "price_start_date DATE"


def _grid_row(cal, regular, price_type="REGULAR", start=day(2023, 7, 2), store="S0104"):
    return {"sku_id": "SKU1", "store_id": store, "calendar_dt": cal, "regular_price": D(regular),
            "price_type": price_type, "price_start_date": start}


def test_flag_price_changes_with_seed_and_in_grid_changes(spark):
    rows = [_grid_row(day(2024, 1, 13), "5.00"), _grid_row(day(2024, 1, 14), "4.50", start=day(2024, 1, 14)),
            _grid_row(day(2024, 1, 15), "4.50", start=day(2024, 1, 14)),
            _grid_row(day(2024, 1, 13), "9.00", store="S0105"), _grid_row(day(2024, 1, 14), "9.00", store="S0105"),
            _grid_row(day(2024, 1, 13), "2.00", "MARKDOWN", start=day(2024, 1, 13), store="S0106")]
    seed = create_df(spark, [
        {"sku_id": "SKU1", "store_id": "S0104", "regular_price": D("5.00"), "price_type": "REGULAR",
         "days_since_price_change": 40, "calendar_dt": "2024-01-12"},
        {"sku_id": "SKU1", "store_id": "S0105", "regular_price": D("8.00"), "price_type": "REGULAR",
         "days_since_price_change": 3, "calendar_dt": "2024-01-12"},
    ], "sku_id STRING, store_id STRING, regular_price DECIMAL(18,2), price_type STRING, "
       "days_since_price_change INT, calendar_dt STRING")
    flagged = rows_as_dicts(ppb.flag_price_changes(create_df(spark, rows, GRID_SCHEMA), seed),
                            order_by=["store_id", "calendar_dt"])
    assert [(r["store_id"], r["calendar_dt"].day, r["price_change_flag"], r["days_since_price_change"])
            for r in flagged] == [
        ("S0104", 13, False, 41), ("S0104", 14, True, 0), ("S0104", 15, False, 1),
        ("S0105", 13, True, 0), ("S0105", 14, False, 1),
        ("S0106", 13, True, 0),
    ]
    without_seed = rows_as_dicts(ppb.flag_price_changes(create_df(spark, rows[:1], GRID_SCHEMA), None))
    assert (without_seed[0]["price_change_flag"], without_seed[0]["days_since_price_change"]) == (False, 195)


# ---------------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------------
class MarkerHdfs(object):
    def __init__(self):
        self.markers = set()

    def exists(self, path):
        return path in self.markers

    def touchz(self, path):
        self.markers.add(path)


def _frames(spark, bridge_rows=None):
    frames = builders.frames_for(spark, (Tables.STG_PRICE_HISTORY, Tables.STG_PROMOTIONS, Tables.DIM_STORE,
                                         Tables.DIM_PRODUCT))
    frames[Tables.BRIDGE_PRICE_PROMO_DAILY] = table_df(spark, Tables.BRIDGE_PRICE_PROMO_DAILY, bridge_rows or [])
    return frames


def test_job_daily_rebuild_window(spark, job_config, run_date):
    job = ppb.PricePromoBridgeJob(spark, job_config, run_date, params={"rebuild_days": "2"})
    captured = stub_job_io(job, _frames(spark))
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    assert result.metrics["window"] == "2024-01-14..2024-01-15"
    written = captured[Tables.BRIDGE_PRICE_PROMO_DAILY]
    from store_analytics.common.schema_registry import column_names
    assert written.columns == column_names(Tables.BRIDGE_PRICE_PROMO_DAILY, include_partitions=True)
    per_day = dict((r["calendar_dt"], r["count"]) for r in rows_as_dicts(written.groupBy("calendar_dt").count()))
    assert per_day == {"2024-01-14": 84, "2024-01-15": 84}
    assert result.metrics["grid_rows"] == 168
    assert result.metrics["grid_duplicate_keys"] == 0
    assert result.metrics["unknown_price_stores"] == 0
    assert captured.calls == [(Tables.BRIDGE_PRICE_PROMO_DAILY, "overwrite", ("calendar_dt",))]


def test_job_seeds_change_markers_from_previous_partition(spark, job_config, run_date):
    seed = [{"product_sk": 13, "sku_id": "SKU0000124", "store_sk": 1, "store_id": "S0101",
             "regular_price": D("89.99"), "effective_price": D("89.99"), "price_type": "REGULAR",
             "active_promo_ids": [], "best_promo_discount_pct": D("0"), "is_on_promo": False, "is_clearance": False,
             "price_change_flag": False, "days_since_price_change": 100, "calendar_dt": "2024-01-14"}]
    job = ppb.PricePromoBridgeJob(spark, job_config, run_date, params={"rebuild_days": "1"})
    captured = stub_job_io(job, _frames(spark, seed))
    job.run(raise_on_failure=True)
    written = captured[Tables.BRIDGE_PRICE_PROMO_DAILY]
    row = rows_as_dicts(written.where("store_id = 'S0101' AND sku_id = 'SKU0000124'"))[0]
    assert (row["price_change_flag"], row["days_since_price_change"]) == (True, 0)
    other = rows_as_dicts(written.where("store_id = 'S0102' AND sku_id = 'SKU0000124'"))[0]
    assert (other["price_change_flag"], other["days_since_price_change"]) == (False, 50)


def test_job_backfill_marks_and_skips_chunks(spark, job_config, run_date):
    params = {"mode": "backfill", "start_date": "2024-01-12", "end_date": "2024-01-15", "chunk_days": "2"}
    job = ppb.PricePromoBridgeJob(spark, job_config, run_date, params=params)
    job.hdfs = MarkerHdfs()
    captured = stub_job_io(job, _frames(spark))
    result = job.run(raise_on_failure=True)
    assert result.metrics["chunks_processed"] == 2
    assert len(captured.calls) == 2
    assert sorted(m.rsplit("/", 1)[1] for m in job.hdfs.markers) == ["20240112_20240113.done",
                                                                     "20240114_20240115.done"]
    resumed = ppb.PricePromoBridgeJob(spark, job_config, run_date, params=dict(params, resume="true"))
    resumed.hdfs = job.hdfs
    captured = stub_job_io(resumed, _frames(spark))
    result = resumed.run(raise_on_failure=True)
    assert result.metrics["chunks_skipped"] == 2 and not captured.calls


def test_job_validation_and_parameters(spark, job_config, run_date):
    with pytest.raises(ConfigError):
        ppb.PricePromoBridgeJob(spark, job_config, run_date, params={"rebuild_days": "0"})
    with pytest.raises(ConfigError):
        ppb.PricePromoBridgeJob(spark, job_config, run_date, params={"mode": "backfill"}).chunk_plan()
    job = ppb.PricePromoBridgeJob(spark, job_config, run_date)
    assert job.chunk_plan() == [(day(2023, 12, 19), RUN_DAY)]
    counts = {"duplicate_keys": 1, "above_regular": 0, "non_positive": 0, "missing_regular": 0, "unknown_product": 0}
    with pytest.raises(DataQualityError) as err:
        job.validate(counts, RUN_DAY, RUN_DAY)
    assert err.value.rule_id == "BPP_UNIQUE_KEY"
    counts.update(duplicate_keys=0, above_regular=2)
    with pytest.raises(DataQualityError):
        job.validate(counts, RUN_DAY, RUN_DAY)
