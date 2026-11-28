"""Unit tests for features/basket_affinity.py (BasketAffinityJob and its building blocks).

The sample period is FY2023P11 (2023-11-26 .. 2023-12-30).  Baskets at store S0101 (cluster 1
in FY2023P10, re-assigned to 4 in FY2023P12) - hand-computed counts per cluster:

    T1 101,104   T2 101,104   T3 101,104,107   T4 107,114   T5 107,114   T6 114,116
    -> 6 baskets; item counts 101:3 104:3 107:3 114:3 116:1
       pairs (101,104):3 (101,107):1 (104,107):1 (107,114):2 (114,116):1

plus filtered transactions (pharmacy only partner, single line, return) and one web order
fulfilled by S0900 (cluster -1).
"""
import datetime

import pytest
from pyspark.sql import functions as F

from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.features import basket_affinity as ba
from store_analytics.features.basket_affinity import BasketAffinityJob

from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.spark

SALE_DT = "2023-12-20"
P11 = "FY2023P11"

PRODUCTS = [
    {"product_sk": 1, "sku_id": "SKU0000101", "dept_cd": "D10", "category_cd": "C1010", "is_current": True},
    {"product_sk": 2, "sku_id": "SKU0000104", "dept_cd": "D10", "category_cd": "C1020", "is_current": True},
    {"product_sk": 3, "sku_id": "SKU0000107", "dept_cd": "D10", "category_cd": "C1030", "is_current": True},
    {"product_sk": 5, "sku_id": "SKU0000114", "dept_cd": "D20", "category_cd": "C2010", "is_current": True},
    {"product_sk": 6, "sku_id": "SKU0000116", "dept_cd": "D20", "category_cd": "C2020", "is_current": True},
    {"product_sk": 12, "sku_id": "SKU0000141", "dept_cd": "D80", "category_cd": "C8020", "is_current": True},
]

BASKETS = [
    ("TS01012023122000001", "S0101", "STORE", ["SKU0000101", "SKU0000104"]),
    ("TS01012023122000002", "S0101", "STORE", ["SKU0000101", "SKU0000104"]),
    ("TS01012023122000003", "S0101", "STORE", ["SKU0000101", "SKU0000104", "SKU0000107"]),
    ("TS01012023122000004", "S0101", "STORE", ["SKU0000107", "SKU0000114"]),
    ("TS01012023122000005", "S0101", "STORE", ["SKU0000107", "SKU0000114"]),
    ("TS01012023122000006", "S0101", "STORE", ["SKU0000114", "SKU0000116"]),
    # pharmacy partner only -> one eligible sku, no basket
    ("TS01012023122000007", "S0101", "STORE", ["SKU0000101", "SKU0000141"]),
    # web order fulfilled by the online DC, never clustered
    ("W0000012345", "S0900", "WEB", ["SKU0000101", "SKU0000104"]),
]


def _sku(code):
    return "SKU0000%s" % code


def sales_lines(sale_dt=SALE_DT, extra=()):
    rows = []
    for txn_id, store_id, channel, skus in BASKETS:
        for line_nbr, sku in enumerate(skus, start=1):
            rows.append({"txn_id": txn_id, "line_nbr": line_nbr, "store_id": store_id, "channel": channel,
                         "sku_id": sku, "qty": 1, "is_return": False, "sale_dt": sale_dt})
    # the same sku twice in one basket counts once
    rows.append({"txn_id": "TS01012023122000001", "line_nbr": 9, "store_id": "S0101", "channel": "STORE",
                 "sku_id": "SKU0000101", "qty": 2, "is_return": False, "sale_dt": sale_dt})
    # single-line transaction
    rows.append({"txn_id": "TS01012023122000008", "line_nbr": 1, "store_id": "S0101", "channel": "STORE",
                 "sku_id": "SKU0000101", "qty": 1, "is_return": False, "sale_dt": sale_dt})
    # return transaction
    for line_nbr, sku in enumerate(["SKU0000101", "SKU0000114"], start=1):
        rows.append({"txn_id": "TS01012023122000009", "line_nbr": line_nbr, "store_id": "S0101",
                     "channel": "STORE", "sku_id": sku, "qty": -1, "is_return": True, "sale_dt": sale_dt})
    rows.extend(extra)
    return rows


def sales_txns(lines):
    txns = {}
    for line in lines:
        entry = txns.setdefault(line["txn_id"], {"txn_id": line["txn_id"], "line_count": 0,
                                                 "is_return_txn": False, "sale_dt": line["sale_dt"]})
        entry["line_count"] += 1
        entry["is_return_txn"] = entry["is_return_txn"] or line["is_return"]
    return list(txns.values())


CLUSTERS = [
    {"store_id": "S0101", "store_cluster_id": 1, "fiscal_period_id": "FY2023P10"},
    {"store_id": "S0101", "store_cluster_id": 4, "fiscal_period_id": "FY2023P12"},
    {"store_id": "S0102", "store_cluster_id": 2, "fiscal_period_id": "FY2023P12"},
]


@pytest.fixture
def products_df(spark):
    return table_df(spark, Tables.V_PRODUCT_CURRENT, PRODUCTS)


@pytest.fixture
def lines_df(spark):
    return table_df(spark, Tables.FACT_SALES_LINE, sales_lines())


@pytest.fixture
def txns_df(spark):
    return table_df(spark, Tables.FACT_SALES_TXN, sales_txns(sales_lines()))


def _baskets(spark, lines_df, txns_df, products_df):
    products = ba.eligible_products(products_df)
    baskets = ba.build_baskets(lines_df, products, txn_keys_df=ba.multi_item_transactions(txns_df, 2),
                               min_size=2, max_size=40, period_id=P11)
    clusters = ba.resolve_store_clusters(spark, table_df(spark, Tables.FEAT_STORE_PERFORMANCE, CLUSTERS), [P11])
    return ba.attach_store_clusters(baskets, clusters)


# -------------------------------------------------------------------------------------------
# calendar
# -------------------------------------------------------------------------------------------
def test_rolling_windows_end_with_last_completed_period():
    windows = ba.rolling_period_windows(datetime.date(2024, 1, 15), 13)
    assert len(windows) == 13
    assert windows[-1] == ba.PeriodWindow(P11, datetime.date(2023, 11, 26), datetime.date(2023, 12, 30))
    assert windows[0].period_id == "FY2022P11"
    assert [w.start for w in windows] == sorted(w.start for w in windows)


def test_backfill_windows_cover_whole_periods():
    windows = ba.backfill_period_windows(datetime.date(2023, 12, 1), datetime.date(2024, 1, 5))
    assert [w.period_id for w in windows] == [P11, "FY2023P12"]
    assert windows[0].start == datetime.date(2023, 11, 26)
    assert windows[-1].end == datetime.date(2024, 2, 3)


def test_group_passes_and_calendar_frame(spark):
    windows = ba.backfill_period_windows(datetime.date(2023, 10, 29), datetime.date(2024, 2, 3))
    passes = ba.group_passes(windows, 2)
    assert [[w.period_id for w in p] for p in passes] == [["FY2023P10", P11], ["FY2023P12"]]
    calendar = ba.fiscal_calendar_frame(spark, passes[0])
    counts = dict((r["period_id"], r["n"]) for r in calendar.groupBy("period_id").agg(F.count("*").alias("n"))
                  .collect())
    assert counts == {"FY2023P10": 28, P11: 35}


# -------------------------------------------------------------------------------------------
# baskets and clusters
# -------------------------------------------------------------------------------------------
def test_eligible_products_excludes_pharmacy(products_df):
    skus = sorted(r["sku_id"] for r in ba.eligible_products(products_df).collect())
    assert "SKU0000141" not in skus
    assert len(skus) == 5


def test_build_baskets_filters_and_sorts(spark, lines_df, txns_df, products_df):
    baskets = _baskets(spark, lines_df, txns_df, products_df)
    rows = dict((r["txn_id"], r) for r in rows_as_dicts(baskets))
    assert sorted(rows) == ["TS01012023122000001", "TS01012023122000002", "TS01012023122000003",
                            "TS01012023122000004", "TS01012023122000005", "TS01012023122000006", "W0000012345"]
    assert rows["TS01012023122000001"]["items"] == ["SKU0000101", "SKU0000104"]
    assert rows["TS01012023122000003"]["basket_size"] == 3
    assert rows["TS01012023122000003"]["period_id"] == P11
    assert rows["TS01012023122000001"]["store_cluster_id"] == 1
    assert rows["W0000012345"]["store_cluster_id"] == ba.UNCLUSTERED


def test_build_baskets_respects_max_size(spark, lines_df, products_df):
    baskets = ba.build_baskets(lines_df, ba.eligible_products(products_df), min_size=2, max_size=2,
                               period_id=P11)
    assert "TS01012023122000003" not in [r["txn_id"] for r in baskets.collect()]


def test_build_baskets_with_calendar(spark, lines_df, products_df):
    windows = ba.backfill_period_windows(datetime.date(2023, 12, 1), datetime.date(2023, 12, 2))
    calendar = ba.fiscal_calendar_frame(spark, windows)
    baskets = ba.build_baskets(lines_df, ba.eligible_products(products_df), calendar_df=calendar)
    assert set(r["period_id"] for r in baskets.collect()) == {P11}
    with pytest.raises(ValueError):
        ba.build_baskets(lines_df, ba.eligible_products(products_df))


def test_resolve_store_clusters_prefers_latest_before_then_first_after(spark):
    assignments = table_df(spark, Tables.FEAT_STORE_PERFORMANCE, CLUSTERS)
    resolved = ba.resolve_store_clusters(spark, assignments, ["FY2023P09", P11, "FY2023P12"])
    got = dict(((r["store_id"], r["period_id"]), r["store_cluster_id"]) for r in resolved.collect())
    assert got[("S0101", "FY2023P09")] == 1          # nothing before -> first after
    assert got[("S0101", P11)] == 1                  # latest at or before
    assert got[("S0101", "FY2023P12")] == 4
    assert got[("S0102", P11)] == 2
    assert ("S0900", P11) not in got


# -------------------------------------------------------------------------------------------
# counts and pairs
# -------------------------------------------------------------------------------------------
def test_count_item_support(spark, lines_df, txns_df, products_df):
    item_counts, totals = ba.count_item_support(_baskets(spark, lines_df, txns_df, products_df))
    counts = dict(((r["store_cluster_id"], r["sku_id"]), r["txn_count"]) for r in item_counts.collect())
    assert counts[(1, "SKU0000101")] == 3
    assert counts[(1, "SKU0000116")] == 1
    assert counts[(-1, "SKU0000104")] == 1
    total = dict((r["store_cluster_id"], (r["total_txn_count"], r["candidate_pairs"])) for r in totals.collect())
    assert total[1] == (6, 8)                         # 5 baskets of 2 skus + 1 of 3
    assert total[-1] == (1, 1)


def test_identify_hot_skus(spark, lines_df, txns_df, products_df):
    item_counts, totals = ba.count_item_support(_baskets(spark, lines_df, txns_df, products_df))
    hot = ba.identify_hot_skus(item_counts, totals, 0.4).where(F.col("store_cluster_id") == 1)
    assert sorted(r["sku_id"] for r in hot.collect()) == ["SKU0000101", "SKU0000104", "SKU0000107", "SKU0000114"]


def _final_pairs(partials):
    return dict(((r["store_cluster_id"], r["sku_a"], r["sku_b"]), r["pair_txn_count"])
                for r in ba.aggregate_pair_counts(partials).collect())


def test_generate_pairs_salting_does_not_change_counts(spark, lines_df, txns_df, products_df):
    baskets = _baskets(spark, lines_df, txns_df, products_df)
    unsalted = ba.generate_pairs(baskets, salt_buckets=1)
    salted = ba.generate_pairs(baskets, hot_sku_threshold=0.3, salt_buckets=8)
    assert set(r["salt"] for r in unsalted.collect()) == {0}
    assert max(r["salt"] for r in salted.collect()) < 8
    expected = {(1, "SKU0000101", "SKU0000104"): 3, (1, "SKU0000101", "SKU0000107"): 1,
                (1, "SKU0000104", "SKU0000107"): 1, (1, "SKU0000107", "SKU0000114"): 2,
                (1, "SKU0000114", "SKU0000116"): 1, (-1, "SKU0000101", "SKU0000104"): 1}
    assert _final_pairs(unsalted) == expected
    assert _final_pairs(salted) == expected


def test_generate_pairs_accepts_plain_sales_lines(spark, lines_df):
    sample = lines_df.where(~F.col("is_return"))
    partials = ba.generate_pairs(sample, hot_sku_threshold=0.005, salt_buckets=4)
    counts = ba.aggregate_pair_counts(partials)
    assert set(counts.columns) == {"sku_a", "sku_b", "pair_txn_count"}
    rows = dict(((r["sku_a"], r["sku_b"]), r["pair_txn_count"]) for r in counts.collect())
    assert rows[("SKU0000101", "SKU0000104")] == 4   # no store clusters here: S0900 order included
    assert rows[("SKU0000101", "SKU0000141")] == 1   # no product filter on the ad-hoc path
    assert all(a < b for a, b in rows)


def test_generate_pairs_rejects_bad_salt(spark, lines_df):
    with pytest.raises(ValueError):
        ba.generate_pairs(lines_df, salt_buckets=0)


def test_aggregate_pair_counts_threshold(spark):
    partials = create_df(spark, [
        {"store_cluster_id": 1, "sku_a": "A", "sku_b": "B", "salt": 0, "partial_txn_count": 2},
        {"store_cluster_id": 1, "sku_a": "A", "sku_b": "B", "salt": 3, "partial_txn_count": 1},
        {"store_cluster_id": 1, "sku_a": "A", "sku_b": "C", "salt": 0, "partial_txn_count": 2},
    ], "store_cluster_id INT, sku_a STRING, sku_b STRING, salt INT, partial_txn_count BIGINT")
    counts = ba.aggregate_pair_counts(partials, min_pair_txn_count=3)
    assert [(r["sku_a"], r["sku_b"], r["pair_txn_count"]) for r in counts.collect()] == [("A", "B", 3)]


def test_direct_pairs_both_directions(spark):
    pairs = create_df(spark, [{"sku_a": "A", "sku_b": "B", "pair_txn_count": 5}],
                      "sku_a STRING, sku_b STRING, pair_txn_count BIGINT")
    rows = sorted((r["antecedent_sku"], r["consequent_sku"], r["pair_txn_count"])
                  for r in ba.direct_pairs(pairs).collect())
    assert rows == [("A", "B", 5), ("B", "A", 5)]


# -------------------------------------------------------------------------------------------
# metrics
# -------------------------------------------------------------------------------------------
def test_compute_affinity_metrics_from_counts(spark, lines_df, txns_df, products_df):
    baskets = _baskets(spark, lines_df, txns_df, products_df)
    item_counts, totals = ba.count_item_support(baskets)
    pairs = ba.aggregate_pair_counts(ba.generate_pairs(baskets, salt_buckets=1))
    metrics = ba.compute_affinity_metrics(pairs, item_counts, totals).where(F.col("store_cluster_id") == 1)
    got = dict(((r["antecedent_sku"], r["consequent_sku"]), r) for r in metrics.collect())
    assert len(got) == 10
    milk = got[(_sku(101), _sku(104))]
    assert milk["support"] == pytest.approx(0.5)
    assert milk["confidence"] == pytest.approx(1.0)
    assert milk["lift"] == pytest.approx(2.0)
    assert milk["conviction"] is None
    bread = got[(_sku(107), _sku(114))]
    assert bread["confidence"] == pytest.approx(2.0 / 3)
    assert bread["lift"] == pytest.approx(4.0 / 3)
    assert bread["conviction"] == pytest.approx(1.5)
    sheets = got[(_sku(114), _sku(116))]
    assert sheets["lift"] == pytest.approx(2.0)
    assert sheets["conviction"] == pytest.approx((1 - 1.0 / 6) / (1 - 1.0 / 3))


def test_compute_affinity_metrics_on_directed_rows_replaces_metrics(spark):
    directed = create_df(spark, [
        {"antecedent_sku": "A", "consequent_sku": "B", "store_cluster_id": 0, "pair_txn_count": 40,
         "antecedent_txn_count": 100, "consequent_txn_count": 200, "total_txn_count": 1000, "lift": -1.0},
        {"antecedent_sku": "C", "consequent_sku": "D", "store_cluster_id": 0, "pair_txn_count": 10,
         "antecedent_txn_count": 10, "consequent_txn_count": 0, "total_txn_count": 1000, "lift": -1.0},
    ], "antecedent_sku STRING, consequent_sku STRING, store_cluster_id INT, pair_txn_count BIGINT, "
       "antecedent_txn_count BIGINT, consequent_txn_count BIGINT, total_txn_count BIGINT, lift DOUBLE")
    rows = dict((r["antecedent_sku"], r) for r in ba.compute_affinity_metrics(directed).collect())
    assert rows["A"]["support"] == pytest.approx(0.04)
    assert rows["A"]["confidence"] == pytest.approx(0.4)
    assert rows["A"]["lift"] == pytest.approx(2.0)
    assert rows["A"]["conviction"] == pytest.approx(0.8 / 0.6)
    assert rows["C"]["lift"] is None                  # consequent support 0
    assert rows["C"]["conviction"] is None


def test_compute_affinity_metrics_requires_totals(spark):
    pairs = create_df(spark, [{"sku_a": "A", "sku_b": "B", "pair_txn_count": 1}],
                      "sku_a STRING, sku_b STRING, pair_txn_count BIGINT")
    with pytest.raises(ValueError):
        ba.compute_affinity_metrics(pairs, item_counts_df=pairs)


def _ranked_frame(spark):
    return create_df(spark, [
        {"period_id": P11, "store_cluster_id": 1, "antecedent_sku": "A", "consequent_sku": "B", "lift": 3.0,
         "confidence": 0.2, "pair_txn_count": 30},
        {"period_id": P11, "store_cluster_id": 1, "antecedent_sku": "A", "consequent_sku": "C", "lift": 3.0,
         "confidence": 0.5, "pair_txn_count": 30},
        {"period_id": P11, "store_cluster_id": 1, "antecedent_sku": "A", "consequent_sku": "D", "lift": 0.8,
         "confidence": 0.9, "pair_txn_count": 30},
        {"period_id": P11, "store_cluster_id": 2, "antecedent_sku": "A", "consequent_sku": "E", "lift": 1.1,
         "confidence": 0.1, "pair_txn_count": 5},
    ], "period_id STRING, store_cluster_id INT, antecedent_sku STRING, consequent_sku STRING, lift DOUBLE, "
       "confidence DOUBLE, pair_txn_count BIGINT")


def test_top_n_per_antecedent_orders_by_lift_then_confidence(spark):
    ranked = ba.top_n_per_antecedent(_ranked_frame(spark), 2, rank_col="rec_rank")
    rows = sorted((r["store_cluster_id"], r["rec_rank"], r["consequent_sku"]) for r in ranked.collect())
    assert rows == [(1, 1, "C"), (1, 2, "B"), (2, 1, "E")]
    assert "_consequent_rank" not in ba.top_n_per_antecedent(_ranked_frame(spark), 1).columns
    with pytest.raises(ValueError):
        ba.top_n_per_antecedent(_ranked_frame(spark), 0)


def test_prune_pairs(spark):
    pruned = ba.prune_pairs(_ranked_frame(spark), min_pair_txn_count=10, min_lift=1.0, max_consequents=1)
    assert [(r["store_cluster_id"], r["consequent_sku"]) for r in pruned.collect()] == [(1, "C")]


def test_estimate_pair_volume_and_runtime(spark, lines_df, txns_df, products_df):
    volume = ba.estimate_pair_volume(_baskets(spark, lines_df, txns_df, products_df))
    assert volume["baskets"] == 7
    assert volume["candidate_pairs"] == 9
    assert volume["max_basket_size"] == 3
    assert ba.estimate_runtime_hours(50000000000, 2000000000) == 25.0
    assert ba.estimate_runtime_hours(10, 0) is None
    assert ba.candidate_pairs_for_size(40) == 780


def test_validate_affinity_frame_flags_inconsistent_counts(spark):
    frame = create_df(spark, [
        {"antecedent_sku": "A", "consequent_sku": "B", "antecedent_category_cd": "C1010",
         "consequent_category_cd": "C1020", "pair_txn_count": 5, "antecedent_txn_count": 4,
         "consequent_txn_count": 10, "total_txn_count": 100, "support": 0.05, "confidence": 1.25, "lift": 12.5},
    ], "antecedent_sku STRING, consequent_sku STRING, antecedent_category_cd STRING, consequent_category_cd STRING, "
       "pair_txn_count BIGINT, antecedent_txn_count BIGINT, consequent_txn_count BIGINT, total_txn_count BIGINT, "
       "support DOUBLE, confidence DOUBLE, lift DOUBLE")
    result = ba.validate_affinity_frame(frame)
    assert result["pair_le_antecedent"] == 1
    assert result["confidence_in_range"] == 1
    assert result["support_in_range"] == 0
    assert result["_rows"] == 1


def test_pair_stability(spark):
    schema = ("store_cluster_id INT, antecedent_sku STRING, consequent_sku STRING, lift DOUBLE, "
              "pair_txn_count BIGINT")
    current = create_df(spark, [
        {"store_cluster_id": 1, "antecedent_sku": "A", "consequent_sku": "B", "lift": 5.0, "pair_txn_count": 500},
        {"store_cluster_id": 1, "antecedent_sku": "A", "consequent_sku": "C", "lift": 4.0, "pair_txn_count": 500},
    ], schema)
    previous = create_df(spark, [
        {"store_cluster_id": 1, "antecedent_sku": "A", "consequent_sku": "B", "lift": 6.0, "pair_txn_count": 400},
    ], schema)
    assert ba.pair_stability(current, previous, top_pct=100, min_pair_txn_count=100) == (2, 1, 50.0)
    assert ba.pair_stability(current.limit(0), previous, top_pct=100)[2] is None


# -------------------------------------------------------------------------------------------
# job
# -------------------------------------------------------------------------------------------
def test_job_metadata_is_static():
    assert BasketAffinityJob.job_name == "feat_basket_affinity"
    assert BasketAffinityJob.pipeline == "market_basket"
    assert BasketAffinityJob.output_tables == (Tables.FEAT_BASKET_AFFINITY_PAIRS,)
    assert Tables.FACT_SALES_LINE in BasketAffinityJob.input_tables
    assert BasketAffinityJob.spark_profile == "heavy"


def _existing_partitions(spark, period_ids):
    return table_df(spark, Tables.FEAT_BASKET_AFFINITY_PAIRS, [{"period_id": p} for p in period_ids])


def _job(spark, job_config, run_date, params, existing=()):
    base = {"min_pair_txn_count": "1", "max_consequents": "10"}
    base.update(params)
    job = BasketAffinityJob(spark, job_config, run_date, params=base)
    lines = sales_lines()
    captured = stub_job_io(job, {
        Tables.FACT_SALES_LINE: table_df(spark, Tables.FACT_SALES_LINE, lines),
        Tables.FACT_SALES_TXN: table_df(spark, Tables.FACT_SALES_TXN, sales_txns(lines)),
        Tables.V_PRODUCT_CURRENT: table_df(spark, Tables.V_PRODUCT_CURRENT, PRODUCTS),
        Tables.FEAT_STORE_PERFORMANCE: table_df(spark, Tables.FEAT_STORE_PERFORMANCE, CLUSTERS),
        Tables.FEAT_BASKET_AFFINITY_PAIRS: _existing_partitions(spark, existing),
    })
    return job, captured


def test_job_rolling_recomputes_latest_period_in_late_window(spark, job_config):
    run_date = datetime.date(2024, 1, 3)
    windows = ba.rolling_period_windows(run_date, 13)
    job, captured = _job(spark, job_config, run_date, {}, existing=[w.period_id for w in windows])
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    out = captured[Tables.FEAT_BASKET_AFFINITY_PAIRS]
    assert out.columns == list(ba.OUTPUT_COLUMNS)
    rows = rows_as_dicts(out, order_by=["store_cluster_id", "antecedent_sku", "consequent_sku"])
    assert set(r["period_id"] for r in rows) == {P11}
    keys = [(r["store_cluster_id"], r["antecedent_sku"][-3:], r["consequent_sku"][-3:]) for r in rows]
    assert keys == [(-1, "101", "104"), (-1, "104", "101"),
                    (1, "101", "104"), (1, "104", "101"), (1, "107", "114"), (1, "114", "107"),
                    (1, "114", "116"), (1, "116", "114")]
    first = rows[2]
    assert first["antecedent_category_cd"] == "C1010" and first["consequent_category_cd"] == "C1020"
    assert first["total_txn_count"] == 6 and first["pair_txn_count"] == 3
    assert result.metrics["mode"] == "rolling"
    assert result.metrics["periods_written"] == 1
    assert result.metrics["late_window_recompute"] is True
    assert result.metrics["%s.baskets" % P11] == 7
    assert result.metrics["%s.pair_rows" % P11] == 8


def test_job_rolling_skips_when_window_complete(spark, job_config, run_date):
    windows = ba.rolling_period_windows(run_date, 13)
    job, captured = _job(spark, job_config, run_date, {}, existing=[w.period_id for w in windows])
    result = job.run(raise_on_failure=True)
    assert result.status == "SKIPPED"
    assert Tables.FEAT_BASKET_AFFINITY_PAIRS not in captured


def test_job_backfill_resume_and_empty_periods(spark, job_config, run_date):
    params = {"mode": "backfill", "start_date": "2023-10-29", "end_date": "2024-02-03", "resume": "true",
              "periods_per_pass": "2", "collect_summary": "false", "stability_check": "false"}
    job, captured = _job(spark, job_config, run_date, params, existing=["FY2023P12"])
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    assert result.metrics["periods_requested"] == 2   # P12 already built
    out = captured[Tables.FEAT_BASKET_AFFINITY_PAIRS]
    assert set(r["period_id"] for r in out.collect()) == {P11}
    assert out.count() == 8


def test_job_backfill_requires_dates(spark, job_config, run_date):
    job, _ = _job(spark, job_config, run_date, {"mode": "backfill"})
    with pytest.raises(ConfigError):
        job.run(raise_on_failure=True)


def test_job_unknown_mode(spark, job_config, run_date):
    job, _ = _job(spark, job_config, run_date, {"mode": "weekly"})
    with pytest.raises(ConfigError):
        job.run(raise_on_failure=True)


def test_job_volume_guard_stops_before_pairs(spark, job_config, run_date):
    params = {"mode": "backfill", "start_date": "2023-12-01", "end_date": "2023-12-02",
              "max_candidate_pairs_per_period": "5"}
    job, captured = _job(spark, job_config, run_date, params)
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)
    assert Tables.FEAT_BASKET_AFFINITY_PAIRS not in captured


def test_job_plan_only_writes_nothing(spark, job_config, run_date):
    params = {"mode": "backfill", "start_date": "2023-12-01", "end_date": "2023-12-02", "plan_only": "true"}
    job, captured = _job(spark, job_config, run_date, params)
    result = job.run(raise_on_failure=True)
    assert result.metrics["plan_only"] is True
    assert result.metrics["%s.candidate_pairs" % P11] == 9
    assert Tables.FEAT_BASKET_AFFINITY_PAIRS not in captured


def test_settings_precedence(spark, job_config, run_date):
    job = BasketAffinityJob(spark, job_config, run_date, params={"salt_buckets": "4"})
    assert job.setting("salt_buckets", int) == 4                       # --param
    assert job.setting("min_pair_txn_count", int) == 25                # heavy_jobs.yaml params
    assert job.setting("rolling_periods", int) == 13                   # DEFAULTS
    assert job.setting("excluded_departments", list) == ["D80"]
    assert job.basket_size_limits() == (2, 40)
