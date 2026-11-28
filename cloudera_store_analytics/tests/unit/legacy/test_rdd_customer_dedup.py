"""Tests for store_analytics.legacy.rdd_customer_dedup (fuzzy customer matching on RDDs)."""
import datetime

import pytest

from store_analytics.legacy import rdd_customer_dedup as dedup


# ---------------------------------------------------------------------------------------
# pure python similarity helpers
# ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("left,right,expected", [
    ("MARTHA", "MARHTA", 0.9611),
    ("DWAYNE", "DUANE", 0.84),
    ("DIXON", "DICKSONX", 0.8133),
    ("CRATE", "TRACE", 0.7333),
])
def test_jaro_winkler_reference_values(left, right, expected):
    assert dedup.jaro_winkler(left, right) == pytest.approx(expected, abs=1e-4)


def test_jaro_winkler_is_symmetric_and_case_insensitive():
    assert dedup.jaro_winkler("testerson", "TESERSON") == pytest.approx(dedup.jaro_winkler("Teserson", "Testerson"))
    assert dedup.jaro_winkler(" Ava ", "AVA") == 1.0


@pytest.mark.parametrize("left,right", [(None, "AVA"), ("AVA", None), ("", "AVA"), ("  ", "  "), (None, None)])
def test_jaro_winkler_missing_values_score_zero(left, right):
    assert dedup.jaro_winkler(left, right) == 0.0


def test_jaro_winkler_prefix_boost_is_capped_at_four_characters():
    plain = dedup.jaro("SAMPLETON", "SAMPLEKIN")
    boosted = dedup.jaro_winkler("SAMPLETON", "SAMPLEKIN")
    assert boosted == pytest.approx(plain + 4 * 0.1 * (1 - plain))


def test_jaro_of_completely_different_strings():
    assert dedup.jaro("ABC", "XYZ") == 0.0


@pytest.mark.parametrize("name,code", [("Robert", "R163"), ("Rupert", "R163"), ("Ashcraft", "A261"),
                                       ("Tymczak", "T522"), ("Testerson", "T236"), ("", "")])
def test_soundex(name, code):
    assert dedup.soundex(name) == code


def test_normalize_token_strips_accents_and_punctuation():
    assert dedup.normalize_token(u"Zoë  O'Sample-ton") == "ZOE O SAMPLE TON"
    assert dedup.normalize_token(None) == ""


def test_blocking_key_uses_postal_area_and_last_name_initial():
    assert dedup.blocking_key({"last_name": "Testerson", "postal_cd": "98101-2201"}) == "98101|T"
    # Canadian postal codes block on the forward sortation area
    assert dedup.blocking_key({"last_name": "Sampleton", "postal_cd": "V6B 1A1"}) == "V6B|S"
    assert dedup.blocking_key({"first_name": None, "last_name": None, "postal_cd": None}) == "~"


def test_record_similarity_weights_and_exact_hash_match():
    a = {"first_name": "Ava", "last_name": "Testerson", "postal_cd": "98101"}
    b = {"first_name": "Ava", "last_name": "Teserson", "postal_cd": "98101"}
    c = {"first_name": "Noah", "last_name": "Sampleton", "postal_cd": "98101"}
    assert dedup.record_similarity(a, b) > 0.95
    assert dedup.record_similarity(a, c) < 0.8
    assert dedup.record_similarity(dict(c, email_hash="ab12"), dict(a, email_hash="ab12")) == 1.0


def test_choose_survivor_prefers_recent_then_complete():
    old = {"customer_ref": "CRM00000001", "cdc_ts": "2023-05-01 10:00:00", "email_hash": "x", "phone_hash": "y"}
    new = {"customer_ref": "CRM00000002", "cdc_ts": "2024-01-10 09:00:00", "email_hash": None, "phone_hash": None}
    assert dedup.choose_survivor([old, new]) is new
    same_time = dict(new, cdc_ts=old["cdc_ts"])
    assert dedup.choose_survivor([same_time, old]) is old


def test_cluster_block_links_transitively():
    records = [
        {"customer_ref": "CRM00000011", "first_name": "Ava", "last_name": "Testerson", "postal_cd": "98101"},
        {"customer_ref": "CRM00000012", "first_name": "Ava", "last_name": "Testersen", "postal_cd": "98101"},
        {"customer_ref": "CRM00000013", "first_name": "Ava", "last_name": "Testersan", "postal_cd": "98101"},
        {"customer_ref": "CRM00000014", "first_name": "Tom", "last_name": "Trialman", "postal_cd": "98101"},
    ]
    clusters = dedup.cluster_block("98101|T", records)
    sizes = sorted(len(members) for _, _, members in clusters)
    assert sizes == [1, 3]
    for cluster_id, score, members in clusters:
        assert cluster_id.startswith("DUP-") and len(cluster_id) == 20
        assert 0.88 <= score <= 1.0


def test_oversized_block_is_split_by_soundex():
    records = [{"customer_ref": "CRM%08d" % i, "first_name": "Ava", "last_name": "Testerson", "postal_cd": "98101"}
               for i in range(3)]
    records.append({"customer_ref": "CRM00000099", "first_name": "Ava", "last_name": "Tymczak", "postal_cd": "98101"})
    clusters = dedup.cluster_block("98101|T", records, max_block_size=2)
    # 3 identical Testersons exceed the limit even after the Soundex split: left uncompared
    assert sorted(len(m) for _, _, m in clusters) == [1, 1, 1, 1]
    clusters = dedup.cluster_block("98101|T", records, max_block_size=3)
    assert sorted(len(m) for _, _, m in clusters) == [1, 3]


@pytest.mark.parametrize("key_fields,threshold", [((), 0.9), (("first_name",), 0.0), (("first_name",), 1.5)])
def test_invalid_arguments_are_rejected(key_fields, threshold):
    with pytest.raises(ValueError):
        dedup.fuzzy_dedup_customers_rdd(None, key_fields=key_fields, threshold=threshold)


def test_as_record_rejects_other_types():
    with pytest.raises(TypeError):
        dedup.as_record(("Ava", "Testerson"))


# ---------------------------------------------------------------------------------------
# RDD pipeline
# ---------------------------------------------------------------------------------------
CUSTOMERS = [
    {"customer_ref": "CRM00000101", "loyalty_id": "L000000101", "first_name": "Ava", "last_name": "Testerson",
     "postal_cd": "98101", "email_hash": None, "cdc_ts": datetime.datetime(2023, 6, 1, 8, 0, 0)},
    {"customer_ref": "CRM00000102", "loyalty_id": None, "first_name": "Ava", "last_name": "Teserson",
     "postal_cd": "98101", "email_hash": "e1f0", "cdc_ts": datetime.datetime(2024, 1, 12, 14, 30, 0)},
    {"customer_ref": "CRM00000103", "loyalty_id": "L000000103", "first_name": "Noah", "last_name": "Sampleton",
     "postal_cd": "73301", "email_hash": "aa77", "cdc_ts": datetime.datetime(2023, 11, 2, 9, 0, 0)},
    {"customer_ref": "CRM00000104", "loyalty_id": "L000000104", "first_name": "Noa", "last_name": "Sampleton",
     "postal_cd": "73301", "email_hash": None, "cdc_ts": datetime.datetime(2022, 3, 4, 9, 0, 0)},
    {"customer_ref": "CRM00000105", "loyalty_id": "L000000105", "first_name": "Mia", "last_name": "Fixturely",
     "postal_cd": "V6B 1A1", "email_hash": "c0de", "cdc_ts": datetime.datetime(2023, 1, 9, 9, 0, 0)},
]


@pytest.mark.spark
def test_fuzzy_dedup_returns_one_survivor_per_cluster(spark):
    rdd = spark.sparkContext.parallelize(CUSTOMERS, 2)
    survivors = sorted(dedup.fuzzy_dedup_customers_rdd(rdd).collect(), key=lambda r: r["customer_ref"])
    assert [s["customer_ref"] for s in survivors] == ["CRM00000102", "CRM00000103", "CRM00000105"]
    ava = survivors[0]
    assert ava["dedup_cluster_size"] == 2
    assert ava["dedup_merged_refs"] == ["CRM00000101", "CRM00000102"]
    # the newer record survives, the missing loyalty id comes from the merged record
    assert ava["loyalty_id"] == "L000000101"
    assert ava["email_hash"] == "e1f0"
    assert 0.88 <= ava["dedup_match_score"] < 1.0
    assert survivors[2]["dedup_cluster_size"] == 1 and survivors[2]["dedup_match_score"] == 1.0


@pytest.mark.spark
def test_fuzzy_dedup_accepts_rows_and_can_skip_annotations(spark):
    from pyspark.sql import Row
    rows = [Row(**c) for c in CUSTOMERS]
    rdd = spark.sparkContext.parallelize(rows, 3)
    survivors = dedup.fuzzy_dedup_customers_rdd(rdd, threshold=0.88, annotate=False).collect()
    assert len(survivors) == 3
    assert all(set(s) == set(CUSTOMERS[0]) for s in survivors)


@pytest.mark.spark
def test_stricter_threshold_keeps_more_customers(spark):
    rdd = spark.sparkContext.parallelize(CUSTOMERS, 2)
    assert dedup.fuzzy_dedup_customers_rdd(rdd, threshold=0.995).count() == 5


@pytest.mark.spark
def test_clusters_rdd_flags_exactly_one_survivor(spark):
    rdd = spark.sparkContext.parallelize(CUSTOMERS, 2)
    annotated = dedup.fuzzy_dedup_clusters_rdd(rdd).collect()
    assert len(annotated) == len(CUSTOMERS)
    by_cluster = {}
    for record in annotated:
        by_cluster.setdefault(record["dedup_cluster_id"], []).append(record)
    assert len(by_cluster) == 3
    for members in by_cluster.values():
        assert sum(1 for m in members if m["is_survivor"]) == 1


@pytest.mark.spark
def test_stats_helper_populates_counters(spark):
    rdd = spark.sparkContext.parallelize(CUSTOMERS, 2)
    survivors, counters = dedup.fuzzy_dedup_with_stats(rdd)
    assert survivors.count() == 3
    assert counters.records == 5
    assert counters.blocks == 3
    assert counters.matches == 2
    assert counters.comparisons == 2
