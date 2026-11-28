"""Unit tests for store_analytics.common.table_registry."""
import pytest

from store_analytics.common import table_registry as tr
from store_analytics.common.table_registry import Tables, TABLE_METADATA


def _constants():
    return dict((name, value) for name, value in vars(Tables).items() if name.isupper())


def test_catalog_has_60_tables_and_8_views():
    assert len(tr.all_tables()) == 60
    assert len(tr.all_views()) == 8
    assert len(tr.all_tables(include_views=True)) == 68
    counts = tr.summary_by_layer()
    assert [counts[layer]["tables"] for layer in tr.LAYERS] == [12, 14, 13, 7, 10, 4]
    assert [counts[layer]["views"] for layer in tr.LAYERS] == [0, 0, 4, 1, 2, 1]


def test_every_constant_is_registered_and_unique():
    constants = _constants()
    assert len(constants) == 68
    assert len(set(constants.values())) == 68
    assert set(constants.values()) == set(TABLE_METADATA)
    for value in constants.values():
        db, table = value.split(".")
        assert db in tr.DATABASES.values()
        assert table == table.lower()


@pytest.mark.parametrize("const,name", [
    ("RAW_POS_TRANSACTIONS", "synth_raw.pos_transactions_raw"),
    ("RAW_CLICKSTREAM_EVENTS", "synth_raw.clickstream_events_raw"),
    ("STG_FX_RATES", "synth_stage.stg_fx_rates"),
    ("FACT_SALES_LINE", "synth_core.fact_sales_line"),
    ("BRIDGE_PRICE_PROMO_DAILY", "synth_core.bridge_price_promo_daily"),
    ("FEAT_CUSTOMER_BEHAVIOR", "synth_features.customer_behavior_features"),
    ("MART_MARKET_BASKET_RECS", "synth_mart.market_basket_recommendations"),
    ("AUDIT_ROW_COUNT_RECON", "synth_audit.row_count_reconciliation"),
    ("V_CUSTOMER_FEATURES_LATEST", "synth_features.v_customer_features_latest"),
    ("V_DQ_FAILURES_RECENT", "synth_audit.v_dq_failures_recent"),
])
def test_constant_names_follow_the_catalog(const, name):
    assert getattr(Tables, const) == name


def test_metadata_entries_carry_the_contract_keys():
    required = {"layer", "kind", "external", "format", "partition_cols", "bucket_cols", "num_buckets", "location"}
    for name, meta in TABLE_METADATA.items():
        assert required <= set(meta), name
        assert meta["kind"] in ("table", "view")
        assert meta["layer"] == tr.layer_of(name)


def test_storage_conventions_per_layer():
    for name in tr.all_tables():
        meta = TABLE_METADATA[name]
        layer = meta["layer"]
        if layer == "raw":
            assert meta["external"] and meta["location"].startswith("/data/synthmart/raw/")
        elif layer in ("stage", "mart"):
            assert not meta["external"] and meta["format"] == "PARQUET"
            assert meta["location"].startswith("/user/hive/warehouse/%s.db/" % tr.DATABASES[layer])
        elif layer in ("core", "features"):
            assert meta["external"] and meta["format"] == "PARQUET"
            assert meta["location"] == "/data/synthmart/warehouse/%s/%s" % (layer, name.split(".")[1])
    sla = TABLE_METADATA[Tables.AUDIT_SLA_BREACH_LOG]
    assert (sla["external"], sla["format"], sla["transactional"]) == (False, "ORC", True)
    assert TABLE_METADATA[Tables.AUDIT_JOB_RUN_LOG]["location"] == "/data/synthmart/audit/job_run_log"


def test_raw_serdes_and_feed_mapping():
    assert TABLE_METADATA[Tables.RAW_PRODUCT_CATALOG]["serde"] == tr.OPEN_CSV_SERDE
    assert TABLE_METADATA[Tables.RAW_INVENTORY_SNAPSHOT]["serde_properties"]["input.regex"] == tr.INVENTORY_SNAPSHOT_REGEX
    assert TABLE_METADATA[Tables.RAW_LOYALTY_EVENTS]["format"] == "AVRO"
    assert TABLE_METADATA[Tables.RAW_ECOM_ORDERS]["serde"] == tr.JSON_SERDE
    assert TABLE_METADATA[Tables.RAW_POS_TRANSACTIONS]["field_delim"] == "|"
    assert tr.raw_table_for_feed("clickstream") == Tables.RAW_CLICKSTREAM_EVENTS
    assert tr.raw_table_for_feed("INVENTORY_SNAPSHOT") == Tables.RAW_INVENTORY_SNAPSHOT
    with pytest.raises(tr.UnknownTableError):
        tr.raw_table_for_feed("store_master")


def test_partition_columns():
    assert tr.partition_columns(Tables.RAW_CLICKSTREAM_EVENTS) == ("ingest_dt", "ingest_hour")
    assert tr.partition_columns(Tables.RAW_INVENTORY_SNAPSHOT) == ("snapshot_dt",)
    assert tr.partition_columns(Tables.MART_CUSTOMER_MODEL_SCORES) == ("score_dt", "model_family")
    assert tr.partition_columns(Tables.FEAT_CUSTOMER_LTV_HISTORY) == ("snapshot_month",)
    assert tr.partition_columns(Tables.DIM_CUSTOMER) == ()
    assert tr.partition_columns(Tables.V_SALES_ENRICHED) == ()
    assert tr.partition_columns("`SYNTH_CORE`.Fact_Sales_Line") == ("sale_dt",)
    assert set(tr.tables_partitioned_by("sale_dt")) == {Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN,
                                                         Tables.MART_DAILY_STORE_SALES}


def test_bucketing():
    assert tr.bucketing(Tables.DIM_CUSTOMER) == (("loyalty_id",), 64, ("loyalty_id",))
    assert tr.bucketing(Tables.FEAT_CUSTOMER_RFM_DAILY) == (("customer_sk",), 32, ())
    assert tr.bucketing(Tables.FEAT_BASKET_AFFINITY_PAIRS) == (("antecedent_sku",), 256, ())
    assert tr.bucketing(Tables.FACT_SALES_LINE) == ((), None, ())
    assert set(tr.bucketed_tables()) == {Tables.DIM_CUSTOMER, Tables.FEAT_CUSTOMER_RFM_DAILY,
                                         Tables.FEAT_BASKET_AFFINITY_PAIRS, Tables.AUDIT_SLA_BREACH_LOG}


def test_fq_and_split_name():
    assert tr.fq("core", "dim_date") == "synth_core.dim_date"
    assert tr.fq("synth_mart", "Daily_Store_Sales") == "synth_mart.daily_store_sales"
    assert tr.split_name("synth_core.dim_date") == ("synth_core", "dim_date")
    assert tr.split_name(" `synth_core`.`dim_date` ") == ("synth_core", "dim_date")
    assert tr.split_name("tmp_table") == ("default", "tmp_table")
    with pytest.raises(ValueError):
        tr.fq("gold", "dim_date")
    with pytest.raises(ValueError):
        tr.fq("core", "synth_core.dim_date")
    with pytest.raises(ValueError):
        tr.fq("core", "dim-date")
    with pytest.raises(ValueError):
        tr.split_name("a.b.c")
    with pytest.raises(ValueError):
        tr.split_name("  ")


def test_views_and_layers():
    assert tr.is_view(Tables.V_STORE_SALES_WOW)
    assert not tr.is_view(Tables.MART_DAILY_STORE_SALES)
    assert not tr.is_view("synth_features.tmp_basket_candidates")
    assert tr.layer_of("synth_features.tmp_basket_candidates") == "features"
    assert tr.layer_of(Tables.V_EXEC_KPI_LATEST) == "mart"
    with pytest.raises(tr.UnknownTableError):
        tr.layer_of("scratch.some_table")
    assert TABLE_METADATA[Tables.V_EXEC_KPI_LATEST]["engine"] == "impala"
    assert TABLE_METADATA[Tables.V_SALES_ENRICHED]["engine"] == "hive"
    assert tr.all_tables("audit", include_views=True)[-1] == Tables.V_DQ_FAILURES_RECENT


def test_view_dependencies_resolve_nested_views():
    assert tr.view_dependencies(Tables.V_INVENTORY_POSITION_LATEST) == [
        Tables.FACT_INVENTORY_DAILY, Tables.V_PRODUCT_CURRENT, Tables.DIM_STORE]
    assert tr.view_dependencies(Tables.V_INVENTORY_POSITION_LATEST, recursive=True) == [
        Tables.FACT_INVENTORY_DAILY, Tables.DIM_PRODUCT, Tables.DIM_STORE]
    assert set(tr.views_over(Tables.DIM_PRODUCT)) == {Tables.V_SALES_ENRICHED, Tables.V_PRODUCT_CURRENT,
                                                      Tables.V_INVENTORY_POSITION_LATEST}
    assert tr.views_over(Tables.DIM_PRODUCT, recursive=False) == [Tables.V_SALES_ENRICHED, Tables.V_PRODUCT_CURRENT]
    with pytest.raises(ValueError):
        tr.view_dependencies(Tables.DIM_PRODUCT)


def test_table_location_honours_config_overrides():
    config = {"hdfs": {"warehouse_root": "/data/synthmart_qa/warehouse", "raw_root": "/data/synthmart_qa/raw",
                       "hive_warehouse_root": "/warehouse/tablespace/managed/hive"}}
    assert tr.table_location(Tables.FACT_SALES_LINE, config) == "/data/synthmart_qa/warehouse/core/fact_sales_line"
    assert tr.table_location(Tables.RAW_RETURNS, config) == "/data/synthmart_qa/raw/returns"
    assert tr.table_location(Tables.STG_STORE, config) == "/warehouse/tablespace/managed/hive/synth_stage.db/stg_store"
    assert tr.table_location(Tables.FACT_SALES_LINE, qualified=True) == \
        "hdfs://nameservice1/data/synthmart/warehouse/core/fact_sales_line"
    assert tr.table_location(Tables.V_PRODUCT_CURRENT) is None
    with pytest.raises(tr.UnknownTableError):
        tr.table_location("synth_core.fact_sales_line_v0")


def test_table_location_with_loaded_config(job_config):
    expected_root = job_config.get("hdfs.audit_root", "/data/synthmart/audit")
    assert tr.table_location(Tables.AUDIT_DQ_CHECK_RESULTS, job_config) == expected_root.rstrip("/") + "/dq_check_results"


def test_retention_days():
    assert tr.retention_days(Tables.RAW_POS_TRANSACTIONS) == 400
    assert tr.retention_days(Tables.STG_RETURNS) == 120
    assert tr.retention_days(Tables.FEAT_PRODUCT_DEMAND) == 2555
    assert tr.retention_days(Tables.AUDIT_JOB_RUN_LOG) == 730
    assert tr.retention_days(Tables.DIM_STORE) is None
    assert tr.retention_days(Tables.V_SALES_ENRICHED) is None
    assert tr.retention_days(Tables.STG_RETURNS, {"retention": {"stage_days": "45"}}) == 45
    assert tr.retention_days(Tables.STG_RETURNS, {"retention": {"stage_days": "forever"}}) == 120


def test_get_metadata_returns_a_copy():
    meta = tr.get_metadata(Tables.DIM_STORE)
    meta["layer"] = "mart"
    assert TABLE_METADATA[Tables.DIM_STORE]["layer"] == "core"
    assert tr.is_known_table("SYNTH_CORE.DIM_STORE")
    assert not tr.is_known_table("synth_mart.daily_store_sales_backup")
    with pytest.raises(KeyError) as excinfo:
        tr.get_metadata("synth_stage.stg_clickstream_scratch")
    assert "not registered" in str(excinfo.value)
