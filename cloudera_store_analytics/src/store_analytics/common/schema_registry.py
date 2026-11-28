# -*- coding: utf-8 -*-
"""
Column-level schemas of every table registered in ``common.table_registry``.

``TABLE_SCHEMAS`` holds the data columns of each table as a Hive DDL column list, in
exactly the order of ``sql/ddl``.  Partition columns are kept apart in
``PARTITION_SCHEMAS`` because Hive keeps them apart too: ``spark.table(...)`` returns them
after the data columns, which is what ``SparkJob.write_table`` relies on for its
positional ``insertInto``.

The module deliberately imports without Spark: the DDL parser produces a small
pure-python type model (``PrimitiveSpec`` / ``DecimalSpec`` / ``ArraySpec`` / ``MapSpec``
/ ``StructSpec``) and pyspark is only imported when a ``StructType`` is requested.  The
ingestion jobs use :func:`get_raw_schema` to read JSON/Avro feeds with an explicit schema,
the schema drift job compares the metastore against this registry with
:func:`compare_schemas`, and the unit tests build typed frames from it.

When a table changes: update the DDL file, then this module, then run
``python -m store_analytics.common.schema_registry --check``.

Change history
--------------
2019-05  jt   raw feed schemas for the JSON readers (ecom orders, clickstream)
2020-03  pk   RDE-455  all stage and core tables, StructType builder
2021-06  am   RDE-977  feature tables
2022-08  sr   RDE-1288 nested DDL parser replaces the hand written StructTypes
2023-04  dl   RDE-1517 compare_schemas for the schema drift job
"""
import argparse
import logging
import re
import sys
from collections import namedtuple, OrderedDict

from store_analytics.common.table_registry import (
    TABLE_METADATA,
    Tables,
    UnknownTableError,
    normalize_name,
)

logger = logging.getLogger(__name__)

# -------------------------------------------------------------------------------------------
# Table schemas (data columns only, DDL order).  Raw text feeds are all STRING.
# -------------------------------------------------------------------------------------------
TABLE_SCHEMAS = {
    # synth_raw ------------------------------------------------------------------------------
    Tables.RAW_POS_TRANSACTIONS: (
        "txn_id STRING, store_id STRING, register_id STRING, txn_ts STRING, business_date STRING, "
        "cashier_id STRING, loyalty_id STRING, txn_type STRING, tender_type STRING, item_count STRING, "
        "subtotal_amt STRING, discount_amt STRING, tax_amt STRING, total_amt STRING, currency_cd STRING, "
        "source_system STRING, record_hash STRING"),
    Tables.RAW_POS_LINE_ITEMS: (
        "txn_id STRING, line_nbr STRING, store_id STRING, business_date STRING, sku_id STRING, upc STRING, "
        "qty STRING, unit_price STRING, ext_price STRING, line_discount_amt STRING, promo_id STRING, "
        "tax_code STRING, return_flag STRING"),
    Tables.RAW_ECOM_ORDERS: (
        "order_id STRING, order_ts STRING, customer_ref STRING, loyalty_id STRING, channel STRING, "
        "ship_to STRUCT<city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING>, "
        "items ARRAY<STRUCT<sku_id:STRING,qty:INT,unit_price:DOUBLE,discount_amt:DOUBLE,promo_id:STRING>>, "
        "payment STRUCT<method:STRING,amount:DOUBLE,currency_cd:STRING>, order_status STRING, "
        "fulfillment_store_id STRING, device_info MAP<STRING,STRING>"),
    Tables.RAW_CLICKSTREAM_EVENTS: (
        "event_id STRING, event_ts STRING, anonymous_id STRING, loyalty_id STRING, event_type STRING, "
        "page_url STRING, referrer_url STRING, sku_id STRING, search_term STRING, order_id STRING, "
        "user_agent STRING, geo STRUCT<country_cd:STRING,region_cd:STRING,city:STRING>, "
        "properties MAP<STRING,STRING>"),
    Tables.RAW_CUSTOMER_MASTER: (
        "customer_ref STRING, loyalty_id STRING, first_name STRING, last_name STRING, email STRING, "
        "phone STRING, birth_date STRING, gender_cd STRING, address_line1 STRING, city STRING, "
        "region_cd STRING, postal_cd STRING, country_cd STRING, enrollment_date STRING, loyalty_tier STRING, "
        "marketing_opt_in STRING, preferred_store_id STRING, cdc_op STRING, cdc_ts STRING"),
    Tables.RAW_LOYALTY_EVENTS: (
        "event_id STRING, loyalty_id STRING, event_type STRING, points BIGINT, event_ts STRING, "
        "txn_id STRING, store_id STRING, channel STRING, reason_cd STRING, tier_before STRING, "
        "tier_after STRING"),
    Tables.RAW_PRODUCT_CATALOG: (
        "sku_id STRING, upc STRING, product_name STRING, brand STRING, dept_cd STRING, dept_name STRING, "
        "category_cd STRING, category_name STRING, subcategory_cd STRING, subcategory_name STRING, "
        "supplier_id STRING, unit_cost STRING, list_price STRING, uom STRING, pack_size STRING, "
        "launch_date STRING, discontinue_date STRING, private_label_flag STRING, attributes_json STRING"),
    Tables.RAW_PRICE_HISTORY: (
        "sku_id STRING, store_id STRING, price_type STRING, price STRING, effective_start_date STRING, "
        "effective_end_date STRING, change_reason STRING, change_ts STRING"),
    Tables.RAW_INVENTORY_SNAPSHOT: (
        "store_id STRING, sku_id STRING, on_hand_qty STRING, on_order_qty STRING, in_transit_qty STRING, "
        "reserved_qty STRING, safety_stock_qty STRING, snapshot_ts STRING, location_type STRING"),
    Tables.RAW_SHIPMENTS: (
        "shipment_id STRING, po_number STRING, supplier_id STRING, origin_dc_id STRING, dest_store_id STRING, "
        "sku_id STRING, shipped_qty STRING, received_qty STRING, ship_ts STRING, expected_arrival_date STRING, "
        "received_ts STRING, carrier_cd STRING, shipment_status STRING"),
    Tables.RAW_PROMOTIONS: (
        "promo_id STRING, promo_name STRING, promo_type STRING, discount_value DOUBLE, start_date STRING, "
        "end_date STRING, channels ARRAY<STRING>, eligible_skus ARRAY<STRING>, eligible_stores ARRAY<STRING>, "
        "funding_supplier_id STRING, budget_amt DOUBLE, terms MAP<STRING,STRING>"),
    Tables.RAW_RETURNS: (
        "return_id STRING, original_txn_id STRING, original_order_id STRING, store_id STRING, sku_id STRING, "
        "return_qty STRING, refund_amt STRING, return_reason_cd STRING, return_ts STRING, channel STRING, "
        "condition_cd STRING, restock_flag STRING"),

    # synth_stage ----------------------------------------------------------------------------
    Tables.STG_POS_TRANSACTIONS: (
        "txn_id STRING, store_id STRING, register_id STRING, txn_ts TIMESTAMP, cashier_id STRING, "
        "loyalty_id STRING, txn_type STRING, tender_type STRING, item_count INT, subtotal_amt DECIMAL(18,2), "
        "discount_amt DECIMAL(18,2), tax_amt DECIMAL(18,2), total_amt DECIMAL(18,2), currency_cd STRING, "
        "source_system STRING, record_hash STRING, dup_count INT, ingest_dt STRING, load_ts TIMESTAMP"),
    Tables.STG_POS_LINE_ITEMS: (
        "txn_id STRING, line_nbr INT, store_id STRING, sku_id STRING, upc STRING, qty INT, "
        "unit_price DECIMAL(18,2), ext_price DECIMAL(18,2), line_discount_amt DECIMAL(18,2), promo_id STRING, "
        "tax_code STRING, return_flag BOOLEAN, ingest_dt STRING, load_ts TIMESTAMP"),
    Tables.STG_ECOM_ORDERS: (
        "order_id STRING, order_ts TIMESTAMP, customer_ref STRING, loyalty_id STRING, channel STRING, "
        "ship_to STRUCT<city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING>, "
        "items ARRAY<STRUCT<sku_id:STRING,qty:INT,unit_price:DECIMAL(18,2),discount_amt:DECIMAL(18,2),"
        "promo_id:STRING>>, item_count INT, payment_method STRING, payment_amt DECIMAL(18,2), "
        "currency_cd STRING, order_status STRING, fulfillment_store_id STRING, device_type STRING, "
        "app_version STRING, ingest_dt STRING, load_ts TIMESTAMP"),
    Tables.STG_CLICKSTREAM_EVENTS: (
        "event_id STRING, event_ts TIMESTAMP, anonymous_id STRING, loyalty_id STRING, event_type STRING, "
        "page_url STRING, page_type STRING, referrer_domain STRING, sku_id STRING, search_term STRING, "
        "order_id STRING, device_type STRING, browser STRING, geo_country_cd STRING, geo_region_cd STRING, "
        "properties MAP<STRING,STRING>, is_bot BOOLEAN, ingest_dt STRING, ingest_hour STRING, "
        "load_ts TIMESTAMP"),
    Tables.STG_CUSTOMER_CDC: (
        "customer_ref STRING, loyalty_id STRING, first_name STRING, last_name STRING, email_hash STRING, "
        "email_domain STRING, phone_hash STRING, birth_year INT, gender_cd STRING, "
        "address STRUCT<line1:STRING,city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING>, "
        "enrollment_date DATE, loyalty_tier STRING, marketing_opt_in BOOLEAN, preferred_store_id STRING, "
        "cdc_op STRING, cdc_ts TIMESTAMP, record_hash STRING, load_ts TIMESTAMP"),
    Tables.STG_LOYALTY_EVENTS: (
        "event_id STRING, loyalty_id STRING, event_type STRING, points BIGINT, event_ts TIMESTAMP, "
        "txn_id STRING, store_id STRING, channel STRING, reason_cd STRING, tier_before STRING, "
        "tier_after STRING, ingest_dt STRING, load_ts TIMESTAMP"),
    Tables.STG_PRODUCT: (
        "sku_id STRING, upc STRING, product_name STRING, brand STRING, dept_cd STRING, dept_name STRING, "
        "category_cd STRING, category_name STRING, subcategory_cd STRING, subcategory_name STRING, "
        "supplier_id STRING, unit_cost DECIMAL(18,4), list_price DECIMAL(18,2), uom STRING, pack_size INT, "
        "launch_date DATE, discontinue_date DATE, private_label_flag BOOLEAN, attributes MAP<STRING,STRING>, "
        "record_hash STRING, ingest_dt STRING, load_ts TIMESTAMP"),
    Tables.STG_PRICE_HISTORY: (
        "sku_id STRING, store_id STRING, price_type STRING, price DECIMAL(18,2), effective_start_date DATE, "
        "effective_end_date DATE, change_reason STRING, change_ts TIMESTAMP, is_chain_wide BOOLEAN, "
        "load_ts TIMESTAMP"),
    Tables.STG_INVENTORY_SNAPSHOT: (
        "store_id STRING, sku_id STRING, on_hand_qty INT, on_order_qty INT, in_transit_qty INT, "
        "reserved_qty INT, safety_stock_qty INT, snapshot_ts TIMESTAMP, location_type STRING, "
        "load_ts TIMESTAMP"),
    Tables.STG_SHIPMENTS: (
        "shipment_id STRING, po_number STRING, supplier_id STRING, origin_dc_id STRING, dest_store_id STRING, "
        "sku_id STRING, shipped_qty INT, received_qty INT, ship_ts TIMESTAMP, expected_arrival_date DATE, "
        "received_ts TIMESTAMP, carrier_cd STRING, shipment_status STRING, transit_days INT, is_late BOOLEAN, "
        "ingest_dt STRING, load_ts TIMESTAMP"),
    Tables.STG_PROMOTIONS: (
        "promo_id STRING, promo_name STRING, promo_type STRING, discount_value DECIMAL(18,4), start_date DATE, "
        "end_date DATE, channels ARRAY<STRING>, eligible_skus ARRAY<STRING>, eligible_stores ARRAY<STRING>, "
        "funding_supplier_id STRING, budget_amt DECIMAL(18,2), terms MAP<STRING,STRING>, ingest_dt STRING, "
        "load_ts TIMESTAMP"),
    Tables.STG_RETURNS: (
        "return_id STRING, original_txn_id STRING, original_order_id STRING, store_id STRING, sku_id STRING, "
        "return_qty INT, refund_amt DECIMAL(18,2), return_reason_cd STRING, return_ts TIMESTAMP, "
        "channel STRING, condition_cd STRING, restock_flag BOOLEAN, ingest_dt STRING, load_ts TIMESTAMP"),
    Tables.STG_STORE: (
        "store_id STRING, store_name STRING, store_format STRING, region_cd STRING, district_cd STRING, "
        "address STRUCT<line1:STRING,city:STRING,state_cd:STRING,postal_cd:STRING,country_cd:STRING>, "
        "latitude DOUBLE, longitude DOUBLE, open_date DATE, close_date DATE, sq_footage INT, "
        "manager_emp_id STRING, timezone STRING, currency_cd STRING, extract_ts TIMESTAMP, load_ts TIMESTAMP"),
    Tables.STG_FX_RATES: (
        "from_currency_cd STRING, to_currency_cd STRING, rate DECIMAL(18,8), rate_type STRING, "
        "source_ts TIMESTAMP, is_carried_forward BOOLEAN, load_ts TIMESTAMP"),

    # synth_core -----------------------------------------------------------------------------
    Tables.DIM_DATE: (
        "date_sk INT, calendar_date DATE, day_of_week INT, day_name STRING, is_weekend BOOLEAN, "
        "week_start_date DATE, month_start_date DATE, fiscal_year INT, fiscal_quarter INT, fiscal_period INT, "
        "fiscal_week INT, fiscal_period_id STRING, fiscal_period_start_date DATE, fiscal_period_end_date DATE, "
        "is_fiscal_period_end BOOLEAN, holiday_name STRING, is_holiday BOOLEAN, season_cd STRING, "
        "same_day_ly_date DATE, load_ts TIMESTAMP"),
    Tables.DIM_STORE: (
        "store_sk BIGINT, store_id STRING, store_name STRING, store_format STRING, region_cd STRING, "
        "region_name STRING, district_cd STRING, "
        "address STRUCT<line1:STRING,city:STRING,state_cd:STRING,postal_cd:STRING,country_cd:STRING>, "
        "geo STRUCT<latitude:DOUBLE,longitude:DOUBLE>, open_date DATE, close_date DATE, sq_footage INT, "
        "timezone STRING, currency_cd STRING, is_active BOOLEAN, is_comparable BOOLEAN, scd_hash STRING, "
        "load_ts TIMESTAMP"),
    Tables.DIM_PRODUCT: (
        "product_sk BIGINT, sku_id STRING, upc STRING, product_name STRING, brand STRING, dept_cd STRING, "
        "dept_name STRING, category_cd STRING, category_name STRING, subcategory_cd STRING, "
        "subcategory_name STRING, supplier_id STRING, unit_cost DECIMAL(18,4), list_price DECIMAL(18,2), "
        "private_label_flag BOOLEAN, attributes MAP<STRING,STRING>, scd_hash STRING, "
        "effective_start_ts TIMESTAMP, effective_end_ts TIMESTAMP, is_current BOOLEAN, load_ts TIMESTAMP"),
    Tables.DIM_CUSTOMER: (
        "customer_sk BIGINT, customer_ref STRING, loyalty_id STRING, first_name STRING, last_name STRING, "
        "email_hash STRING, email_domain STRING, phone_hash STRING, birth_year INT, age_band STRING, "
        "gender_cd STRING, "
        "address STRUCT<line1:STRING,city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING>, "
        "enrollment_date DATE, loyalty_tier STRING, marketing_opt_in BOOLEAN, preferred_store_id STRING, "
        "contact_channels ARRAY<STRING>, scd_hash STRING, effective_start_ts TIMESTAMP, "
        "effective_end_ts TIMESTAMP, is_current BOOLEAN, is_deleted BOOLEAN, load_ts TIMESTAMP"),
    Tables.DIM_SUPPLIER: (
        "supplier_sk BIGINT, supplier_id STRING, supplier_name STRING, country_cd STRING, lead_time_days INT, "
        "min_order_qty INT, payment_terms STRING, rating DECIMAL(3,2), rating_band STRING, active_flag BOOLEAN, "
        "extract_ts TIMESTAMP, load_ts TIMESTAMP"),
    Tables.DIM_PROMOTION: (
        "promo_sk BIGINT, promo_id STRING, promo_name STRING, promo_type STRING, discount_value DECIMAL(18,4), "
        "start_date DATE, end_date DATE, duration_days INT, channels ARRAY<STRING>, eligible_sku_count INT, "
        "eligible_store_count INT, is_chain_wide BOOLEAN, funding_supplier_id STRING, "
        "budget_amt DECIMAL(18,2), terms MAP<STRING,STRING>, load_ts TIMESTAMP"),
    Tables.FACT_SALES_LINE: (
        "sales_line_id STRING, txn_id STRING, line_nbr INT, channel STRING, store_sk BIGINT, store_id STRING, "
        "product_sk BIGINT, sku_id STRING, customer_sk BIGINT, loyalty_id STRING, date_sk INT, "
        "sale_ts TIMESTAMP, qty INT, unit_price DECIMAL(18,2), gross_amt DECIMAL(18,2), "
        "line_discount_amt DECIMAL(18,2), allocated_txn_discount_amt DECIMAL(18,2), net_amt DECIMAL(18,2), "
        "tax_amt DECIMAL(18,2), unit_cost DECIMAL(18,4), cost_amt DECIMAL(18,2), margin_amt DECIMAL(18,2), "
        "promo_id STRING, promo_sk BIGINT, currency_cd STRING, fx_rate_to_usd DECIMAL(18,8), "
        "net_amt_usd DECIMAL(18,2), is_return BOOLEAN, is_late_arrival BOOLEAN, source_system STRING, "
        "load_ts TIMESTAMP"),
    Tables.FACT_SALES_TXN: (
        "txn_id STRING, channel STRING, store_sk BIGINT, store_id STRING, customer_sk BIGINT, "
        "loyalty_id STRING, date_sk INT, sale_ts TIMESTAMP, line_count INT, unit_count INT, "
        "gross_amt DECIMAL(18,2), discount_amt DECIMAL(18,2), net_amt DECIMAL(18,2), tax_amt DECIMAL(18,2), "
        "cost_amt DECIMAL(18,2), margin_amt DECIMAL(18,2), net_amt_usd DECIMAL(18,2), tender_type STRING, "
        "has_promo BOOLEAN, distinct_category_cnt INT, is_return_txn BOOLEAN, load_ts TIMESTAMP"),
    Tables.FACT_RETURNS: (
        "return_id STRING, original_txn_id STRING, original_sale_dt STRING, channel STRING, store_sk BIGINT, "
        "store_id STRING, product_sk BIGINT, sku_id STRING, customer_sk BIGINT, loyalty_id STRING, "
        "return_qty INT, refund_amt DECIMAL(18,2), refund_amt_usd DECIMAL(18,2), return_reason_cd STRING, "
        "return_reason_group STRING, condition_cd STRING, restock_flag BOOLEAN, days_since_purchase INT, "
        "is_fraud_suspect BOOLEAN, load_ts TIMESTAMP"),
    Tables.FACT_INVENTORY_DAILY: (
        "store_sk BIGINT, store_id STRING, product_sk BIGINT, sku_id STRING, on_hand_qty INT, "
        "on_order_qty INT, in_transit_qty INT, reserved_qty INT, available_qty INT, safety_stock_qty INT, "
        "is_stockout BOOLEAN, is_below_safety BOOLEAN, inventory_value_cost DECIMAL(18,2), "
        "avg_daily_units_28d DECIMAL(12,4), days_of_supply DECIMAL(10,2), load_ts TIMESTAMP"),
    Tables.FACT_LOYALTY_LEDGER: (
        "event_id STRING, customer_sk BIGINT, loyalty_id STRING, event_type STRING, points BIGINT, "
        "running_points_balance BIGINT, txn_id STRING, store_sk BIGINT, channel STRING, reason_cd STRING, "
        "tier_before STRING, tier_after STRING, event_ts TIMESTAMP, load_ts TIMESTAMP"),
    Tables.FACT_WEB_SESSIONS: (
        "session_id STRING, anonymous_id STRING, loyalty_id STRING, customer_sk BIGINT, "
        "session_start_ts TIMESTAMP, session_end_ts TIMESTAMP, duration_sec INT, event_count INT, "
        "page_views INT, product_views INT, searches INT, add_to_cart_cnt INT, checkout_start_flag BOOLEAN, "
        "purchase_flag BOOLEAN, order_id STRING, order_net_amt DECIMAL(18,2), entry_page_type STRING, "
        "exit_page_type STRING, referrer_domain STRING, traffic_source STRING, device_type STRING, "
        "geo_country_cd STRING, viewed_skus ARRAY<STRING>, event_type_counts MAP<STRING,INT>, "
        "is_bot BOOLEAN, load_ts TIMESTAMP"),
    Tables.BRIDGE_PRICE_PROMO_DAILY: (
        "product_sk BIGINT, sku_id STRING, store_sk BIGINT, store_id STRING, regular_price DECIMAL(18,2), "
        "effective_price DECIMAL(18,2), price_type STRING, active_promo_ids ARRAY<STRING>, "
        "best_promo_id STRING, best_promo_discount_pct DECIMAL(7,4), is_on_promo BOOLEAN, "
        "is_clearance BOOLEAN, price_change_flag BOOLEAN, days_since_price_change INT, load_ts TIMESTAMP"),

    # synth_features -------------------------------------------------------------------------
    Tables.FEAT_CUSTOMER_RFM_DAILY: (
        "customer_sk BIGINT, loyalty_id STRING, recency_days INT, frequency_90d INT, frequency_365d INT, "
        "monetary_90d DECIMAL(18,2), monetary_365d DECIMAL(18,2), avg_basket_value_365d DECIMAL(18,2), "
        "r_score INT, f_score INT, m_score INT, rfm_segment STRING, first_purchase_dt DATE, "
        "last_purchase_dt DATE, tenure_days INT, load_ts TIMESTAMP"),
    Tables.FEAT_CUSTOMER_BEHAVIOR: (
        "customer_sk BIGINT, loyalty_id STRING, channel_mix MAP<STRING,DOUBLE>, preferred_channel STRING, "
        "category_share MAP<STRING,DOUBLE>, top_category_cd STRING, distinct_categories_365d INT, "
        "distinct_stores_365d INT, promo_purchase_ratio DECIMAL(7,4), return_rate_365d DECIMAL(7,4), "
        "avg_days_between_purchases DECIMAL(10,2), web_sessions_30d INT, web_product_views_30d INT, "
        "web_add_to_cart_30d INT, web_purchases_30d INT, cart_abandon_rate_30d DECIMAL(7,4), "
        "web_conversion_rate_90d DECIMAL(7,4), days_since_last_web_visit INT, points_balance BIGINT, "
        "points_redeemed_365d BIGINT, tier_changes_365d INT, load_ts TIMESTAMP"),
    Tables.FEAT_CUSTOMER_LTV_HISTORY: (
        "customer_sk BIGINT, loyalty_id STRING, cohort_month STRING, months_active INT, "
        "months_since_first_purchase INT, cumulative_net_amt DECIMAL(18,2), "
        "cumulative_margin_amt DECIMAL(18,2), trailing_12m_net_amt DECIMAL(18,2), "
        "trailing_12m_margin_amt DECIMAL(18,2), trailing_12m_txn_cnt INT, predicted_ltv_36m DECIMAL(18,2), "
        "ltv_decile INT, churn_flag_next_90d BOOLEAN, load_ts TIMESTAMP"),
    Tables.FEAT_PRODUCT_DEMAND: (
        "product_sk BIGINT, sku_id STRING, store_sk BIGINT, store_id STRING, category_cd STRING, "
        "units_sold_wk INT, net_amt_wk DECIMAL(18,2), units_lag_1w INT, units_lag_2w INT, units_lag_4w INT, "
        "units_lag_52w INT, units_ma_4w DECIMAL(12,4), units_ma_13w DECIMAL(12,4), "
        "units_std_13w DECIMAL(12,4), avg_effective_price DECIMAL(18,2), promo_days_in_week INT, "
        "stockout_days_in_week INT, holiday_flag BOOLEAN, seasonality_index DECIMAL(10,6), "
        "trend_slope_13w DECIMAL(12,6), load_ts TIMESTAMP"),
    Tables.FEAT_STORE_PERFORMANCE: (
        "store_sk BIGINT, store_id STRING, net_sales_amt DECIMAL(18,2), comp_sales_growth_pct DECIMAL(9,4), "
        "txn_count BIGINT, avg_ticket DECIMAL(18,2), units_per_txn DECIMAL(9,4), margin_pct DECIMAL(9,4), "
        "return_rate DECIMAL(9,4), stockout_rate DECIMAL(9,4), loyalty_penetration_pct DECIMAL(9,4), "
        "sales_per_sqft DECIMAL(12,4), store_cluster_id INT, cluster_label STRING, load_ts TIMESTAMP"),
    Tables.FEAT_BASKET_AFFINITY_PAIRS: (
        "antecedent_sku STRING, consequent_sku STRING, antecedent_category_cd STRING, "
        "consequent_category_cd STRING, store_cluster_id INT, pair_txn_count BIGINT, "
        "antecedent_txn_count BIGINT, consequent_txn_count BIGINT, total_txn_count BIGINT, support DOUBLE, "
        "confidence DOUBLE, lift DOUBLE, conviction DOUBLE, load_ts TIMESTAMP"),
    Tables.FEAT_PRICE_ELASTICITY: (
        "product_sk BIGINT, sku_id STRING, category_cd STRING, store_cluster_id INT, weeks_observed INT, "
        "avg_price DECIMAL(18,2), price_cv DECIMAL(12,6), elasticity_coef DOUBLE, elasticity_std_err DOUBLE, "
        "r_squared DOUBLE, promo_lift_pct DOUBLE, cross_elasticity_top_sku STRING, "
        "cross_elasticity_coef DOUBLE, elasticity_band STRING, load_ts TIMESTAMP"),

    # synth_mart -----------------------------------------------------------------------------
    Tables.MART_DAILY_STORE_SALES: (
        "store_id STRING, store_name STRING, region_cd STRING, district_cd STRING, store_format STRING, "
        "channel STRING, txn_count BIGINT, unit_count BIGINT, gross_amt DECIMAL(18,2), "
        "discount_amt DECIMAL(18,2), net_amt DECIMAL(18,2), tax_amt DECIMAL(18,2), cost_amt DECIMAL(18,2), "
        "margin_amt DECIMAL(18,2), margin_pct DECIMAL(9,4), return_amt DECIMAL(18,2), "
        "net_after_returns_amt DECIMAL(18,2), avg_ticket DECIMAL(18,2), loyalty_txn_pct DECIMAL(9,4), "
        "promo_sales_pct DECIMAL(9,4), ly_net_amt DECIMAL(18,2), yoy_growth_pct DECIMAL(9,4), "
        "load_ts TIMESTAMP"),
    Tables.MART_WEEKLY_CATEGORY_PERFORMANCE: (
        "dept_cd STRING, dept_name STRING, category_cd STRING, category_name STRING, region_cd STRING, "
        "channel STRING, net_amt DECIMAL(18,2), units BIGINT, margin_amt DECIMAL(18,2), margin_pct DECIMAL(9,4), "
        "promo_net_amt DECIMAL(18,2), promo_share_pct DECIMAL(9,4), return_amt DECIMAL(18,2), "
        "return_rate DECIMAL(9,4), stockout_rate DECIMAL(9,4), net_amt_rank_in_dept INT, "
        "share_of_dept_pct DECIMAL(9,4), wow_growth_pct DECIMAL(9,4), yoy_growth_pct DECIMAL(9,4), "
        "load_ts TIMESTAMP"),
    Tables.MART_CUSTOMER_360: (
        "customer_sk BIGINT, loyalty_id STRING, customer_ref STRING, age_band STRING, gender_cd STRING, "
        "region_cd STRING, preferred_store_id STRING, loyalty_tier STRING, enrollment_date DATE, "
        "tenure_days INT, rfm_segment STRING, r_score INT, f_score INT, m_score INT, "
        "monetary_365d DECIMAL(18,2), frequency_365d INT, preferred_channel STRING, top_category_cd STRING, "
        "promo_purchase_ratio DECIMAL(7,4), return_rate_365d DECIMAL(7,4), web_conversion_rate_90d DECIMAL(7,4), "
        "cart_abandon_rate_30d DECIMAL(7,4), points_balance BIGINT, predicted_ltv_36m DECIMAL(18,2), "
        "ltv_decile INT, churn_score DOUBLE, churn_risk_band STRING, propensity_top_category STRING, "
        "propensity_top_score DOUBLE, customer_segment STRING, marketing_opt_in BOOLEAN, "
        "next_best_action STRING, load_ts TIMESTAMP"),
    Tables.MART_CUSTOMER_MODEL_SCORES: (
        "customer_sk BIGINT, loyalty_id STRING, model_name STRING, model_version STRING, score DOUBLE, "
        "score_band STRING, score_details MAP<STRING,DOUBLE>, "
        "top_drivers ARRAY<STRUCT<feature:STRING,contribution:DOUBLE>>, is_champion BOOLEAN, "
        "scored_ts TIMESTAMP, load_ts TIMESTAMP"),
    Tables.MART_DEMAND_FORECAST: (
        "product_sk BIGINT, sku_id STRING, store_sk BIGINT, store_id STRING, forecast_week_start_dt STRING, "
        "horizon_week INT, forecast_units DOUBLE, forecast_lower DOUBLE, forecast_upper DOUBLE, "
        "price_adjustment_factor DOUBLE, model_name STRING, model_version STRING, load_ts TIMESTAMP"),
    Tables.MART_PROMO_EFFECTIVENESS: (
        "promo_id STRING, promo_name STRING, promo_type STRING, category_cd STRING, region_cd STRING, "
        "promo_days INT, baseline_units DOUBLE, promo_units BIGINT, incremental_units DOUBLE, uplift_pct DOUBLE, "
        "baseline_net_amt DECIMAL(18,2), promo_net_amt DECIMAL(18,2), incremental_net_amt DECIMAL(18,2), "
        "incremental_margin_amt DECIMAL(18,2), discount_cost_amt DECIMAL(18,2), "
        "supplier_funding_amt DECIMAL(18,2), roi DOUBLE, halo_net_amt DECIMAL(18,2), "
        "cannibalization_net_amt DECIMAL(18,2), post_promo_dip_pct DOUBLE, avg_elasticity DOUBLE, "
        "effectiveness_band STRING, load_ts TIMESTAMP"),
    Tables.MART_INVENTORY_HEALTH: (
        "store_id STRING, sku_id STRING, category_cd STRING, abc_class STRING, xyz_class STRING, "
        "on_hand_qty INT, available_qty INT, days_of_supply DECIMAL(10,2), forecast_units_next_4w DOUBLE, "
        "projected_stockout_date DATE, stockout_risk_band STRING, overstock_flag BOOLEAN, "
        "aged_inventory_flag BOOLEAN, reorder_point INT, recommended_order_qty INT, supplier_id STRING, "
        "supplier_lead_time_days INT, avg_fill_rate_90d DECIMAL(7,4), late_shipment_rate_90d DECIMAL(7,4), "
        "load_ts TIMESTAMP"),
    Tables.MART_MARGIN_SUMMARY: (
        "region_cd STRING, store_format STRING, dept_cd STRING, category_cd STRING, channel STRING, "
        "gross_sales_amt DECIMAL(18,2), discount_amt DECIMAL(18,2), net_sales_amt DECIMAL(18,2), "
        "returns_amt DECIMAL(18,2), cogs_amt DECIMAL(18,2), gross_margin_amt DECIMAL(18,2), "
        "gross_margin_pct DECIMAL(9,4), promo_funding_amt DECIMAL(18,2), shrink_proxy_amt DECIMAL(18,2), "
        "net_margin_amt DECIMAL(18,2), net_margin_pct DECIMAL(9,4), ly_net_margin_pct DECIMAL(9,4), "
        "margin_bps_change INT, load_ts TIMESTAMP"),
    Tables.MART_MARKET_BASKET_RECS: (
        "store_cluster_id INT, sku_id STRING, product_name STRING, recommended_sku STRING, "
        "recommended_product_name STRING, rec_rank INT, lift DOUBLE, confidence DOUBLE, support DOUBLE, "
        "same_category_flag BOOLEAN, load_ts TIMESTAMP"),
    Tables.MART_EXEC_KPI_DASHBOARD: (
        "kpi_group STRING, kpi_name STRING, region_cd STRING, channel STRING, kpi_value DOUBLE, "
        "kpi_value_ly DOUBLE, kpi_target DOUBLE, variance_to_target_pct DOUBLE, yoy_change_pct DOUBLE, "
        "status_rag STRING, kpi_detail MAP<STRING,STRING>, load_ts TIMESTAMP"),

    # synth_audit ----------------------------------------------------------------------------
    Tables.AUDIT_JOB_RUN_LOG: (
        "run_id STRING, job_name STRING, pipeline STRING, env STRING, status STRING, run_date STRING, "
        "start_ts TIMESTAMP, end_ts TIMESTAMP, duration_sec BIGINT, input_tables ARRAY<STRING>, "
        "output_tables ARRAY<STRING>, metrics MAP<STRING,STRING>, error_message STRING, yarn_app_id STRING, "
        "oozie_workflow_id STRING, submitted_by STRING, load_ts TIMESTAMP"),
    Tables.AUDIT_DQ_CHECK_RESULTS: (
        "check_id STRING, run_id STRING, rule_id STRING, rule_type STRING, table_name STRING, "
        "column_name STRING, severity STRING, status STRING, observed_value DOUBLE, threshold_value DOUBLE, "
        "failed_row_count BIGINT, total_row_count BIGINT, sample_failures ARRAY<STRING>, "
        "details MAP<STRING,STRING>, checked_ts TIMESTAMP, load_ts TIMESTAMP"),
    Tables.AUDIT_ROW_COUNT_RECON: (
        "recon_id STRING, feed_name STRING, source_layer STRING, target_layer STRING, source_object STRING, "
        "target_object STRING, source_count BIGINT, target_count BIGINT, reject_count BIGINT, variance BIGINT, "
        "variance_pct DOUBLE, tolerance_pct DOUBLE, status STRING, checked_ts TIMESTAMP, load_ts TIMESTAMP"),
    Tables.AUDIT_SLA_BREACH_LOG: (
        "breach_id STRING, pipeline STRING, job_name STRING, sla_type STRING, expected_ts TIMESTAMP, "
        "actual_ts TIMESTAMP, delay_minutes INT, severity STRING, notified_channels ARRAY<STRING>, "
        "ticket_ref STRING, resolved_flag BOOLEAN, load_ts TIMESTAMP"),
}

#: Partition columns of the partitioned tables (unpartitioned tables are absent).
PARTITION_SCHEMAS = {
    Tables.RAW_POS_TRANSACTIONS: "ingest_dt STRING",
    Tables.RAW_POS_LINE_ITEMS: "ingest_dt STRING",
    Tables.RAW_ECOM_ORDERS: "ingest_dt STRING",
    Tables.RAW_CLICKSTREAM_EVENTS: "ingest_dt STRING, ingest_hour STRING",
    Tables.RAW_CUSTOMER_MASTER: "ingest_dt STRING",
    Tables.RAW_LOYALTY_EVENTS: "ingest_dt STRING",
    Tables.RAW_PRODUCT_CATALOG: "ingest_dt STRING",
    Tables.RAW_PRICE_HISTORY: "ingest_dt STRING",
    Tables.RAW_INVENTORY_SNAPSHOT: "snapshot_dt STRING",
    Tables.RAW_SHIPMENTS: "ingest_dt STRING",
    Tables.RAW_PROMOTIONS: "ingest_dt STRING",
    Tables.RAW_RETURNS: "ingest_dt STRING",
    Tables.STG_POS_TRANSACTIONS: "business_dt STRING",
    Tables.STG_POS_LINE_ITEMS: "business_dt STRING",
    Tables.STG_ECOM_ORDERS: "order_dt STRING",
    Tables.STG_CLICKSTREAM_EVENTS: "event_dt STRING",
    Tables.STG_CUSTOMER_CDC: "ingest_dt STRING",
    Tables.STG_LOYALTY_EVENTS: "event_dt STRING",
    Tables.STG_PRICE_HISTORY: "ingest_dt STRING",
    Tables.STG_INVENTORY_SNAPSHOT: "snapshot_dt STRING",
    Tables.STG_SHIPMENTS: "ship_dt STRING",
    Tables.STG_RETURNS: "return_dt STRING",
    Tables.STG_FX_RATES: "rate_dt STRING",
    Tables.FACT_SALES_LINE: "sale_dt STRING",
    Tables.FACT_SALES_TXN: "sale_dt STRING",
    Tables.FACT_RETURNS: "return_dt STRING",
    Tables.FACT_INVENTORY_DAILY: "snapshot_dt STRING",
    Tables.FACT_LOYALTY_LEDGER: "event_dt STRING",
    Tables.FACT_WEB_SESSIONS: "session_dt STRING",
    Tables.BRIDGE_PRICE_PROMO_DAILY: "calendar_dt STRING",
    Tables.FEAT_CUSTOMER_RFM_DAILY: "snapshot_dt STRING",
    Tables.FEAT_CUSTOMER_BEHAVIOR: "snapshot_dt STRING",
    Tables.FEAT_CUSTOMER_LTV_HISTORY: "snapshot_month STRING",
    Tables.FEAT_PRODUCT_DEMAND: "week_start_dt STRING",
    Tables.FEAT_STORE_PERFORMANCE: "fiscal_period_id STRING",
    Tables.FEAT_BASKET_AFFINITY_PAIRS: "period_id STRING",
    Tables.FEAT_PRICE_ELASTICITY: "as_of_week STRING",
    Tables.MART_DAILY_STORE_SALES: "sale_dt STRING",
    Tables.MART_WEEKLY_CATEGORY_PERFORMANCE: "week_start_dt STRING",
    Tables.MART_CUSTOMER_360: "snapshot_dt STRING",
    Tables.MART_CUSTOMER_MODEL_SCORES: "score_dt STRING, model_family STRING",
    Tables.MART_DEMAND_FORECAST: "forecast_run_dt STRING",
    Tables.MART_PROMO_EFFECTIVENESS: "promo_end_month STRING",
    Tables.MART_INVENTORY_HEALTH: "snapshot_dt STRING",
    Tables.MART_MARGIN_SUMMARY: "fiscal_period_id STRING",
    Tables.MART_MARKET_BASKET_RECS: "period_id STRING",
    Tables.MART_EXEC_KPI_DASHBOARD: "report_dt STRING",
    Tables.AUDIT_JOB_RUN_LOG: "run_dt STRING",
    Tables.AUDIT_DQ_CHECK_RESULTS: "check_dt STRING",
    Tables.AUDIT_ROW_COUNT_RECON: "business_dt STRING",
    Tables.AUDIT_SLA_BREACH_LOG: "sla_dt STRING",
}

#: Landing feed -> raw table; landing files carry the raw columns in this order.
RAW_FEED_TABLES = {
    "pos_transactions": Tables.RAW_POS_TRANSACTIONS,
    "pos_line_items": Tables.RAW_POS_LINE_ITEMS,
    "ecom_orders": Tables.RAW_ECOM_ORDERS,
    "clickstream": Tables.RAW_CLICKSTREAM_EVENTS,
    "customer_master": Tables.RAW_CUSTOMER_MASTER,
    "loyalty_events": Tables.RAW_LOYALTY_EVENTS,
    "product_catalog": Tables.RAW_PRODUCT_CATALOG,
    "price_history": Tables.RAW_PRICE_HISTORY,
    "inventory_snapshot": Tables.RAW_INVENTORY_SNAPSHOT,
    "shipments": Tables.RAW_SHIPMENTS,
    "promotions": Tables.RAW_PROMOTIONS,
    "returns": Tables.RAW_RETURNS,
}

#: Views that are a row filter over one table (``SELECT * ... WHERE``) share its schema.
VIEW_SCHEMA_ALIASES = {
    Tables.V_CUSTOMER_CURRENT: Tables.DIM_CUSTOMER,
    Tables.V_PRODUCT_CURRENT: Tables.DIM_PRODUCT,
}

CHANGE_ADDED = "ADDED"
CHANGE_REMOVED = "REMOVED"
CHANGE_TYPE_CHANGED = "TYPE_CHANGED"
CHANGE_POSITION_CHANGED = "POSITION_CHANGED"

# -------------------------------------------------------------------------------------------
# Type model
# -------------------------------------------------------------------------------------------
PrimitiveSpec = namedtuple("PrimitiveSpec", "name")
DecimalSpec = namedtuple("DecimalSpec", "precision scale")
CharSpec = namedtuple("CharSpec", "kind length")
ArraySpec = namedtuple("ArraySpec", "element")
MapSpec = namedtuple("MapSpec", "key value")
StructSpec = namedtuple("StructSpec", "fields")
FieldSpec = namedtuple("FieldSpec", "name type comment")

_TYPE_SPECS = (PrimitiveSpec, DecimalSpec, CharSpec, ArraySpec, MapSpec, StructSpec)

_PRIMITIVE_ALIASES = {
    "STRING": "STRING",
    "INT": "INT",
    "INTEGER": "INT",
    "BIGINT": "BIGINT",
    "LONG": "BIGINT",
    "SMALLINT": "SMALLINT",
    "SHORT": "SMALLINT",
    "TINYINT": "TINYINT",
    "BYTE": "TINYINT",
    "DOUBLE": "DOUBLE",
    "FLOAT": "FLOAT",
    "REAL": "FLOAT",
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMP_LTZ": "TIMESTAMP",
    "TIMESTAMP_NTZ": "TIMESTAMP_NTZ",
    "BINARY": "BINARY",
    "VOID": "VOID",
}
_DECIMAL_WORDS = ("DECIMAL", "DEC", "NUMERIC")
_DEFAULT_DECIMAL = (10, 0)  # Hive and Spark default for a bare DECIMAL
_MAX_DECIMAL_PRECISION = 38

_SPARK_CLASS_FOR = {
    "STRING": "StringType",
    "INT": "IntegerType",
    "BIGINT": "LongType",
    "SMALLINT": "ShortType",
    "TINYINT": "ByteType",
    "DOUBLE": "DoubleType",
    "FLOAT": "FloatType",
    "BOOLEAN": "BooleanType",
    "DATE": "DateType",
    "TIMESTAMP": "TimestampType",
    "TIMESTAMP_NTZ": "TimestampNTZType",
    "BINARY": "BinaryType",
    "VOID": "NullType",
}
_PRIMITIVE_FOR_SPARK_CLASS = dict((cls, name) for name, cls in _SPARK_CLASS_FOR.items())

# safe Hive / parquet widenings for the drift report
_INTEGRAL_RANK = {"TINYINT": 1, "SMALLINT": 2, "INT": 3, "BIGINT": 4}


class DdlParseError(ValueError):
    """A DDL column list or type string could not be parsed."""


# -------------------------------------------------------------------------------------------
# Tokenizer / recursive-descent parser
# -------------------------------------------------------------------------------------------
_Token = namedtuple("_Token", "kind value pos")
_TOKEN_RE = re.compile(r"""
      (?P<ws>\s+)
    | (?P<quoted>`(?:[^`]|``)*`)
    | (?P<string>'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")
    | (?P<number>\d+)
    | (?P<ident>[A-Za-z_][A-Za-z0-9_]*)
    | (?P<punct>[<>(),:])
""", re.VERBOSE)


def _tokenize(text):
    tokens = []
    pos = 0
    length = len(text)
    while pos < length:
        match = _TOKEN_RE.match(text, pos)
        if not match:
            raise DdlParseError("unexpected character %r at position %d in %r" % (text[pos], pos, _snippet(text)))
        kind = match.lastgroup
        if kind != "ws":
            tokens.append(_Token(kind, match.group(kind), pos))
        pos = match.end()
    return tokens


def _snippet(text, limit=120):
    return text if len(text) <= limit else text[:limit] + "..."


def _unquote_identifier(token):
    if token.kind == "quoted":
        return token.value[1:-1].replace("``", "`")
    return token.value


def _unquote_string(value):
    body = value[1:-1]
    return re.sub(r"\\(.)", r"\1", body)


class _DdlParser(object):

    def __init__(self, text):
        if text is None:
            raise DdlParseError("DDL text must not be None")
        self.text = str(text)
        self.tokens = _tokenize(self.text)
        self.index = 0

    # -- token helpers ---------------------------------------------------------------------
    def _peek(self, offset=0):
        position = self.index + offset
        return self.tokens[position] if position < len(self.tokens) else None

    def _next(self, expected="a token"):
        token = self._peek()
        if token is None:
            raise DdlParseError("unexpected end of DDL, expected %s in %r" % (expected, _snippet(self.text)))
        self.index += 1
        return token

    def _peek_punct(self, char):
        token = self._peek()
        return token is not None and token.kind == "punct" and token.value == char

    def _expect_punct(self, char):
        token = self._next("'%s'" % char)
        if token.kind != "punct" or token.value != char:
            raise DdlParseError("expected '%s' at position %d, found %r in %r"
                                % (char, token.pos, token.value, _snippet(self.text)))

    def _expect_number(self):
        token = self._next("a number")
        if token.kind != "number":
            raise DdlParseError("expected a number at position %d, found %r" % (token.pos, token.value))
        return int(token.value)

    def at_end(self):
        return self.index >= len(self.tokens)

    # -- grammar ---------------------------------------------------------------------------
    def parse_columns(self):
        if not self.tokens:
            raise DdlParseError("empty column list")
        fields = [self.parse_field()]
        while not self.at_end():
            self._expect_punct(",")
            fields.append(self.parse_field())
        names = [f.name.lower() for f in fields]
        duplicates = sorted(set(n for n in names if names.count(n) > 1))
        if duplicates:
            raise DdlParseError("duplicate column(s) %s in %r" % (", ".join(duplicates), _snippet(self.text)))
        return fields

    def parse_single_type(self):
        spec = self.parse_type()
        if not self.at_end():
            token = self._peek()
            raise DdlParseError("trailing input %r at position %d in type %r" % (token.value, token.pos, self.text))
        return spec

    def parse_field(self):
        token = self._next("a column name")
        if token.kind not in ("ident", "quoted"):
            raise DdlParseError("expected a column name at position %d, found %r" % (token.pos, token.value))
        name = _unquote_identifier(token)
        if self._peek_punct(":"):
            self.index += 1
        spec = self.parse_type()
        comment = None
        upcoming = self._peek()
        if upcoming is not None and upcoming.kind == "ident" and upcoming.value.upper() == "COMMENT":
            self.index += 1
            text_token = self._next("a quoted comment")
            if text_token.kind != "string":
                raise DdlParseError("COMMENT must be followed by a quoted string (position %d)" % text_token.pos)
            comment = _unquote_string(text_token.value)
        return FieldSpec(name, spec, comment)

    def parse_type(self):
        token = self._next("a type")
        if token.kind != "ident":
            raise DdlParseError("expected a type name at position %d, found %r" % (token.pos, token.value))
        word = token.value.upper()
        if word == "ARRAY":
            self._expect_punct("<")
            element = self.parse_type()
            self._expect_punct(">")
            return ArraySpec(element)
        if word == "MAP":
            self._expect_punct("<")
            key = self.parse_type()
            self._expect_punct(",")
            value = self.parse_type()
            self._expect_punct(">")
            if not isinstance(key, (PrimitiveSpec, DecimalSpec, CharSpec)):
                raise DdlParseError("MAP keys must be primitive, got %s" % render_type(key))
            return MapSpec(key, value)
        if word == "STRUCT":
            self._expect_punct("<")
            fields = [self.parse_field()]
            while self._peek_punct(","):
                self.index += 1
                fields.append(self.parse_field())
            self._expect_punct(">")
            return StructSpec(tuple(fields))
        if word in _DECIMAL_WORDS:
            precision, scale = _DEFAULT_DECIMAL
            if self._peek_punct("("):
                self.index += 1
                precision = self._expect_number()
                scale = 0
                if self._peek_punct(","):
                    self.index += 1
                    scale = self._expect_number()
                self._expect_punct(")")
            if not 1 <= precision <= _MAX_DECIMAL_PRECISION or not 0 <= scale <= precision:
                raise DdlParseError("invalid DECIMAL(%d,%d)" % (precision, scale))
            return DecimalSpec(precision, scale)
        if word in ("CHAR", "VARCHAR"):
            self._expect_punct("(")
            length = self._expect_number()
            self._expect_punct(")")
            return CharSpec(word, length)
        if word == "DOUBLE":
            upcoming = self._peek()
            if upcoming is not None and upcoming.kind == "ident" and upcoming.value.upper() == "PRECISION":
                self.index += 1
        if word == "UNIONTYPE":
            raise DdlParseError("UNIONTYPE is not supported (position %d)" % token.pos)
        canonical = _PRIMITIVE_ALIASES.get(word)
        if canonical is None:
            raise DdlParseError("unknown type %r at position %d in %r" % (token.value, token.pos, _snippet(self.text)))
        return PrimitiveSpec(canonical)


# -------------------------------------------------------------------------------------------
# rendering and Spark conversion
# -------------------------------------------------------------------------------------------
def parse_type(type_text):
    """Parse one Hive/Spark type string (``ARRAY<STRUCT<a:INT>>``) into the type model."""
    return _DdlParser(type_text).parse_single_type()


def parse_ddl_columns(ddl):
    """Parse ``"col TYPE [COMMENT '...'], ..."`` into a list of ``FieldSpec``."""
    return _DdlParser(ddl).parse_columns()


def render_type(spec, lowercase_fields=False):
    """Render a type spec as Hive DDL (upper-case keywords, no blanks)."""
    if isinstance(spec, PrimitiveSpec):
        return spec.name
    if isinstance(spec, DecimalSpec):
        return "DECIMAL(%d,%d)" % (spec.precision, spec.scale)
    if isinstance(spec, CharSpec):
        return "%s(%d)" % (spec.kind, spec.length)
    if isinstance(spec, ArraySpec):
        return "ARRAY<%s>" % render_type(spec.element, lowercase_fields)
    if isinstance(spec, MapSpec):
        return "MAP<%s,%s>" % (render_type(spec.key, lowercase_fields), render_type(spec.value, lowercase_fields))
    if isinstance(spec, StructSpec):
        parts = []
        for field in spec.fields:
            name = field.name.lower() if lowercase_fields else field.name
            parts.append("%s:%s" % (name, render_type(field.type, lowercase_fields)))
        return "STRUCT<%s>" % ",".join(parts)
    raise TypeError("not a type spec: %r" % (spec,))


def _spark_types():
    from pyspark.sql import types  # imported lazily: the registry must load without Spark
    return types


def _is_spark_datatype(value):
    return hasattr(value, "simpleString") and hasattr(value, "jsonValue") and not isinstance(value, type)


def from_spark_type(data_type):
    """Spark ``DataType`` -> type spec."""
    class_name = type(data_type).__name__
    if class_name == "DecimalType":
        return DecimalSpec(data_type.precision, data_type.scale)
    if class_name == "ArrayType":
        return ArraySpec(from_spark_type(data_type.elementType))
    if class_name == "MapType":
        return MapSpec(from_spark_type(data_type.keyType), from_spark_type(data_type.valueType))
    if class_name == "StructType":
        return StructSpec(tuple(
            FieldSpec(f.name, from_spark_type(f.dataType), (f.metadata or {}).get("comment"))
            for f in data_type.fields))
    if class_name in ("CharType", "VarcharType"):
        return CharSpec("CHAR" if class_name == "CharType" else "VARCHAR", data_type.length)
    if class_name in _PRIMITIVE_FOR_SPARK_CLASS:
        return PrimitiveSpec(_PRIMITIVE_FOR_SPARK_CLASS[class_name])
    # user defined / interval types: fall back to Spark's own rendering
    return parse_type(data_type.simpleString())


def _coerce_spec(value):
    if isinstance(value, _TYPE_SPECS):
        return value
    if isinstance(value, str):
        return parse_type(value)
    if _is_spark_datatype(value):
        return from_spark_type(value)
    raise TypeError("cannot interpret %r as a column type" % (value,))


def canonical_type(value):
    """Canonical DDL of a type string, spec or Spark DataType (struct field names lower-cased)."""
    return render_type(_coerce_spec(value), lowercase_fields=True)


def to_spark_type(value):
    """Type string / spec -> Spark ``DataType`` (CHAR/VARCHAR map to StringType like Spark 2.4)."""
    spec = _coerce_spec(value)
    types = _spark_types()
    if isinstance(spec, PrimitiveSpec):
        cls = getattr(types, _SPARK_CLASS_FOR[spec.name], None)
        if cls is None:
            raise DdlParseError("%s is not supported by the installed Spark version" % spec.name)
        return cls()
    if isinstance(spec, DecimalSpec):
        return types.DecimalType(spec.precision, spec.scale)
    if isinstance(spec, CharSpec):
        return types.StringType()
    if isinstance(spec, ArraySpec):
        return types.ArrayType(to_spark_type(spec.element), True)
    if isinstance(spec, MapSpec):
        return types.MapType(to_spark_type(spec.key), to_spark_type(spec.value), True)
    if isinstance(spec, StructSpec):
        return types.StructType([_to_struct_field(field) for field in spec.fields])
    raise TypeError("not a type spec: %r" % (spec,))


def _to_struct_field(field):
    types = _spark_types()
    metadata = {"comment": field.comment} if field.comment else {}
    return types.StructField(field.name, to_spark_type(field.type), True, metadata)


def parse_ddl_schema(ddl):
    """DDL column list -> ``StructType`` (nested STRUCT/ARRAY/MAP and DECIMAL(p,s) supported)."""
    types = _spark_types()
    return types.StructType([_to_struct_field(field) for field in parse_ddl_columns(ddl)])


# -------------------------------------------------------------------------------------------
# registry lookups
# -------------------------------------------------------------------------------------------
_COLUMN_CACHE = {}


def _cached_columns(ddl):
    if ddl not in _COLUMN_CACHE:
        _COLUMN_CACHE[ddl] = tuple(parse_ddl_columns(ddl))
    return _COLUMN_CACHE[ddl]


def _resolve_schema_table(name):
    key = normalize_name(name)
    if key in TABLE_SCHEMAS:
        return key
    if key in VIEW_SCHEMA_ALIASES:
        return VIEW_SCHEMA_ALIASES[key]
    meta = TABLE_METADATA.get(key)
    if meta is not None and meta["kind"] == "view":
        raise UnknownTableError("no schema is registered for view %s; build it from %s"
                                % (key, ", ".join(meta["base_tables"])))
    raise UnknownTableError("no schema registered for table %r" % (name,))


def _fields(name, include_partitions):
    table = _resolve_schema_table(name)
    fields = list(_cached_columns(TABLE_SCHEMAS[table]))
    if include_partitions and table in PARTITION_SCHEMAS:
        fields.extend(_cached_columns(PARTITION_SCHEMAS[table]))
    return fields


def ddl_columns(name, include_partitions=False):
    """``[(column, TYPE), ...]`` of a table in DDL order."""
    return [(f.name, render_type(f.type)) for f in _fields(name, include_partitions)]


def partition_ddl_columns(name):
    """``[(column, TYPE), ...]`` of the partition columns (``[]`` when unpartitioned)."""
    ddl = PARTITION_SCHEMAS.get(_resolve_schema_table(name))
    return [(f.name, render_type(f.type)) for f in _cached_columns(ddl)] if ddl else []


def column_names(name, include_partitions=False):
    return [f.name for f in _fields(name, include_partitions)]


def table_ddl(name, include_partitions=False):
    """Column list of a table as one DDL string."""
    return ", ".join("%s %s" % pair for pair in ddl_columns(name, include_partitions))


def get_table_schema(name, include_partitions=False):
    """``StructType`` of a table; partition columns last when ``include_partitions``."""
    types = _spark_types()
    return types.StructType([_to_struct_field(f) for f in _fields(name, include_partitions)])


def get_partition_schema(name):
    types = _spark_types()
    table = _resolve_schema_table(name)
    ddl = PARTITION_SCHEMAS.get(table)
    return types.StructType([_to_struct_field(f) for f in _cached_columns(ddl)] if ddl else [])


def raw_table_for(feed_or_table):
    key = normalize_name(feed_or_table)
    if key in RAW_FEED_TABLES:
        return RAW_FEED_TABLES[key]
    if key in RAW_FEED_TABLES.values():
        return key
    raise UnknownTableError("unknown feed %r (known: %s)" % (feed_or_table, ", ".join(sorted(RAW_FEED_TABLES))))


def get_raw_schema(feed):
    """Schema of the landing records of a feed (= raw table data columns, no partitions)."""
    return get_table_schema(raw_table_for(feed), include_partitions=False)


# -------------------------------------------------------------------------------------------
# DDL rendering and comparison
# -------------------------------------------------------------------------------------------
def _schema_entries(schema):
    """Normalise the accepted schema flavours into ``[(name, spec), ...]``."""
    if schema is None:
        raise TypeError("schema must not be None")
    if hasattr(schema, "schema") and hasattr(getattr(schema, "schema"), "fields"):
        schema = schema.schema  # a DataFrame
    if hasattr(schema, "fields") and not isinstance(schema, (str, dict)):
        return [(f.name, from_spark_type(f.dataType)) for f in schema.fields]
    if isinstance(schema, str):
        text = schema.strip()
        try:
            known = normalize_name(text) in TABLE_SCHEMAS or normalize_name(text) in VIEW_SCHEMA_ALIASES
        except ValueError:
            known = False
        if known:
            return [(f.name, f.type) for f in _fields(text, include_partitions=True)]
        return [(f.name, f.type) for f in parse_ddl_columns(text)]
    if isinstance(schema, dict):
        return [(str(k), _coerce_spec(v)) for k, v in schema.items()]
    entries = []
    for item in schema:
        if hasattr(item, "name") and hasattr(item, "dataType"):
            entries.append((item.name, from_spark_type(item.dataType)))
        elif isinstance(item, FieldSpec):
            entries.append((item.name, item.type))
        else:
            name, type_value = item
            entries.append((str(name), _coerce_spec(type_value)))
    return entries


def to_ddl(schema):
    """Render any accepted schema flavour (StructType, DataFrame, pairs, DDL) as a column list."""
    return ", ".join("%s %s" % (name, render_type(spec)) for name, spec in _schema_entries(schema))


def is_widening(expected_type, observed_type):
    """True when ``observed`` can hold every value of ``expected`` (INT -> BIGINT etc.)."""
    old = _coerce_spec(expected_type)
    new = _coerce_spec(observed_type)
    if canonical_type(old) == canonical_type(new):
        return True
    if isinstance(old, PrimitiveSpec) and isinstance(new, PrimitiveSpec):
        if old.name in _INTEGRAL_RANK and new.name in _INTEGRAL_RANK:
            return _INTEGRAL_RANK[new.name] > _INTEGRAL_RANK[old.name]
        if old.name == "FLOAT" and new.name == "DOUBLE":
            return True
        if old.name in _INTEGRAL_RANK and new.name == "DOUBLE":
            return _INTEGRAL_RANK[old.name] <= _INTEGRAL_RANK["INT"]
        return False
    if isinstance(old, DecimalSpec) and isinstance(new, DecimalSpec):
        return new.scale >= old.scale and (new.precision - new.scale) >= (old.precision - old.scale)
    if isinstance(old, PrimitiveSpec) and old.name in _INTEGRAL_RANK and isinstance(new, DecimalSpec):
        digits = {"TINYINT": 3, "SMALLINT": 5, "INT": 10, "BIGINT": 19}[old.name]
        return new.precision - new.scale >= digits
    if isinstance(old, CharSpec) and isinstance(new, PrimitiveSpec) and new.name == "STRING":
        return True
    return False


def compare_schemas(expected, actual, check_order=False):
    """Differences between an expected and an observed schema.

    Both sides may be a ``StructType``, a DataFrame, a DDL column list, ``[(name, type)]``
    pairs, a ``{name: type}`` dict or a registered table name (which includes its partition
    columns, as the metastore reports them).  Column names compare case-insensitively.

    Returns a list of ``{"column_name", "change_type", "expected_type", "observed_type"}``
    dicts; ``change_type`` is ``ADDED`` (only in ``actual``), ``REMOVED`` (only in
    ``expected``) or ``TYPE_CHANGED``.  With ``check_order`` common columns whose relative
    position differs are reported as ``POSITION_CHANGED`` - relevant for positional
    ``insertInto`` writes.
    """
    expected_entries = _schema_entries(expected)
    actual_entries = _schema_entries(actual)
    exp = OrderedDict((name.lower(), (name, spec)) for name, spec in expected_entries)
    act = OrderedDict((name.lower(), (name, spec)) for name, spec in actual_entries)

    changes = []
    for key, (name, spec) in exp.items():
        if key not in act:
            changes.append(_change(name, CHANGE_REMOVED, spec, None))
            continue
        observed = act[key][1]
        if canonical_type(spec) != canonical_type(observed):
            changes.append(_change(name, CHANGE_TYPE_CHANGED, spec, observed))
    for key, (name, spec) in act.items():
        if key not in exp:
            changes.append(_change(name, CHANGE_ADDED, None, spec))

    if check_order:
        common_expected = [k for k in exp if k in act]
        common_actual = [k for k in act if k in exp]
        for position, key in enumerate(common_expected):
            if common_actual[position] != key:
                changes.append(_change(exp[key][0], CHANGE_POSITION_CHANGED, exp[key][1], act[key][1]))
    return changes


def _change(column_name, change_type, expected_spec, observed_spec):
    return {
        "column_name": column_name,
        "change_type": change_type,
        "expected_type": render_type(expected_spec) if expected_spec is not None else None,
        "observed_type": render_type(observed_spec) if observed_spec is not None else None,
    }


# -------------------------------------------------------------------------------------------
# consistency check (also run by tests/unit/common/test_schema_registry.py)
# -------------------------------------------------------------------------------------------
def validate_registry():
    """Cross-check this module against table_registry; returns a list of problems."""
    problems = []
    registered = [name for name, meta in TABLE_METADATA.items() if meta["kind"] == "table"]
    for name in registered:
        if name not in TABLE_SCHEMAS:
            problems.append("%s: no TABLE_SCHEMAS entry" % name)
    for name in TABLE_SCHEMAS:
        if name not in TABLE_METADATA or TABLE_METADATA[name]["kind"] != "table":
            problems.append("%s: TABLE_SCHEMAS entry for an unregistered table" % name)
    for name in registered:
        if name not in TABLE_SCHEMAS:
            continue
        meta = TABLE_METADATA[name]
        try:
            data_cols = [f.name for f in _cached_columns(TABLE_SCHEMAS[name])]
            part_cols = [f.name for f in _cached_columns(PARTITION_SCHEMAS[name])] if name in PARTITION_SCHEMAS else []
        except DdlParseError as exc:
            problems.append("%s: %s" % (name, exc))
            continue
        if tuple(part_cols) != tuple(meta["partition_cols"]):
            problems.append("%s: partition columns %s differ from table_registry %s"
                            % (name, part_cols, list(meta["partition_cols"])))
        overlap = set(c.lower() for c in data_cols) & set(c.lower() for c in part_cols)
        if overlap:
            problems.append("%s: partition column(s) repeated in data columns: %s" % (name, sorted(overlap)))
        for col in tuple(meta["bucket_cols"]) + tuple(meta["sort_cols"]):
            if col not in data_cols:
                problems.append("%s: bucket/sort column %s is not a data column" % (name, col))
    for name in PARTITION_SCHEMAS:
        if name not in TABLE_SCHEMAS:
            problems.append("%s: PARTITION_SCHEMAS entry without TABLE_SCHEMAS entry" % name)
    raw_tables = set(n for n in registered if TABLE_METADATA[n]["layer"] == "raw")
    if set(RAW_FEED_TABLES.values()) != raw_tables:
        problems.append("RAW_FEED_TABLES does not cover the raw layer exactly")
    for feed, table in RAW_FEED_TABLES.items():
        if TABLE_METADATA.get(table, {}).get("feed") != feed:
            problems.append("RAW_FEED_TABLES[%s] = %s but table_registry says feed %s"
                            % (feed, table, TABLE_METADATA.get(table, {}).get("feed")))
    for view, table in VIEW_SCHEMA_ALIASES.items():
        if TABLE_METADATA.get(view, {}).get("kind") != "view" or table not in TABLE_SCHEMAS:
            problems.append("VIEW_SCHEMA_ALIASES[%s] -> %s is inconsistent" % (view, table))
    return problems


def main(argv=None):
    parser = argparse.ArgumentParser(description="Print or check the registered table schemas.")
    parser.add_argument("--table", help="print the columns of one table (partition columns marked)")
    parser.add_argument("--layer", help="list the tables of a layer with their column counts")
    parser.add_argument("--check", action="store_true", help="validate the registry against table_registry")
    args = parser.parse_args(argv)

    if args.check:
        problems = validate_registry()
        for problem in problems:
            print("PROBLEM: %s" % problem)
        print("%d table schemas checked, %d problem(s)" % (len(TABLE_SCHEMAS), len(problems)))
        return 1 if problems else 0
    if args.table:
        partition_names = set(name for name, _ in partition_ddl_columns(args.table))
        for column, type_text in ddl_columns(args.table, include_partitions=True):
            marker = "  (partition)" if column in partition_names else ""
            print("%-32s %s%s" % (column, type_text, marker))
        return 0
    for name, meta in TABLE_METADATA.items():
        if meta["kind"] != "table" or (args.layer and meta["layer"] != args.layer):
            continue
        print("%-50s %3d columns  partitions=%s" % (name, len(column_names(name)), ",".join(meta["partition_cols"]) or "-"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
