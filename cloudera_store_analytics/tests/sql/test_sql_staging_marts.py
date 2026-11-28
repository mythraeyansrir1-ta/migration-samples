"""Static checks of the staging loads (``sql/staging``) and the mart / heavy SQL (``sql/marts``).

No Hive, Impala or Spark is needed - the files are lexed with the same rules as
``store_analytics.common.sql_runner`` (comments, quotes, top-level semicolons):

* every ``${hivevar:...}`` used is documented in the header "Parameters" block or set in the file with
  ``SET hivevar:``, every documented parameter is used, and the file renders with sample values
  (through ``sql_runner.render_sql`` when the package is importable)
* every table the SQL touches is in the catalogue (BLUEPRINT section 6, mirrored in CATALOG below) or is a
  ``tmp_*`` scratch table created - and dropped again - in the same file
* INSERT targets are exactly the documented writers of each file, the SELECT feeding an INSERT has the
  target's columns in table order (Hive inserts by position), and ``alias.column`` references resolve
* the two files read by ExecKpiBuildJob through ``query_file`` hold a single query with the KPI row shape
* when ``sql/ddl`` and ``sql/views`` are complete, every referenced object is declared there too
"""
import glob
import io
import os
import re
from collections import OrderedDict

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SQL_ROOT = os.path.join(REPO_ROOT, "sql")

# ------------------------------------------------------------------------------------------------------
# Catalogue: table -> columns in DDL order, then partition columns after "|".
# ------------------------------------------------------------------------------------------------------
_CATALOG_SPEC = """
synth_raw.pos_transactions_raw: txn_id store_id register_id txn_ts business_date cashier_id loyalty_id txn_type tender_type item_count subtotal_amt discount_amt tax_amt total_amt currency_cd source_system record_hash | ingest_dt
synth_raw.pos_line_items_raw: txn_id line_nbr store_id business_date sku_id upc qty unit_price ext_price line_discount_amt promo_id tax_code return_flag | ingest_dt
synth_raw.ecom_orders_raw: order_id order_ts customer_ref loyalty_id channel ship_to items payment order_status fulfillment_store_id device_info | ingest_dt
synth_raw.clickstream_events_raw: event_id event_ts anonymous_id loyalty_id event_type page_url referrer_url sku_id search_term order_id user_agent geo properties | ingest_dt ingest_hour
synth_raw.customer_master_raw: customer_ref loyalty_id first_name last_name email phone birth_date gender_cd address_line1 city region_cd postal_cd country_cd enrollment_date loyalty_tier marketing_opt_in preferred_store_id cdc_op cdc_ts | ingest_dt
synth_raw.loyalty_events_raw: event_id loyalty_id event_type points event_ts txn_id store_id channel reason_cd tier_before tier_after | ingest_dt
synth_raw.product_catalog_raw: sku_id upc product_name brand dept_cd dept_name category_cd category_name subcategory_cd subcategory_name supplier_id unit_cost list_price uom pack_size launch_date discontinue_date private_label_flag attributes_json | ingest_dt
synth_raw.price_history_raw: sku_id store_id price_type price effective_start_date effective_end_date change_reason change_ts | ingest_dt
synth_raw.inventory_snapshot_raw: store_id sku_id on_hand_qty on_order_qty in_transit_qty reserved_qty safety_stock_qty snapshot_ts location_type | snapshot_dt
synth_raw.shipments_raw: shipment_id po_number supplier_id origin_dc_id dest_store_id sku_id shipped_qty received_qty ship_ts expected_arrival_date received_ts carrier_cd shipment_status | ingest_dt
synth_raw.promotions_raw: promo_id promo_name promo_type discount_value start_date end_date channels eligible_skus eligible_stores funding_supplier_id budget_amt terms | ingest_dt
synth_raw.returns_raw: return_id original_txn_id original_order_id store_id sku_id return_qty refund_amt return_reason_cd return_ts channel condition_cd restock_flag | ingest_dt
synth_stage.stg_pos_transactions: txn_id store_id register_id txn_ts cashier_id loyalty_id txn_type tender_type item_count subtotal_amt discount_amt tax_amt total_amt currency_cd source_system record_hash dup_count ingest_dt load_ts | business_dt
synth_stage.stg_pos_line_items: txn_id line_nbr store_id sku_id upc qty unit_price ext_price line_discount_amt promo_id tax_code return_flag ingest_dt load_ts | business_dt
synth_stage.stg_ecom_orders: order_id order_ts customer_ref loyalty_id channel ship_to items item_count payment_method payment_amt currency_cd order_status fulfillment_store_id device_type app_version ingest_dt load_ts | order_dt
synth_stage.stg_clickstream_events: event_id event_ts anonymous_id loyalty_id event_type page_url page_type referrer_domain sku_id search_term order_id device_type browser geo_country_cd geo_region_cd properties is_bot ingest_dt ingest_hour load_ts | event_dt
synth_stage.stg_customer_cdc: customer_ref loyalty_id first_name last_name email_hash email_domain phone_hash birth_year gender_cd address enrollment_date loyalty_tier marketing_opt_in preferred_store_id cdc_op cdc_ts record_hash load_ts | ingest_dt
synth_stage.stg_loyalty_events: event_id loyalty_id event_type points event_ts txn_id store_id channel reason_cd tier_before tier_after ingest_dt load_ts | event_dt
synth_stage.stg_product: sku_id upc product_name brand dept_cd dept_name category_cd category_name subcategory_cd subcategory_name supplier_id unit_cost list_price uom pack_size launch_date discontinue_date private_label_flag attributes record_hash ingest_dt load_ts |
synth_stage.stg_price_history: sku_id store_id price_type price effective_start_date effective_end_date change_reason change_ts is_chain_wide load_ts | ingest_dt
synth_stage.stg_inventory_snapshot: store_id sku_id on_hand_qty on_order_qty in_transit_qty reserved_qty safety_stock_qty snapshot_ts location_type load_ts | snapshot_dt
synth_stage.stg_shipments: shipment_id po_number supplier_id origin_dc_id dest_store_id sku_id shipped_qty received_qty ship_ts expected_arrival_date received_ts carrier_cd shipment_status transit_days is_late ingest_dt load_ts | ship_dt
synth_stage.stg_promotions: promo_id promo_name promo_type discount_value start_date end_date channels eligible_skus eligible_stores funding_supplier_id budget_amt terms ingest_dt load_ts |
synth_stage.stg_returns: return_id original_txn_id original_order_id store_id sku_id return_qty refund_amt return_reason_cd return_ts channel condition_cd restock_flag ingest_dt load_ts | return_dt
synth_stage.stg_store: store_id store_name store_format region_cd district_cd address latitude longitude open_date close_date sq_footage manager_emp_id timezone currency_cd extract_ts load_ts |
synth_stage.stg_fx_rates: from_currency_cd to_currency_cd rate rate_type source_ts is_carried_forward load_ts | rate_dt
synth_core.dim_date: date_sk calendar_date day_of_week day_name is_weekend week_start_date month_start_date fiscal_year fiscal_quarter fiscal_period fiscal_week fiscal_period_id fiscal_period_start_date fiscal_period_end_date is_fiscal_period_end holiday_name is_holiday season_cd same_day_ly_date load_ts |
synth_core.dim_store: store_sk store_id store_name store_format region_cd region_name district_cd address geo open_date close_date sq_footage timezone currency_cd is_active is_comparable scd_hash load_ts |
synth_core.dim_product: product_sk sku_id upc product_name brand dept_cd dept_name category_cd category_name subcategory_cd subcategory_name supplier_id unit_cost list_price private_label_flag attributes scd_hash effective_start_ts effective_end_ts is_current load_ts |
synth_core.dim_customer: customer_sk customer_ref loyalty_id first_name last_name email_hash email_domain phone_hash birth_year age_band gender_cd address enrollment_date loyalty_tier marketing_opt_in preferred_store_id contact_channels scd_hash effective_start_ts effective_end_ts is_current is_deleted load_ts |
synth_core.dim_supplier: supplier_sk supplier_id supplier_name country_cd lead_time_days min_order_qty payment_terms rating rating_band active_flag extract_ts load_ts |
synth_core.dim_promotion: promo_sk promo_id promo_name promo_type discount_value start_date end_date duration_days channels eligible_sku_count eligible_store_count is_chain_wide funding_supplier_id budget_amt terms load_ts |
synth_core.fact_sales_line: sales_line_id txn_id line_nbr channel store_sk store_id product_sk sku_id customer_sk loyalty_id date_sk sale_ts qty unit_price gross_amt line_discount_amt allocated_txn_discount_amt net_amt tax_amt unit_cost cost_amt margin_amt promo_id promo_sk currency_cd fx_rate_to_usd net_amt_usd is_return is_late_arrival source_system load_ts | sale_dt
synth_core.fact_sales_txn: txn_id channel store_sk store_id customer_sk loyalty_id date_sk sale_ts line_count unit_count gross_amt discount_amt net_amt tax_amt cost_amt margin_amt net_amt_usd tender_type has_promo distinct_category_cnt is_return_txn load_ts | sale_dt
synth_core.fact_returns: return_id original_txn_id original_sale_dt channel store_sk store_id product_sk sku_id customer_sk loyalty_id return_qty refund_amt refund_amt_usd return_reason_cd return_reason_group condition_cd restock_flag days_since_purchase is_fraud_suspect load_ts | return_dt
synth_core.fact_inventory_daily: store_sk store_id product_sk sku_id on_hand_qty on_order_qty in_transit_qty reserved_qty available_qty safety_stock_qty is_stockout is_below_safety inventory_value_cost avg_daily_units_28d days_of_supply load_ts | snapshot_dt
synth_core.fact_loyalty_ledger: event_id customer_sk loyalty_id event_type points running_points_balance txn_id store_sk channel reason_cd tier_before tier_after event_ts load_ts | event_dt
synth_core.fact_web_sessions: session_id anonymous_id loyalty_id customer_sk session_start_ts session_end_ts duration_sec event_count page_views product_views searches add_to_cart_cnt checkout_start_flag purchase_flag order_id order_net_amt entry_page_type exit_page_type referrer_domain traffic_source device_type geo_country_cd viewed_skus event_type_counts is_bot load_ts | session_dt
synth_core.bridge_price_promo_daily: product_sk sku_id store_sk store_id regular_price effective_price price_type active_promo_ids best_promo_id best_promo_discount_pct is_on_promo is_clearance price_change_flag days_since_price_change load_ts | calendar_dt
synth_features.customer_rfm_daily: customer_sk loyalty_id recency_days frequency_90d frequency_365d monetary_90d monetary_365d avg_basket_value_365d r_score f_score m_score rfm_segment first_purchase_dt last_purchase_dt tenure_days load_ts | snapshot_dt
synth_features.customer_behavior_features: customer_sk loyalty_id channel_mix preferred_channel category_share top_category_cd distinct_categories_365d distinct_stores_365d promo_purchase_ratio return_rate_365d avg_days_between_purchases web_sessions_30d web_product_views_30d web_add_to_cart_30d web_purchases_30d cart_abandon_rate_30d web_conversion_rate_90d days_since_last_web_visit points_balance points_redeemed_365d tier_changes_365d load_ts | snapshot_dt
synth_features.customer_ltv_history: customer_sk loyalty_id cohort_month months_active months_since_first_purchase cumulative_net_amt cumulative_margin_amt trailing_12m_net_amt trailing_12m_margin_amt trailing_12m_txn_cnt predicted_ltv_36m ltv_decile churn_flag_next_90d load_ts | snapshot_month
synth_features.product_demand_features: product_sk sku_id store_sk store_id category_cd units_sold_wk net_amt_wk units_lag_1w units_lag_2w units_lag_4w units_lag_52w units_ma_4w units_ma_13w units_std_13w avg_effective_price promo_days_in_week stockout_days_in_week holiday_flag seasonality_index trend_slope_13w load_ts | week_start_dt
synth_features.store_performance_features: store_sk store_id net_sales_amt comp_sales_growth_pct txn_count avg_ticket units_per_txn margin_pct return_rate stockout_rate loyalty_penetration_pct sales_per_sqft store_cluster_id cluster_label load_ts | fiscal_period_id
synth_features.basket_affinity_pairs: antecedent_sku consequent_sku antecedent_category_cd consequent_category_cd store_cluster_id pair_txn_count antecedent_txn_count consequent_txn_count total_txn_count support confidence lift conviction load_ts | period_id
synth_features.price_elasticity_features: product_sk sku_id category_cd store_cluster_id weeks_observed avg_price price_cv elasticity_coef elasticity_std_err r_squared promo_lift_pct cross_elasticity_top_sku cross_elasticity_coef elasticity_band load_ts | as_of_week
synth_mart.daily_store_sales: store_id store_name region_cd district_cd store_format channel txn_count unit_count gross_amt discount_amt net_amt tax_amt cost_amt margin_amt margin_pct return_amt net_after_returns_amt avg_ticket loyalty_txn_pct promo_sales_pct ly_net_amt yoy_growth_pct load_ts | sale_dt
synth_mart.weekly_category_performance: dept_cd dept_name category_cd category_name region_cd channel net_amt units margin_amt margin_pct promo_net_amt promo_share_pct return_amt return_rate stockout_rate net_amt_rank_in_dept share_of_dept_pct wow_growth_pct yoy_growth_pct load_ts | week_start_dt
synth_mart.customer_360: customer_sk loyalty_id customer_ref age_band gender_cd region_cd preferred_store_id loyalty_tier enrollment_date tenure_days rfm_segment r_score f_score m_score monetary_365d frequency_365d preferred_channel top_category_cd promo_purchase_ratio return_rate_365d web_conversion_rate_90d cart_abandon_rate_30d points_balance predicted_ltv_36m ltv_decile churn_score churn_risk_band propensity_top_category propensity_top_score customer_segment marketing_opt_in next_best_action load_ts | snapshot_dt
synth_mart.customer_model_scores: customer_sk loyalty_id model_name model_version score score_band score_details top_drivers is_champion scored_ts load_ts | score_dt model_family
synth_mart.demand_forecast: product_sk sku_id store_sk store_id forecast_week_start_dt horizon_week forecast_units forecast_lower forecast_upper price_adjustment_factor model_name model_version load_ts | forecast_run_dt
synth_mart.promo_effectiveness: promo_id promo_name promo_type category_cd region_cd promo_days baseline_units promo_units incremental_units uplift_pct baseline_net_amt promo_net_amt incremental_net_amt incremental_margin_amt discount_cost_amt supplier_funding_amt roi halo_net_amt cannibalization_net_amt post_promo_dip_pct avg_elasticity effectiveness_band load_ts | promo_end_month
synth_mart.inventory_health: store_id sku_id category_cd abc_class xyz_class on_hand_qty available_qty days_of_supply forecast_units_next_4w projected_stockout_date stockout_risk_band overstock_flag aged_inventory_flag reorder_point recommended_order_qty supplier_id supplier_lead_time_days avg_fill_rate_90d late_shipment_rate_90d load_ts | snapshot_dt
synth_mart.margin_summary: region_cd store_format dept_cd category_cd channel gross_sales_amt discount_amt net_sales_amt returns_amt cogs_amt gross_margin_amt gross_margin_pct promo_funding_amt shrink_proxy_amt net_margin_amt net_margin_pct ly_net_margin_pct margin_bps_change load_ts | fiscal_period_id
synth_mart.market_basket_recommendations: store_cluster_id sku_id product_name recommended_sku recommended_product_name rec_rank lift confidence support same_category_flag load_ts | period_id
synth_mart.exec_kpi_dashboard: kpi_group kpi_name region_cd channel kpi_value kpi_value_ly kpi_target variance_to_target_pct yoy_change_pct status_rag kpi_detail load_ts | report_dt
synth_audit.job_run_log: run_id job_name pipeline env status run_date start_ts end_ts duration_sec input_tables output_tables metrics error_message yarn_app_id oozie_workflow_id submitted_by load_ts | run_dt
synth_audit.dq_check_results: check_id run_id rule_id rule_type table_name column_name severity status observed_value threshold_value failed_row_count total_row_count sample_failures details checked_ts load_ts | check_dt
synth_audit.row_count_reconciliation: recon_id feed_name source_layer target_layer source_object target_object source_count target_count reject_count variance variance_pct tolerance_pct status checked_ts load_ts | business_dt
synth_audit.sla_breach_log: breach_id pipeline job_name sla_type expected_ts actual_ts delay_minutes severity notified_channels ticket_ref resolved_flag load_ts | sla_dt
synth_core.v_sales_enriched: sales_line_id txn_id line_nbr channel store_sk store_id product_sk sku_id customer_sk loyalty_id date_sk sale_ts qty unit_price gross_amt line_discount_amt allocated_txn_discount_amt net_amt tax_amt unit_cost cost_amt margin_amt promo_id promo_sk currency_cd fx_rate_to_usd net_amt_usd is_return is_late_arrival source_system load_ts sale_dt product_name brand dept_cd dept_name category_cd category_name subcategory_cd subcategory_name private_label_flag store_name store_format region_cd region_name district_cd is_comparable fiscal_year fiscal_period fiscal_week fiscal_period_id week_start_date is_holiday promo_type |
synth_core.v_customer_current: customer_sk customer_ref loyalty_id first_name last_name email_hash email_domain phone_hash birth_year age_band gender_cd address enrollment_date loyalty_tier marketing_opt_in preferred_store_id contact_channels scd_hash effective_start_ts effective_end_ts is_current is_deleted load_ts |
synth_core.v_product_current: product_sk sku_id upc product_name brand dept_cd dept_name category_cd category_name subcategory_cd subcategory_name supplier_id unit_cost list_price private_label_flag attributes scd_hash effective_start_ts effective_end_ts is_current load_ts |
synth_core.v_inventory_position_latest: store_sk store_id product_sk sku_id on_hand_qty on_order_qty in_transit_qty reserved_qty available_qty safety_stock_qty is_stockout is_below_safety inventory_value_cost avg_daily_units_28d days_of_supply load_ts snapshot_dt product_name brand dept_cd dept_name category_cd category_name subcategory_cd supplier_id unit_cost list_price store_name store_format region_cd region_name district_cd is_active |
synth_features.v_customer_features_latest: customer_sk loyalty_id recency_days frequency_90d frequency_365d monetary_90d monetary_365d avg_basket_value_365d r_score f_score m_score rfm_segment first_purchase_dt last_purchase_dt tenure_days channel_mix preferred_channel category_share top_category_cd distinct_categories_365d distinct_stores_365d promo_purchase_ratio return_rate_365d avg_days_between_purchases web_sessions_30d web_product_views_30d web_add_to_cart_30d web_purchases_30d cart_abandon_rate_30d web_conversion_rate_90d days_since_last_web_visit points_balance points_redeemed_365d tier_changes_365d cohort_month months_active months_since_first_purchase cumulative_net_amt cumulative_margin_amt trailing_12m_net_amt trailing_12m_margin_amt trailing_12m_txn_cnt predicted_ltv_36m ltv_decile churn_flag_next_90d snapshot_dt |
synth_mart.v_exec_kpi_latest: kpi_group kpi_name region_cd channel kpi_value kpi_value_ly kpi_target variance_to_target_pct yoy_change_pct status_rag kpi_detail load_ts report_dt |
synth_mart.v_store_sales_wow: store_id region_cd channel week_start_dt net_amt |
synth_audit.v_dq_failures_recent: check_id rule_id table_name severity status check_dt |
"""


def _parse_catalog(spec):
    catalog = OrderedDict()
    for line in spec.strip().splitlines():
        name, rest = line.split(":", 1)
        cols, _, parts = rest.partition("|")
        catalog[name.strip()] = (tuple(cols.split()), tuple(parts.split()))
    return catalog


CATALOG = _parse_catalog(_CATALOG_SPEC)
VIEWS = {name for name in CATALOG if name.split(".")[1].startswith("v_")}
DATABASES = {"synth_raw", "synth_stage", "synth_core", "synth_features", "synth_mart", "synth_audit"}
RETIRED = {"synth_mart.daily_store_sales_v1", "synth_stage.stg_clickstream_events_old"}

# ------------------------------------------------------------------------------------------------------
# Files owned here and their documented writers (BLUEPRINT section 6 "W").
# ------------------------------------------------------------------------------------------------------
FILE_WRITERS = OrderedDict([
    ("staging/stg_pos_transactions_load.hql", {"synth_stage.stg_pos_transactions"}),
    ("staging/stg_pos_line_items_load.hql", {"synth_stage.stg_pos_line_items"}),
    ("staging/stg_price_history_load.hql", {"synth_stage.stg_price_history"}),
    ("staging/stg_inventory_snapshot_load.hql", {"synth_stage.stg_inventory_snapshot"}),
    ("staging/stg_shipments_load.hql", {"synth_stage.stg_shipments"}),
    ("staging/stg_returns_load.hql", {"synth_stage.stg_returns"}),
    ("staging/stg_fx_rates_backfill.hql", {"synth_stage.stg_fx_rates"}),
    ("marts/mart_daily_store_sales.hql", {"synth_mart.daily_store_sales"}),
    ("marts/mart_weekly_category_performance.hql", {"synth_mart.weekly_category_performance"}),
    ("marts/mart_margin_summary.hql", {"synth_mart.margin_summary"}),
    ("marts/mart_exec_kpi_dashboard.hql", set()),
    ("marts/mart_demand_forecast_accuracy.hql", set()),
    ("marts/mart_customer_360.hql", {"synth_mart.customer_360"}),
    ("marts/mart_promo_effectiveness.hql", {"synth_mart.promo_effectiveness"}),
    ("marts/mart_market_basket_recommendations.hql", {"synth_mart.market_basket_recommendations"}),
    ("marts/heavy_basket_affinity_history.hql", {"synth_features.basket_affinity_pairs"}),
    ("marts/heavy_price_elasticity_backfill.hql", {"synth_features.price_elasticity_features"}),
    ("marts/impala_daily_flash_sales.sql", set()),
    ("marts/impala_inventory_exceptions.sql", set()),
])
# Files SqlRunner executes through Spark: no Hive-only statements allowed.
SPARK_EXECUTED = (
    "staging/stg_price_history_load.hql",
    "staging/stg_inventory_snapshot_load.hql",
    "staging/stg_shipments_load.hql",
    "staging/stg_fx_rates_backfill.hql",
    "marts/mart_market_basket_recommendations.hql",
    "marts/mart_exec_kpi_dashboard.hql",
    "marts/mart_demand_forecast_accuracy.hql",
)
QUERY_FILES = ("marts/mart_exec_kpi_dashboard.hql", "marts/mart_demand_forecast_accuracy.hql")
KPI_ROW_COLUMNS = ["kpi_group", "kpi_name", "region_cd", "channel", "kpi_value", "kpi_value_ly", "kpi_detail"]
HEAVY_FILES = (
    "marts/mart_promo_effectiveness.hql",
    "marts/heavy_basket_affinity_history.hql",
    "marts/heavy_price_elasticity_backfill.hql",
)
UDF_FILES = ("marts/mart_promo_effectiveness.hql", "marts/heavy_basket_affinity_history.hql")

SAMPLE_PARAMS = {
    "business_dt": "2024-01-15", "ingest_dt": "2024-01-15", "snapshot_dt": "2024-01-15",
    "run_dt": "2024-01-15", "report_dt": "2024-01-15", "week_start_dt": "2024-01-07",
    "fiscal_period_id": "FY2023P11", "period_start_dt": "2023-11-26", "period_end_dt": "2023-12-30",
    "period_id": "FY2023P12", "min_lift": "1.2", "top_n": "10", "late_window_days": "7",
    "reject_dir": "/data/synthmart/reject/pos_transactions/20240115/hive_dr",
    "scripts_dir": "hdfs://nameservice1/apps/synthmart/scripts",
    "start_dt": "2023-10-01", "end_dt": "2023-12-30", "history_mode": "true",
    "udf_jar": "hdfs://nameservice1/apps/synthmart/lib/synth-hive-udfs-1.8.2.jar",
}

KEYWORDS = {
    "select", "from", "where", "join", "left", "right", "full", "inner", "outer", "cross", "semi", "on",
    "group", "order", "by", "lateral", "view", "union", "all", "distribute", "sort", "cluster", "limit",
    "having", "insert", "overwrite", "into", "table", "window", "as", "using", "and", "or", "not", "case",
    "when", "then", "else", "end", "with", "partition", "straight_join",
}

# ------------------------------------------------------------------------------------------------------
# Lexing helpers (same rules as common.sql_runner._scan)
# ------------------------------------------------------------------------------------------------------
_VAR_RE = re.compile(r"\$\{(?:(hivevar|hiveconf|env|system):)?([A-Za-z_][A-Za-z0-9_.\-]*)\}")
_SET_HIVEVAR_RE = re.compile(r"^\s*SET\s+hivevar:([A-Za-z_]\w*)\s*=\s*(.*?)\s*$", re.I | re.S)


def _scan(text):
    """Yield (kind, chunk) with kind in code|string|comment|semicolon."""
    index, length, code = 0, len(text), []
    while index < length:
        char, nxt = text[index], text[index + 1:index + 2]
        if char == "-" and nxt == "-":
            end = text.find("\n", index)
            end = length if end == -1 else end
            if code:
                yield "code", "".join(code)
                code = []
            yield "comment", text[index:end]
            index = end
        elif char == "/" and nxt == "*":
            end = text.find("*/", index + 2)
            end = length if end == -1 else end + 2
            if code:
                yield "code", "".join(code)
                code = []
            yield "comment", text[index:end]
            index = end
        elif char in ("'", '"', "`"):
            cursor = index + 1
            while cursor < length:
                if text[cursor] == "\\" and char != "`":
                    cursor += 2
                    continue
                if text[cursor] == char:
                    break
                cursor += 1
            end = min(cursor + 1, length)
            if code:
                yield "code", "".join(code)
                code = []
            yield "string", text[index:end]
            index = end
        elif char == ";":
            if code:
                yield "code", "".join(code)
                code = []
            yield "semicolon", ";"
            index += 1
        else:
            code.append(char)
            index += 1
    if code:
        yield "code", "".join(code)


def _statements(text):
    """Comment-free statements; string literals replaced by '?' so they never look like identifiers."""
    statements, current = [], []
    for kind, chunk in _scan(text):
        if kind == "semicolon":
            statements.append("".join(current))
            current = []
        elif kind == "code":
            current.append(chunk)
        elif kind == "string":
            current.append("'?'")
        else:
            current.append(" ")
    statements.append("".join(current))
    return [" ".join(stmt.split()) for stmt in statements if stmt.strip()]


def _raw_statements(text):
    """Comment-free statements with string literals kept (for SET / ADD statements)."""
    statements, current = [], []
    for kind, chunk in _scan(text):
        if kind == "semicolon":
            statements.append("".join(current))
            current = []
        elif kind in ("code", "string"):
            current.append(chunk)
        else:
            current.append(" ")
    statements.append("".join(current))
    return [" ".join(stmt.split()) for stmt in statements if stmt.strip()]


def _read(rel):
    with io.open(os.path.join(SQL_ROOT, rel), encoding="utf-8") as handle:
        return handle.read()


def _header(text):
    lines = []
    for line in text.splitlines():
        if not line.startswith("--"):
            break
        lines.append(line)
    return lines


def _documented_params(text):
    params, inside = OrderedDict(), False
    for line in _header(text):
        if re.match(r"^--\s*Parameters\b", line):
            inside = True
            continue
        if inside:
            match = re.match(r"^--\s{2,}([a-z_][a-z0-9_]*)\s*:\s*(\S.*)$", line)
            if match:
                params[match.group(1)] = match.group(2)
            elif re.match(r"^--\s{4,}\S", line):
                continue
            else:
                break
    return params


def _file_hivevars(text):
    return {m.group(1): m.group(2) for m in (_SET_HIVEVAR_RE.match(s) for s in _raw_statements(text)) if m}


def _used_hivevars(text):
    used = set()
    for kind, chunk in _scan(text):
        if kind in ("code", "string"):
            used.update(m.group(2) for m in _VAR_RE.finditer(chunk) if m.group(1) in (None, "hivevar"))
    return used


def _render(text):
    params = {name: SAMPLE_PARAMS[name] for name in _documented_params(text) if name in SAMPLE_PARAMS}
    try:
        from store_analytics.common.sql_runner import render_sql
    except ImportError:
        values = dict(_file_hivevars(text))
        values.update(params)
        rendered = _VAR_RE.sub(lambda m: values.get(m.group(2), m.group(0)), text)
        unresolved = [m.group(0) for kind, chunk in _scan(rendered) if kind != "comment"
                      for m in _VAR_RE.finditer(chunk)]
        assert not unresolved, unresolved
        return rendered
    return render_sql(text, params)


def _ctes(stmt):
    return {m.group(1).lower() for m in re.finditer(r"(?:\bWITH\s+|,\s*)([A-Za-z_]\w*)\s+AS\s*\(", stmt, re.I)}


def _sources(stmt):
    """[(name, alias)] for every FROM / JOIN followed by an identifier."""
    found = []
    for m in re.finditer(r"\b(?:FROM|JOIN)\s+([A-Za-z_][\w.]*)(?:\s+(?:AS\s+)?([A-Za-z_]\w*))?", stmt, re.I):
        alias = m.group(2)
        if alias and alias.lower() in KEYWORDS:
            alias = None
        found.append((m.group(1).lower(), alias.lower() if alias else None))
    return found


def _created_tables(text):
    created = {}
    for stmt in _statements(text):
        m = re.match(r"CREATE\s+(TEMPORARY\s+)?(?:EXTERNAL\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)", stmt, re.I)
        if m:
            created[m.group(2).lower()] = bool(m.group(1))
    return created


def _dropped_tables(text):
    dropped = []
    for stmt in _statements(text):
        m = re.match(r"DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?([\w.]+)", stmt, re.I)
        if m:
            dropped.append(m.group(1).lower())
    return dropped


def _split_top_level(text):
    parts, depth, current = [], 0, []
    for char in text:
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        if char == "," and depth == 0:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(char)
    if "".join(current).strip():
        parts.append("".join(current).strip())
    return parts


_SELECT_END = re.compile(r"\b(FROM|WHERE|GROUP|DISTRIBUTE|SORT|CLUSTER|ORDER|LIMIT|INSERT|HAVING|UNION)\b", re.I)


def _select_list(text, start):
    """Items of the SELECT list beginning at ``start`` (index just after the SELECT keyword)."""
    depth, index = 0, start
    while index < len(text):
        char = text[index]
        if char == "(":
            depth += 1
        elif char == ")":
            if depth == 0:
                break
            depth -= 1
        elif depth == 0 and _SELECT_END.match(text, index) and (index == 0 or not text[index - 1].isalnum()
                                                               and text[index - 1] != "_"):
            break
        index += 1
    body = re.sub(r"^\s*DISTINCT\s+", "", text[start:index], flags=re.I)
    return _split_top_level(body)


def _item_name(item):
    m = re.search(r"\bAS\s+([A-Za-z_]\w*)\s*$", item, re.I)
    if m:
        return m.group(1).lower()
    m = re.match(r"^(?:[A-Za-z_]\w*\.)?([A-Za-z_]\w*)$", item.strip())
    return m.group(1).lower() if m else None


def _inserts(stmt):
    """[(target, static_partitions, dynamic_partitions, select_items)] of a statement."""
    result = []
    pattern = re.compile(r"\bINSERT\s+(?:OVERWRITE|INTO)\s+(?:TABLE\s+)?([\w.]+)(\s+PARTITION\s*\(([^)]*)\))?", re.I)
    for m in pattern.finditer(stmt):
        target = m.group(1).lower()
        if target in ("directory", "local"):
            continue
        static, dynamic = [], []
        for spec in (m.group(3) or "").split(","):
            if spec.strip():
                (static if "=" in spec else dynamic).append(spec.split("=")[0].strip().lower())
        sel = re.compile(r"\bSELECT\b", re.I).search(stmt, m.end())
        result.append((target, static, dynamic, _select_list(stmt, sel.end()) if sel else []))
    return result


def _files():
    return list(FILE_WRITERS)


# ------------------------------------------------------------------------------------------------------
# Tests
# ------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("rel", _files())
def test_file_has_header_with_parameters_and_history(rel):
    text = _read(rel)
    header = "\n".join(_header(text))
    assert os.path.basename(rel) in header
    assert _documented_params(text), "%s documents no parameters" % rel
    assert "Change history" in header
    assert re.search(r"RDE-\d{3,4}", header)


@pytest.mark.parametrize("rel", _files())
def test_hivevars_documented_used_and_render(rel):
    text = _read(rel)
    documented, defined, used = set(_documented_params(text)), set(_file_hivevars(text)), _used_hivevars(text)
    assert used - documented - defined == set(), "undocumented: %s" % sorted(used - documented - defined)
    assert documented - used == set(), "documented but unused: %s" % sorted(documented - used)
    assert documented <= set(SAMPLE_PARAMS)
    rendered = _render(text)
    leftovers = [m.group(0) for kind, chunk in _scan(rendered) if kind != "comment" for m in _VAR_RE.finditer(chunk)]
    assert leftovers == []


@pytest.mark.parametrize("rel", _files())
def test_referenced_tables_are_catalogued_or_local_scratch(rel):
    text = _read(rel)
    created = _created_tables(text)
    problems = []
    for stmt in _statements(text):
        ctes = _ctes(stmt)
        for db, name in re.findall(r"\b(synth_[a-z]+)\.([a-z_][a-z0-9_]*)\b", stmt, re.I):
            fq = "%s.%s" % (db.lower(), name.lower())
            if fq in RETIRED or db.lower() not in DATABASES:
                problems.append(fq)
            elif fq not in CATALOG and not (name.lower().startswith("tmp_") and fq in created):
                problems.append(fq)
        for source, _alias in _sources(stmt):
            if "." not in source and source not in ctes and not (source.startswith("tmp_") and source in created):
                problems.append(source)
    assert problems == [], "%s: unknown objects %s" % (rel, sorted(set(problems)))


@pytest.mark.parametrize("rel", _files())
def test_scratch_tables_are_tmp_prefixed_and_dropped(rel):
    text = _read(rel)
    created, dropped = _created_tables(text), _dropped_tables(text)
    for name, temporary in created.items():
        assert name.split(".")[-1].startswith("tmp_"), name
        assert temporary or name.startswith("synth_features."), "%s: scratch table outside synth_features" % name
        assert name in dropped, "%s is never dropped" % name
    last_create = max([i for i, s in enumerate(_statements(text)) if s.upper().startswith("CREATE")] or [-1])
    final_drops = [s for s in _statements(text)[last_create + 1:] if s.upper().startswith("DROP")]
    final_dropped = {re.match(r"DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?([\w.]+)", s, re.I).group(1).lower()
                     for s in final_drops}
    assert set(created) <= final_dropped
    for name in dropped:
        assert name.split(".")[-1].startswith("tmp_"), "%s drops a non-scratch table %s" % (rel, name)


@pytest.mark.parametrize("rel", _files())
def test_insert_targets_are_the_documented_writers(rel):
    targets = {t for stmt in _statements(_read(rel)) for t, _s, _d, _i in _inserts(stmt)}
    assert targets == FILE_WRITERS[rel]


@pytest.mark.parametrize("rel", [r for r in _files() if FILE_WRITERS[r]])
def test_insert_select_matches_target_columns(rel):
    checked = 0
    for stmt in _statements(_read(rel)):
        for target, static, dynamic, items in _inserts(stmt):
            columns, partitions = CATALOG[target]
            assert sorted(static + dynamic) == sorted(partitions), (target, static, dynamic)
            expected = list(columns) + [p for p in partitions if p in dynamic]
            names = [_item_name(item) for item in items]
            assert len(names) == len(expected), "%s: %d select items for %d columns" % (target, len(names), len(expected))
            assert names == expected, [(n, e) for n, e in zip(names, expected) if n != e]
            checked += 1
    assert checked >= 1


@pytest.mark.parametrize("rel", _files())
def test_alias_column_references_exist(rel):
    problems = []
    for stmt in _statements(_read(rel)):
        ctes, aliases = _ctes(stmt), {}
        for source, alias in _sources(stmt):
            key = alias or source.split(".")[-1]
            aliases.setdefault(key, set()).add(source if source in CATALOG and source not in ctes else None)
        for alias, column in re.findall(r"(?<![\w.])([A-Za-z_]\w*)\.([A-Za-z_]\w*)\b(?!\s*\()", stmt):
            sources = aliases.get(alias.lower())
            if alias.lower() in DATABASES or not sources or None in sources:
                continue
            known = set()
            for source in sources:
                known.update(CATALOG[source][0] + CATALOG[source][1])
            if column.lower() not in known:
                problems.append("%s.%s" % (alias, column))
    assert problems == [], "%s: %s" % (rel, sorted(set(problems)))


@pytest.mark.parametrize("rel", QUERY_FILES)
def test_query_files_hold_one_kpi_shaped_select(rel):
    statements = _statements(_read(rel))
    assert len(statements) == 1
    stmt = statements[0]
    assert re.match(r"^WITH\b", stmt, re.I)
    assert not re.search(r"\bINSERT\s+(INTO|OVERWRITE)\b|\bCREATE\b|\bDROP\b", stmt, re.I)
    depth, final = 0, None
    for m in re.finditer(r"[()]|\bSELECT\b", stmt, re.I):
        token = m.group(0)
        depth += 1 if token == "(" else -1 if token == ")" else 0
        if token.upper() == "SELECT" and depth == 0:
            final = m.end()
    names = [_item_name(item) for item in _select_list(stmt, final)]
    assert names == KPI_ROW_COLUMNS


@pytest.mark.parametrize("rel", SPARK_EXECUTED)
def test_spark_executed_files_avoid_hive_only_statements(rel):
    text = _read(rel)
    for stmt in _statements(text):
        assert not re.match(r"^(ADD\s+(JAR|FILE)|CREATE\s+TEMPORARY|ANALYZE|MSCK)\b", stmt, re.I), stmt[:80]
        assert not re.search(r"\bTRANSFORM\s*\(|\bINSERT\s+OVERWRITE\s+(LOCAL\s+)?DIRECTORY\b|\bNULLIF\s*\(",
                             stmt, re.I), stmt[:80]
    assert _file_hivevars(text) == {}


@pytest.mark.parametrize("rel", HEAVY_FILES)
def test_heavy_files_document_volume_runtime_and_tuning(rel):
    text = _read(rel)
    header = "\n".join(_header(text)).lower()
    assert "runtime" in header and re.search(r"\d+\s*-\s*\d+\s*h\b", header)
    assert "volume" in header and "root.synthmart.heavy" in header
    assert re.search(r"^SET hive\.execution\.engine=spark;", text, re.M)
    assert re.search(r"^SET spark\.yarn\.queue=root\.synthmart\.heavy;", text, re.M)
    assert any(name.startswith("synth_features.tmp_") for name in _created_tables(text))


@pytest.mark.parametrize("rel", UDF_FILES)
def test_udf_files_register_functions_from_the_configured_jar(rel):
    raw = _raw_statements(_read(rel))
    assert raw[0] == "ADD JAR ${hivevar:udf_jar}"
    functions = [re.match(r"CREATE TEMPORARY FUNCTION (\w+) AS '(com\.synthmart\.hive\.udf\.\w+)'", s) for s in raw]
    functions = [m for m in functions if m]
    assert len(functions) >= 2
    code = " ".join(_statements(_read(rel))[len(functions) + 1:])
    for m in functions:
        assert re.search(r"\b%s\s*\(" % m.group(1), code), "%s registered but unused" % m.group(1)


def test_legacy_returns_load_streams_reasons_through_python():
    raw = _raw_statements(_read("staging/stg_returns_load.hql"))
    assert raw[0] == "ADD FILE ${hivevar:scripts_dir}/normalize_return_reason.py"
    transform = [s for s in raw if "TRANSFORM" in s.upper()]
    assert len(transform) == 1
    assert "USING 'python3 normalize_return_reason.py'" in transform[0]


def _ddl_objects():
    objects = set()
    paths = glob.glob(os.path.join(SQL_ROOT, "ddl", "**", "*.hql"), recursive=True)
    paths += glob.glob(os.path.join(SQL_ROOT, "views", "*.*"))
    for path in paths:
        with io.open(path, encoding="utf-8") as handle:
            text = handle.read()
        database = None
        for stmt in _statements(text):
            use = re.match(r"USE\s+(\w+)", stmt, re.I)
            if use:
                database = use.group(1).lower()
            m = re.match(r"CREATE\s+(?:EXTERNAL\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)", stmt, re.I)
            if m:
                name = m.group(1).lower()
                objects.add(name if "." in name or not database else "%s.%s" % (database, name))
    return objects


def test_referenced_objects_are_declared_in_ddl_when_ddl_is_complete():
    declared = _ddl_objects()
    if len(declared & set(CATALOG)) < len(CATALOG) - 3:
        pytest.skip("sql/ddl and sql/views not complete yet (%d objects)" % len(declared))
    missing = set()
    for rel in _files():
        text = _read(rel)
        created = _created_tables(text)
        for stmt in _statements(text):
            for db, name in re.findall(r"\b(synth_[a-z]+)\.([a-z_][a-z0-9_]*)\b", stmt, re.I):
                fq = "%s.%s" % (db.lower(), name.lower())
                if fq not in created and fq not in declared:
                    missing.add((rel, fq))
    assert missing == set()
