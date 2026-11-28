"""
Staging jobs: typed, validated, de-duplicated copies of the raw landing tables.

=====================  ==========================================  =============================
step (run_staging.py)  job class                                   target table
=====================  ==========================================  =============================
pos_transactions       stage_pos_transactions.StagePosTransactionsJob   synth_stage.stg_pos_transactions
pos_line_items         stage_pos_line_items.StagePosLineItemsJob        synth_stage.stg_pos_line_items
ecom_orders            stage_ecom_orders.StageEcomOrdersJob             synth_stage.stg_ecom_orders
clickstream            stage_clickstream.StageClickstreamJob            synth_stage.stg_clickstream_events
customer_cdc           stage_customer_cdc.StageCustomerCdcJob           synth_stage.stg_customer_cdc
loyalty_events         stage_loyalty.StageLoyaltyEventsJob              synth_stage.stg_loyalty_events
product                stage_product.StageProductJob                    synth_stage.stg_product
price_history          stage_sql_driven.StagePriceHistoryJob            synth_stage.stg_price_history
inventory_snapshot     stage_sql_driven.StageInventorySnapshotJob       synth_stage.stg_inventory_snapshot
shipments              stage_sql_driven.StageShipmentsJob               synth_stage.stg_shipments
promotions             stage_promotions.StagePromotionsJob              synth_stage.stg_promotions
returns                stage_returns.StageReturnsJob                    synth_stage.stg_returns
=====================  ==========================================  =============================

All Spark jobs derive from ``stage_base.StageJob``; the three SQL driven ones from
``stage_base.SqlStageJob`` and run the files under ``sql/staging``.  The legacy Hive scripts
for POS and returns (``stg_*_load.hql``) are the disaster-recovery path run by Oozie hive2
actions when ``useLegacyHiveStaging=true``.
"""

STAGING_STEPS = (
    "pos_transactions",
    "pos_line_items",
    "ecom_orders",
    "clickstream",
    "customer_cdc",
    "loyalty_events",
    "product",
    "price_history",
    "inventory_snapshot",
    "shipments",
    "promotions",
    "returns",
)
