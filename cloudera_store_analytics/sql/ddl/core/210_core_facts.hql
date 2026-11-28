-- =====================================================================================================================
-- sql/ddl/core/210_core_facts.hql
--
-- Facts and the daily price/promo bridge of the core layer. External Parquet (snappy) under
-- /data/synthmart/warehouse/core/<table>, one partition per business date, written by the Spark core builds with
-- dynamic partition overwrite (common/job_base.py write_table, positional insertInto, so the column order below
-- is part of the contract with the builders).
--
--   table                      partition     writer (engineering/core)                   typical daily volume
--   -------------------------  ------------  ------------------------------------------  --------------------
--   fact_sales_line            sale_dt       FactSalesBuildJob (fact_sales_builder.py)   18-22M lines
--   fact_sales_txn             sale_dt       FactSalesBuildJob                           4.5-5M transactions
--   fact_returns               return_dt     FactReturnsBuildJob                         250k lines
--   fact_inventory_daily       snapshot_dt   FactInventoryBuildJob                       95M positions
--   fact_loyalty_ledger        event_dt      FactLoyaltyLedgerBuildJob                   6M events
--   fact_web_sessions          session_dt    WebSessionizationJob                        25M sessions
--   bridge_price_promo_daily   calendar_dt   PricePromoBridgeJob                         48M SKU x store rows
--
-- Amounts: *_amt columns are in transaction (store) currency unless the name ends in _usd, cost columns are USD.
-- Keys: *_sk columns hold -1 (UNKNOWN_SK) when the dimension lookup failed at load time.
-- Late arrivals: lines arriving up to late_arrival_window_days (7) after their business date rewrite the original
-- partition and are flagged is_late_arrival. Older lines go to the reject directory and are replayed by hand.
-- Retention: retention.core_days (2555 days, about 7 years), see sql/maintenance/drop_expired_partitions.hql.
--
-- Change history
--   2019-06-24  JDO  RDE-195   fact_sales_line and fact_sales_txn, STORE channel only
--   2019-10-21  SPN  RDE-330   WEB and APP orders in the sales facts, channel column
--   2020-01-27  RBW  RDE-456   fact_returns
--   2020-06-22  RBW  RDE-741   fact_inventory_daily
--   2020-09-28  LCH  RDE-880   fact_loyalty_ledger with running points balance
--   2021-01-25  DZE  RDE-1015  CDH 6.3: tables recreated as EXTERNAL under /data/synthmart/warehouse/core
--   2021-04-26  JDO  RDE-1150  allocated_txn_discount_amt, net_amt is now after transaction level discounts
--   2021-07-12  LCH  RDE-1277  fx_rate_to_usd and USD amounts for the Canadian stores
--   2022-01-17  SPN  RDE-1588  fact_web_sessions
--   2022-01-31  RBW  RDE-1592  bridge_price_promo_daily
--   2022-06-27  JDO  RDE-1733  is_late_arrival, late lines rewrite their original sale_dt partition
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
--   2024-04-15  DZE  RDE-2455  Impala stats extrapolation on the large partitioned tables
-- =====================================================================================================================

USE synth_core;

-- ---------------------------------------------------------------------------------------------------------------------
-- fact_sales_line
--   Grain    : one row per sold or returned line: POS receipt line, or one item of a webstore / app order
--   Key      : sales_line_id (unique, derived from channel, txn_id and line_nbr)
--   Readers  : v_sales_enriched, fact_inventory_builder.py (trailing units), customer behaviour / LTV / demand /
--              basket / elasticity features, analytics, heavy SQL in sql/marts
--   Notes    : ~20B rows for three fiscal years. Also written by legacy/v1_fact_sales_builder.py when someone runs
--              it by hand, which overwrites whole sale_dt partitions with the old discount logic.
--   Rules    : transaction discounts are spread over the lines pro rata to gross_amt and rounded to cents, the
--              rounding remainder goes to the largest line, so the lines always add up to the receipt.
--              Example: lines of 6.00 and 4.00 with a 1.00 coupon get 0.60 and 0.40 allocated.
--              Tax follows business.tax_rates by tax_code and region (FOOD, EXEMPT and RX are 0, Canada 13%).
--   Pruning  : always filter on sale_dt. date_sk and sale_ts filters alone scan every partition.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.fact_sales_line (
    sales_line_id               STRING          COMMENT 'Unique id of the sales line, derived from channel, txn_id and line_nbr',
    txn_id                      STRING          COMMENT 'POS transaction id, or the webstore order number for WEB and APP lines',
    line_nbr                    INT             COMMENT 'Line number within the transaction, item position for webstore orders',
    channel                     STRING          COMMENT 'Sales channel: STORE, WEB or APP',
    store_sk                    BIGINT          COMMENT 'Surrogate key of the selling or fulfilling store',
    store_id                    STRING          COMMENT 'Selling store, or fulfilling store or DC for online orders',
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version valid at sale_ts',
    sku_id                      STRING          COMMENT 'Item SKU',
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the customer version valid at sale_ts, -1 for anonymous sales',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id of the sale, null for anonymous sales',
    date_sk                     INT             COMMENT 'Date key yyyymmdd of the business date',
    sale_ts                     TIMESTAMP       COMMENT 'Receipt close time for STORE, order placement time for WEB and APP',
    qty                         INT             COMMENT 'Units sold, negative on return lines',
    unit_price                  DECIMAL(18,2)   COMMENT 'Unit price at time of sale, transaction currency',
    gross_amt                   DECIMAL(18,2)   COMMENT 'qty x unit_price, transaction currency',
    line_discount_amt           DECIMAL(18,2)   COMMENT 'Discount applied on the line (register or item promotion), transaction currency',
    allocated_txn_discount_amt  DECIMAL(18,2)   COMMENT 'Share of the transaction level discount, pro rata to gross_amt, rounding remainder on the largest line',
    net_amt                     DECIMAL(18,2)   COMMENT 'gross_amt - line_discount_amt - allocated_txn_discount_amt, transaction currency',
    tax_amt                     DECIMAL(18,2)   COMMENT 'Sales tax of the line by tax code and region, transaction currency',
    unit_cost                   DECIMAL(18,4)   COMMENT 'Landed unit cost in USD from the product version',
    cost_amt                    DECIMAL(18,2)   COMMENT 'Cost of goods sold of the line, qty x unit_cost',
    margin_amt                  DECIMAL(18,2)   COMMENT 'Gross margin of the line, net minus cost',
    promo_id                    STRING          COMMENT 'Promotion applied to the line, null when none',
    promo_sk                    BIGINT          COMMENT 'Surrogate key of promo_id in dim_promotion',
    currency_cd                 STRING          COMMENT 'Transaction currency: USD or CAD',
    fx_rate_to_usd              DECIMAL(18,8)   COMMENT 'Rate from currency_cd to USD on the business date, 1 for USD',
    net_amt_usd                 DECIMAL(18,2)   COMMENT 'net_amt converted to USD with fx_rate_to_usd',
    is_return                   BOOLEAN         COMMENT 'True for return lines',
    is_late_arrival             BOOLEAN         COMMENT 'True when the line arrived after its business date had been built',
    source_system               STRING          COMMENT 'Source of the line: POS_STORELINE, ECOM_WEBSTORE or ECOM_APP',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Sales line fact across store, web and app channels with discounts, tax, cost, margin and USD amounts'
PARTITIONED BY (
    sale_dt                     STRING          COMMENT 'Business date of the sale (YYYY-MM-DD): StoreLine business date, UTC order date online'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/fact_sales_line'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- fact_sales_txn
--   Grain    : one row per transaction (POS receipt or webstore order) and business date
--   Readers  : features/customer_rfm.py, basket affinity, store performance and LTV features,
--              analytics/cohort_analysis.py, sql/marts/mart_daily_store_sales.hql
--   Notes    : built from the same frame as fact_sales_line in one job run, amounts are the sums of the lines.
--              reconcile_with_pos_totals compares them with the StoreLine header totals and logs the variance.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.fact_sales_txn (
    txn_id                      STRING          COMMENT 'POS transaction id or webstore order number',
    channel                     STRING          COMMENT 'Sales channel: STORE, WEB or APP',
    store_sk                    BIGINT          COMMENT 'Surrogate key of the selling or fulfilling store',
    store_id                    STRING          COMMENT 'Selling store, or fulfilling store or DC for online orders',
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the customer version, -1 for anonymous transactions',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id, null for anonymous transactions',
    date_sk                     INT             COMMENT 'Date key yyyymmdd of the business date',
    sale_ts                     TIMESTAMP       COMMENT 'Receipt close time or order placement time',
    line_count                  INT             COMMENT 'Number of lines of the transaction',
    unit_count                  INT             COMMENT 'Net units of the transaction (returns negative)',
    gross_amt                   DECIMAL(18,2)   COMMENT 'Sum of line gross_amt, transaction currency',
    discount_amt                DECIMAL(18,2)   COMMENT 'Line plus transaction level discounts, transaction currency',
    net_amt                     DECIMAL(18,2)   COMMENT 'Sum of line net_amt, transaction currency',
    tax_amt                     DECIMAL(18,2)   COMMENT 'Sum of line tax_amt, transaction currency',
    cost_amt                    DECIMAL(18,2)   COMMENT 'Sum of line cost_amt',
    margin_amt                  DECIMAL(18,2)   COMMENT 'Sum of line margin_amt',
    net_amt_usd                 DECIMAL(18,2)   COMMENT 'Sum of line net_amt_usd',
    tender_type                 STRING          COMMENT 'Main tender of a POS receipt or payment method of an order',
    has_promo                   BOOLEAN         COMMENT 'True when at least one line carries a promotion',
    distinct_category_cnt       INT             COMMENT 'Number of distinct product categories in the basket',
    is_return_txn               BOOLEAN         COMMENT 'True when the transaction is a return (all lines negative)',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Sales transaction fact (receipt or order header), aggregated from the sales lines'
PARTITIONED BY (
    sale_dt                     STRING          COMMENT 'Business date of the transaction (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/fact_sales_txn'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- fact_returns
--   Grain    : one row per return_id and SKU
--   Readers  : sql/marts/mart_daily_store_sales.hql, mart_weekly_category_performance.hql, mart_margin_summary.hql,
--              analytics/return_rate_analysis.py, customer behaviour and store performance features
--   Notes    : returns are matched to the original sale within return_match_lookback_days (90). Also written by
--              legacy/hive_context_etl.py, which is no longer scheduled.
--   Groups   : QUALITY      DAMAGED, DEFECTIVE, NOT_AS_DESCRIBED
--              FIT          WRONG_SIZE
--              FULFILLMENT  WRONG_ITEM, LATE_DELIVERY
--              PREFERENCE   CHANGED_MIND
--              POLICY       NO_RECEIPT
--              OTHER        OTHER and any code missing from the list (business_rules.return_reason_group)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.fact_returns (
    return_id                   STRING          COMMENT 'Return id, RTN + 9 digits',
    original_txn_id             STRING          COMMENT 'Transaction or order of the matched original sale, null when not matched',
    original_sale_dt            STRING          COMMENT 'Business date (YYYY-MM-DD) of the matched original sale, null when not matched',
    channel                     STRING          COMMENT 'Channel of the original sale: STORE, WEB or APP',
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store that accepted the return',
    store_id                    STRING          COMMENT 'Store that accepted the return',
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version valid at the return',
    sku_id                      STRING          COMMENT 'Returned item SKU',
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the customer of the original sale, -1 when unknown',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id of the original sale',
    return_qty                  INT             COMMENT 'Units returned, positive',
    refund_amt                  DECIMAL(18,2)   COMMENT 'Refund paid in store currency',
    refund_amt_usd              DECIMAL(18,2)   COMMENT 'Refund converted to USD on the return date',
    return_reason_cd            STRING          COMMENT 'Return reason code',
    return_reason_group         STRING          COMMENT 'Reason group: QUALITY, FIT, FULFILLMENT, PREFERENCE, POLICY or OTHER',
    condition_cd                STRING          COMMENT 'Item condition at return: NEW, OPENED or DAMAGED',
    restock_flag                BOOLEAN         COMMENT 'True when the item went back to sellable stock',
    days_since_purchase         INT             COMMENT 'Days between the original sale and the return, null when not matched',
    is_fraud_suspect            BOOLEAN         COMMENT 'True when the return matches a fraud pattern (no receipt high value, serial returner)',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Customer returns fact matched to the original sale, with reason groups and fraud flag'
PARTITIONED BY (
    return_dt                   STRING          COMMENT 'Date of the return (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/fact_returns'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- fact_inventory_daily
--   Grain    : one row per location (store or DC) and SKU and snapshot date
--   Readers  : v_inventory_position_latest, features/product_demand_features.py, store performance features,
--              analytics/inventory_health.py, sql/marts/mart_weekly_category_performance.hql
--   Notes    : avg_daily_units_28d uses the trailing 28 days of fact_sales_line ending the day before snapshot_dt.
--              DC positions (DC01 to DC04) have no store in dim_store, store reporting must filter them out with
--              store_sk <> -1 or join dim_store.
--   Pruning  : the table is ~95M rows per day, filter on snapshot_dt or use v_inventory_position_latest.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.fact_inventory_daily (
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store, -1 for DC locations',
    store_id                    STRING          COMMENT 'Location id: store S + 4 digits or DC01 to DC04',
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version valid on the snapshot date',
    sku_id                      STRING          COMMENT 'Item SKU',
    on_hand_qty                 INT             COMMENT 'Units physically on hand',
    on_order_qty                INT             COMMENT 'Units on open purchase orders not yet shipped',
    in_transit_qty              INT             COMMENT 'Units shipped to the location and not yet received',
    reserved_qty                INT             COMMENT 'Units reserved for online orders and transfers',
    available_qty               INT             COMMENT 'Sellable units: on_hand_qty - reserved_qty, never below 0',
    safety_stock_qty            INT             COMMENT 'Safety stock target of the location and SKU',
    is_stockout                 BOOLEAN         COMMENT 'True when available_qty is 0',
    is_below_safety             BOOLEAN         COMMENT 'True when available_qty is below safety_stock_qty',
    inventory_value_cost        DECIMAL(18,2)   COMMENT 'on_hand_qty valued at the unit cost of the product version, USD',
    avg_daily_units_28d         DECIMAL(12,4)   COMMENT 'Average units sold per day over the trailing 28 days',
    days_of_supply              DECIMAL(10,2)   COMMENT 'available_qty / avg_daily_units_28d, null when nothing sold in 28 days',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Daily inventory position fact per location and SKU with availability, value and days of supply'
PARTITIONED BY (
    snapshot_dt                 STRING          COMMENT 'WMS business date of the snapshot (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/fact_inventory_daily'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- fact_loyalty_ledger
--   Grain    : one row per loyalty event, running balance per member in event_ts order
--   Readers  : features/customer_behavior.py
--   Notes    : the running balance continues from the last balance before the load window (prior_balances), so
--              a backfill must be run in date order. A negative balance fails the job.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.fact_loyalty_ledger (
    event_id                    STRING          COMMENT 'Loyalty platform event id',
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the customer version valid at event_ts, -1 when unknown',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id',
    event_type                  STRING          COMMENT 'Points movement type: EARN, REDEEM, EXPIRE, ADJUST or TIER_CHANGE',
    points                      BIGINT          COMMENT 'Signed points movement',
    running_points_balance      BIGINT          COMMENT 'Points balance of the member after this event',
    txn_id                      STRING          COMMENT 'Triggering POS transaction or webstore order, null for batch events',
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store of the triggering transaction',
    channel                     STRING          COMMENT 'Channel of the triggering transaction: STORE, WEB or APP',
    reason_cd                   STRING          COMMENT 'Reason code of ADJUST and EXPIRE events',
    tier_before                 STRING          COMMENT 'Loyalty tier before a TIER_CHANGE event',
    tier_after                  STRING          COMMENT 'Loyalty tier after a TIER_CHANGE event',
    event_ts                    TIMESTAMP       COMMENT 'Event time (UTC)',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'SynthRewards points ledger with running balance per member'
PARTITIONED BY (
    event_dt                    STRING          COMMENT 'Event date (YYYY-MM-DD) of event_ts in UTC'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/fact_loyalty_ledger'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- fact_web_sessions
--   Grain    : one row per web or app session (30 minutes inactivity timeout, session_timeout_minutes)
--   Readers  : features/customer_behavior.py, analytics/attribution_model.py
--   Notes    : sessions crossing midnight belong to the date of session_start_ts, the build carries the open
--              sessions of the previous day over. Bot sessions are kept with is_bot = true. The backfill mode
--              (~87B events over two years) is one of the heavy workloads, see config/heavy_jobs.yaml.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.fact_web_sessions (
    session_id                  STRING          COMMENT 'Session id, derived from anonymous_id and session start',
    anonymous_id                STRING          COMMENT 'First-party cookie or app install id of the session',
    loyalty_id                  STRING          COMMENT 'Member id when the visitor logged in during the session or was stitched later',
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the customer when loyalty_id is known, -1 otherwise',
    session_start_ts            TIMESTAMP       COMMENT 'Time of the first event of the session (UTC)',
    session_end_ts              TIMESTAMP       COMMENT 'Time of the last event of the session (UTC)',
    duration_sec                INT             COMMENT 'Seconds between the first and the last event',
    event_count                 INT             COMMENT 'Number of events in the session',
    page_views                  INT             COMMENT 'Number of page_view events',
    product_views               INT             COMMENT 'Number of product_view events',
    searches                    INT             COMMENT 'Number of search events',
    add_to_cart_cnt             INT             COMMENT 'Number of add_to_cart events',
    checkout_start_flag         BOOLEAN         COMMENT 'True when the session reached checkout',
    purchase_flag               BOOLEAN         COMMENT 'True when the session contains a purchase event',
    order_id                    STRING          COMMENT 'Webstore order placed in the session, null otherwise',
    order_net_amt               DECIMAL(18,2)   COMMENT 'Net amount of the order placed in the session',
    entry_page_type             STRING          COMMENT 'Page type of the first page view',
    exit_page_type              STRING          COMMENT 'Page type of the last page view',
    referrer_domain             STRING          COMMENT 'Referrer domain of the first event, null for direct traffic',
    traffic_source              STRING          COMMENT 'Traffic source class derived from referrer and campaign properties (direct, search, social, email, referral)',
    device_type                 STRING          COMMENT 'Device class: desktop, mobile, tablet or bot',
    geo_country_cd              STRING          COMMENT 'Country of the first event',
    viewed_skus                 ARRAY<STRING>   COMMENT 'Distinct SKUs viewed in the session in first view order',
    event_type_counts           MAP<STRING,INT> COMMENT 'Number of events per event_type',
    is_bot                      BOOLEAN         COMMENT 'True for crawler and monitoring sessions',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Website and app sessions with funnel counters, traffic source and attributed order'
PARTITIONED BY (
    session_dt                  STRING          COMMENT 'Date (YYYY-MM-DD, UTC) of session_start_ts'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/fact_web_sessions'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- bridge_price_promo_daily
--   Grain    : one row per SKU, store and calendar date where the SKU is ranged in the store
--   Readers  : features/price_elasticity.py, features/product_demand_features.py, analytics/promo_effectiveness.py,
--              sql/marts/heavy_price_elasticity_backfill.hql, sql/marts/mart_promo_effectiveness.hql
--   Notes    : chain-wide prices (store_id ALL) are expanded to every active store, a store specific price for
--              the same SKU and date wins over the chain-wide one. Five years of history are ~87B rows, the
--              monthly backfill chunks are documented in config/heavy_jobs.yaml.
--   Pruning  : one day is ~48M rows. The elasticity and promo SQL read it week by week, never without a
--              calendar_dt range.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.bridge_price_promo_daily (
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version valid on the date',
    sku_id                      STRING          COMMENT 'Item SKU',
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store',
    store_id                    STRING          COMMENT 'Store id',
    regular_price               DECIMAL(18,2)   COMMENT 'Regular shelf price on the date, store currency',
    effective_price             DECIMAL(18,2)   COMMENT 'Lowest price on the date after markdown, clearance and the best promotion',
    price_type                  STRING          COMMENT 'Price type in force: REGULAR, MARKDOWN or CLEARANCE',
    active_promo_ids            ARRAY<STRING>   COMMENT 'Promotions active for the SKU and store on the date',
    best_promo_id               STRING          COMMENT 'Promotion giving the largest discount, null when none',
    best_promo_discount_pct     DECIMAL(7,4)    COMMENT 'Discount of the best promotion as a fraction of regular_price',
    is_on_promo                 BOOLEAN         COMMENT 'True when at least one promotion is active',
    is_clearance                BOOLEAN         COMMENT 'True when price_type is CLEARANCE',
    price_change_flag           BOOLEAN         COMMENT 'True when effective_price differs from the previous day',
    days_since_price_change     INT             COMMENT 'Days since effective_price last changed',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Daily SKU x store price and promotion grid, the base of elasticity and promo effectiveness'
PARTITIONED BY (
    calendar_dt                 STRING          COMMENT 'Calendar date (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/bridge_price_promo_daily'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- RDE-2455: let Impala extrapolate row counts for partitions added since the last sampled stats run
-- (the sampled stats themselves are taken by sql/maintenance/compute_stats_impala.sql)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_core.fact_sales_line SET TBLPROPERTIES ('impala.enable.stats.extrapolation'='true');
ALTER TABLE synth_core.fact_inventory_daily SET TBLPROPERTIES ('impala.enable.stats.extrapolation'='true');
ALTER TABLE synth_core.bridge_price_promo_daily SET TBLPROPERTIES ('impala.enable.stats.extrapolation'='true');

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_core.fact_sales_line SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_core.fact_sales_txn SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_core.fact_returns SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_core.fact_web_sessions SET TBLPROPERTIES ('synthmart.pii'='false');
