# SYNTH_MART

Impala-facing reporting marts.

_Synthetic data dictionary. Every column below is fictional._

## synth_mart.agg_daily_txn_summary

Daily transaction aggregate for dashboards.

- Type: external (PARQUET)
- HDFS location: `/warehouse/tablespace/external/hive/synth_mart.db/agg_daily_txn_summary`
- Partitioned by: `txn_date`
- DDL: `sql/ddl/07_synth_mart_tables_impala.sql`

| column | type |
|---|---|
| channel | `STRING` |
| txn_type | `STRING` |
| product_family | `STRING` |
| txn_count | `BIGINT` |
| amount_base_sum | `DECIMAL(22,2)` |
| distinct_customers | `BIGINT` |

## synth_mart.agg_monthly_product_perf

Monthly product performance.

- Type: external (PARQUET)
- HDFS location: `/warehouse/tablespace/external/hive/synth_mart.db/agg_monthly_product_perf`
- Partitioned by: `month_key`
- DDL: `sql/ddl/07_synth_mart_tables_impala.sql`

| column | type |
|---|---|
| product_sk | `BIGINT` |
| product_name | `STRING` |
| active_accounts | `BIGINT` |
| new_accounts | `BIGINT` |
| total_balance | `DECIMAL(22,2)` |
| revenue_estimate | `DECIMAL(22,2)` |

## synth_mart.customer_360

One row per customer, rebuilt nightly.

- Type: external (PARQUET)
- HDFS location: `/warehouse/tablespace/external/hive/synth_mart.db/customer_360`
- DDL: `sql/ddl/07_synth_mart_tables_impala.sql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| customer_id | `STRING` |
| segment | `STRING` |
| region | `STRING` |
| active_accounts | `INT` |
| total_balance | `DECIMAL(18,2)` |
| txn_count_30d | `INT` |
| latest_risk_score | `DOUBLE` |
| risk_band | `STRING` |
| last_interaction_ts | `TIMESTAMP` |
| products_held | `ARRAY<STRING>` |

## synth_mart.risk_portfolio_summary

Portfolio exposure by product family and score band.

- Type: external (PARQUET)
- HDFS location: `/warehouse/tablespace/external/hive/synth_mart.db/risk_portfolio_summary`
- Partitioned by: `snapshot_date`
- DDL: `sql/ddl/07_synth_mart_tables_impala.sql`

| column | type |
|---|---|
| product_family | `STRING` |
| score_band | `STRING` |
| account_count | `BIGINT` |
| exposure | `DECIMAL(22,2)` |
| avg_utilization | `DOUBLE` |
| dpd30_plus_count | `BIGINT` |

## synth_mart.application_funnel

Monthly application funnel.

- Type: external (PARQUET)
- HDFS location: `/warehouse/tablespace/external/hive/synth_mart.db/application_funnel`
- Partitioned by: `application_month`
- DDL: `sql/ddl/07_synth_mart_tables_impala.sql`

| column | type |
|---|---|
| channel | `STRING` |
| product_family | `STRING` |
| submitted | `BIGINT` |
| approved | `BIGINT` |
| declined | `BIGINT` |
| approval_rate | `DOUBLE` |
| median_decision_hours | `DOUBLE` |

## synth_mart.merchant_rankings

Monthly merchant ranking within category group.

- Type: external (PARQUET)
- HDFS location: `/warehouse/tablespace/external/hive/synth_mart.db/merchant_rankings`
- Partitioned by: `month_key`
- DDL: `sql/ddl/07_synth_mart_tables_impala.sql`

| column | type |
|---|---|
| merchant_sk | `BIGINT` |
| merchant_name | `STRING` |
| category_group | `STRING` |
| txn_count | `BIGINT` |
| amount_base_sum | `DECIMAL(22,2)` |
| rank_in_category | `INT` |

## synth_mart.collections_watchlist

Daily delinquent-account watchlist.

- Type: external (PARQUET)
- HDFS location: `/warehouse/tablespace/external/hive/synth_mart.db/collections_watchlist`
- Partitioned by: `snapshot_date`
- DDL: `sql/ddl/07_synth_mart_tables_impala.sql`

| column | type |
|---|---|
| account_sk | `BIGINT` |
| customer_sk | `BIGINT` |
| days_past_due | `INT` |
| balance | `DECIMAL(18,2)` |
| risk_score | `DOUBLE` |
| priority | `STRING` |

## synth_mart.vw_executive_kpis

Executive KPI view (Impala).

- Type: view (VIEW)
- DDL: `sql/views/mart_vw_executive_kpis_impala.sql`

| column | type |
|---|---|
| txn_date | `STRING` |
| txn_count | `BIGINT` |
| amount_base_sum | `DECIMAL(22,2)` |
| exposure | `DECIMAL(22,2)` |
| dpd30_plus_count | `BIGINT` |

## synth_mart.vw_watchlist_high_priority

High-priority collections accounts joined to customer_360 (Impala).

- Type: view (VIEW)
- DDL: `sql/views/mart_vw_watchlist_high_priority_impala.sql`

| column | type |
|---|---|
| snapshot_date | `STRING` |
| account_sk | `BIGINT` |
| customer_id | `STRING` |
| segment | `STRING` |
| days_past_due | `INT` |
| balance | `DECIMAL(18,2)` |
| risk_score | `DOUBLE` |
