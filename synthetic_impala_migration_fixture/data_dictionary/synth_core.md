# SYNTH_CORE

Conformed dimensions, facts and snapshots.

_Synthetic data dictionary. Every column below is fictional._

## synth_core.dim_customer

Type-2 customer dimension.

- Type: managed (ORC)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/dim_customer`
- Bucketed by: customer_id into 16 buckets
- DDL: `sql/ddl/03_synth_core_dimensions.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| customer_id | `STRING` |
| full_name | `STRING` |
| birth_year | `INT` |
| email_masked | `STRING` |
| primary_phone | `STRING` |
| address | `STRUCT<line1:STRING,city:STRING,region:STRING,postal_code:STRING,country:STRING>` |
| segment | `STRING` |
| effective_from | `DATE` |
| effective_to | `DATE` |
| is_current | `BOOLEAN` |
| record_hash | `STRING` |

## synth_core.dim_account

Type-2 account dimension.

- Type: managed (ORC)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/dim_account`
- Bucketed by: account_id into 16 buckets
- DDL: `sql/ddl/03_synth_core_dimensions.hql`

| column | type |
|---|---|
| account_sk | `BIGINT` |
| account_id | `STRING` |
| customer_id | `STRING` |
| product_code | `STRING` |
| branch_code | `STRING` |
| open_date | `DATE` |
| close_date | `DATE` |
| status | `STRING` |
| credit_limit | `DECIMAL(18,2)` |
| currency_code | `STRING` |
| effective_from | `DATE` |
| effective_to | `DATE` |
| is_current | `BOOLEAN` |

## synth_core.dim_product

Product dimension (type-1).

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/dim_product`
- DDL: `sql/ddl/03_synth_core_dimensions.hql`

| column | type |
|---|---|
| product_sk | `BIGINT` |
| product_code | `STRING` |
| product_name | `STRING` |
| product_family | `STRING` |
| interest_rate | `DECIMAL(9,4)` |
| annual_fee | `DECIMAL(18,2)` |
| launch_date | `DATE` |
| is_active | `BOOLEAN` |

## synth_core.dim_merchant

Merchant dimension (type-1).

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/dim_merchant`
- DDL: `sql/ddl/03_synth_core_dimensions.hql`

| column | type |
|---|---|
| merchant_sk | `BIGINT` |
| merchant_id | `STRING` |
| merchant_name | `STRING` |
| category_code | `STRING` |
| category_group | `STRING` |
| city | `STRING` |
| region | `STRING` |
| onboard_date | `DATE` |

## synth_core.dim_branch

Branch dimension.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/dim_branch`
- DDL: `sql/ddl/03_synth_core_dimensions.hql`

| column | type |
|---|---|
| branch_sk | `INT` |
| branch_code | `STRING` |
| branch_name | `STRING` |
| region | `STRING` |
| opened_date | `DATE` |

## synth_core.dim_date

Calendar dimension.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/dim_date`
- DDL: `sql/ddl/03_synth_core_dimensions.hql`

| column | type |
|---|---|
| date_key | `INT` |
| calendar_date | `DATE` |
| year | `INT` |
| quarter | `INT` |
| month | `INT` |
| month_key | `STRING` |
| day_of_week | `INT` |
| is_weekend | `BOOLEAN` |
| is_month_end | `BOOLEAN` |

## synth_core.fact_transaction

Transaction fact at line grain.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/fact_transaction`
- Partitioned by: `txn_date`
- DDL: `sql/ddl/04_synth_core_facts.hql`

| column | type |
|---|---|
| txn_id | `STRING` |
| account_sk | `BIGINT` |
| customer_sk | `BIGINT` |
| merchant_sk | `BIGINT` |
| txn_ts | `TIMESTAMP` |
| amount_local | `DECIMAL(18,2)` |
| currency_code | `STRING` |
| amount_base | `DECIMAL(18,2)` |
| channel | `STRING` |
| txn_type | `STRING` |
| status | `STRING` |
| is_reversal | `BOOLEAN` |
| load_batch_id | `STRING` |

## synth_core.fact_application

Application fact, one row per application.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/fact_application`
- Partitioned by: `application_date`
- DDL: `sql/ddl/04_synth_core_facts.hql`

| column | type |
|---|---|
| application_id | `STRING` |
| customer_sk | `BIGINT` |
| product_sk | `BIGINT` |
| channel | `STRING` |
| requested_amount | `DECIMAL(18,2)` |
| decision | `STRING` |
| decision_hours | `DOUBLE` |
| attributes | `MAP<STRING,STRING>` |

## synth_core.fact_interaction

Interaction fact.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/fact_interaction`
- Partitioned by: `event_date`
- DDL: `sql/ddl/04_synth_core_facts.hql`

| column | type |
|---|---|
| interaction_id | `STRING` |
| customer_sk | `BIGINT` |
| channel | `STRING` |
| interaction_type | `STRING` |
| event_ts | `TIMESTAMP` |
| duration_seconds | `INT` |
| sentiment_score | `DOUBLE` |
| tags | `ARRAY<STRING>` |

## synth_core.snap_account_daily

Daily account balance snapshot.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/snap_account_daily`
- Partitioned by: `snapshot_date`
- DDL: `sql/ddl/05_synth_core_snapshots.hql`

| column | type |
|---|---|
| account_sk | `BIGINT` |
| customer_sk | `BIGINT` |
| product_sk | `BIGINT` |
| balance | `DECIMAL(18,2)` |
| credit_limit | `DECIMAL(18,2)` |
| utilization | `DOUBLE` |
| days_past_due | `INT` |
| status | `STRING` |

## synth_core.snap_customer_monthly

Month-end customer snapshot.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/snap_customer_monthly`
- Partitioned by: `snapshot_month`
- DDL: `sql/ddl/05_synth_core_snapshots.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| active_accounts | `INT` |
| total_balance | `DECIMAL(18,2)` |
| total_limit | `DECIMAL(18,2)` |
| txn_count_30d | `INT` |
| txn_amount_30d | `DECIMAL(18,2)` |
| interaction_count_30d | `INT` |

## synth_core.bridge_customer_account

Many-to-many customer/account relationship bridge.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_core.db/bridge_customer_account`
- DDL: `sql/ddl/05_synth_core_snapshots.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| account_sk | `BIGINT` |
| relationship_type | `STRING` |
| valid_from | `DATE` |
| valid_to | `DATE` |

## synth_core.vw_active_accounts

Current, active accounts only.

- Type: view (VIEW)
- DDL: `sql/views/core_vw_active_accounts.hql`

| column | type |
|---|---|
| account_sk | `BIGINT` |
| account_id | `STRING` |
| customer_id | `STRING` |
| product_code | `STRING` |
| branch_code | `STRING` |
| open_date | `DATE` |
| credit_limit | `DECIMAL(18,2)` |
| currency_code | `STRING` |

## synth_core.vw_customer_current

Current customer version with flattened region.

- Type: view (VIEW)
- DDL: `sql/views/core_vw_customer_current.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| customer_id | `STRING` |
| full_name | `STRING` |
| segment | `STRING` |
| region | `STRING` |
| email_masked | `STRING` |
