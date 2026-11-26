# SYNTH_STAGE

Typed, validated staging tables.

_Synthetic data dictionary. Every column below is fictional._

## synth_stage.accounts_stg

Typed and de-duplicated accounts.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/accounts_stg`
- Partitioned by: `load_date`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| account_id | `STRING` |
| customer_id | `STRING` |
| product_code | `STRING` |
| branch_code | `STRING` |
| open_date | `DATE` |
| close_date | `DATE` |
| status | `STRING` |
| credit_limit | `DECIMAL(18,2)` |
| current_balance | `DECIMAL(18,2)` |
| currency_code | `STRING` |
| record_hash | `STRING` |
| ingest_ts | `TIMESTAMP` |

## synth_stage.customers_stg

Typed customers with masked e-mail.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/customers_stg`
- Partitioned by: `load_date`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| customer_id | `STRING` |
| first_name | `STRING` |
| last_name | `STRING` |
| birth_year | `INT` |
| email_masked | `STRING` |
| phone_numbers | `ARRAY<STRING>` |
| address | `STRUCT<line1:STRING,city:STRING,region:STRING,postal_code:STRING,country:STRING>` |
| segment | `STRING` |
| created_ts | `TIMESTAMP` |
| record_hash | `STRING` |
| ingest_ts | `TIMESTAMP` |

## synth_stage.transactions_stg

Typed transactions re-partitioned by business date.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/transactions_stg`
- Partitioned by: `txn_date`, `batch_id`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| txn_id | `STRING` |
| account_id | `STRING` |
| merchant_id | `STRING` |
| txn_ts | `TIMESTAMP` |
| amount | `DECIMAL(18,2)` |
| currency_code | `STRING` |
| channel | `STRING` |
| txn_type | `STRING` |
| status | `STRING` |
| ingest_ts | `TIMESTAMP` |

## synth_stage.products_stg

Typed product reference.

- Type: managed (ORC)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_stage.db/products_stg`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| product_code | `STRING` |
| product_name | `STRING` |
| product_family | `STRING` |
| interest_rate | `DECIMAL(9,4)` |
| annual_fee | `DECIMAL(18,2)` |
| launch_date | `DATE` |
| is_active | `BOOLEAN` |

## synth_stage.applications_stg

Typed application events.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/applications_stg`
- Partitioned by: `load_date`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| application_id | `STRING` |
| customer_id | `STRING` |
| product_code | `STRING` |
| channel | `STRING` |
| requested_amount | `DECIMAL(18,2)` |
| submitted_ts | `TIMESTAMP` |
| decision | `STRING` |
| decision_ts | `TIMESTAMP` |
| attributes | `MAP<STRING,STRING>` |
| ingest_ts | `TIMESTAMP` |

## synth_stage.interactions_stg

Typed interaction events.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/interactions_stg`
- Partitioned by: `event_date`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| interaction_id | `STRING` |
| customer_id | `STRING` |
| channel | `STRING` |
| interaction_type | `STRING` |
| event_ts | `TIMESTAMP` |
| duration_seconds | `INT` |
| sentiment_score | `DOUBLE` |
| tags | `ARRAY<STRING>` |

## synth_stage.merchants_stg

Typed merchant reference.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/merchants_stg`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| merchant_id | `STRING` |
| merchant_name | `STRING` |
| category_code | `STRING` |
| city | `STRING` |
| region | `STRING` |
| onboard_date | `DATE` |

## synth_stage.fx_rates_stg

Typed FX rates.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/fx_rates_stg`
- Partitioned by: `load_date`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| rate_date | `DATE` |
| from_currency | `STRING` |
| to_currency | `STRING` |
| rate | `DECIMAL(18,8)` |

## synth_stage.bureau_scores_stg

Typed bureau scores, latest per customer per batch.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/bureau_scores_stg`
- Partitioned by: `batch_id`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| customer_id | `STRING` |
| bureau_score | `INT` |
| score_band | `STRING` |
| inquiry_count_6m | `INT` |
| delinquency_flags | `ARRAY<STRING>` |
| report_date | `DATE` |

## synth_stage.rejected_records

Rows rejected by ingestion validation, kept for replay.

- Type: external (PARQUET)
- HDFS location: `/data/curated/stage/rejected_records`
- Partitioned by: `load_date`, `source_name`
- DDL: `sql/ddl/02_synth_stage_tables.hql`

| column | type |
|---|---|
| record_payload | `STRING` |
| reject_reason | `STRING` |
| rejected_ts | `TIMESTAMP` |
