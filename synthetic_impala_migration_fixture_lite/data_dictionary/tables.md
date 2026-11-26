# Data dictionary

Synthetic. Every table, column and value is fictional.

## SYNTH_RAW

External landing tables over delivered files.

### `synth_raw.acct_master_raw`

Comma-delimited account master extract. _(external, TEXTFILE, partitioned by load_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| acct_no | `STRING` |
| cust_no | `STRING` |
| product_cd | `STRING` |
| opened_on | `STRING` |
| closed_on | `STRING` |
| acct_status | `STRING` |
| limit_amt | `STRING` |
| balance_amt | `STRING` |
| ccy | `STRING` |
| load_dt | `STRING` |

### `synth_raw.cust_profile_raw`

Customer profile feed (JSON lines). _(external, TEXTFILE, partitioned by load_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| cust_no | `STRING` |
| display_name | `STRING` |
| birth_yr | `INT` |
| email | `STRING` |
| phones | `ARRAY<STRING>` |
| addr | `STRUCT<street:STRING,city:STRING,region:STRING,postcode:STRING>` |
| tier | `STRING` |
| created_at | `STRING` |
| load_dt | `STRING` |

### `synth_raw.txn_events_raw`

Pipe-delimited transaction events, several batches per day. _(external, TEXTFILE, partitioned by load_dt, batch_no; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| txn_ref | `STRING` |
| acct_no | `STRING` |
| merchant_cd | `STRING` |
| event_ts | `STRING` |
| amt | `STRING` |
| ccy | `STRING` |
| channel | `STRING` |
| txn_kind | `STRING` |
| load_dt | `STRING` |
| batch_no | `STRING` |

### `synth_raw.product_ref_raw`

Product reference (quoted CSV). _(external, TEXTFILE; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| product_cd | `STRING` |
| product_name | `STRING` |
| family | `STRING` |
| apr | `STRING` |
| fee | `STRING` |
| active_flag | `STRING` |

### `synth_raw.loan_app_raw`

Loan application events (Avro). _(external, AVRO, partitioned by load_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| app_ref | `STRING` |
| cust_no | `STRING` |
| product_cd | `STRING` |
| channel | `STRING` |
| req_amt | `DOUBLE` |
| submitted_at | `STRING` |
| outcome | `STRING` |
| decided_at | `STRING` |
| attrs | `MAP<STRING,STRING>` |
| load_dt | `STRING` |

### `synth_raw.contact_events_raw`

Customer contact events (JSON lines). _(external, TEXTFILE, partitioned by event_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| contact_ref | `STRING` |
| cust_no | `STRING` |
| channel | `STRING` |
| reason | `STRING` |
| event_ts | `STRING` |
| handle_secs | `INT` |
| sentiment | `DOUBLE` |
| labels | `ARRAY<STRING>` |
| event_dt | `STRING` |

### `synth_raw.vendor_risk_raw`

Synthetic third-party risk score delivery. _(external, PARQUET, partitioned by batch_no; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| cust_no | `STRING` |
| vendor_score | `INT` |
| vendor_band | `STRING` |
| enquiries_6m | `INT` |
| flags | `ARRAY<STRING>` |
| as_of | `STRING` |
| batch_no | `STRING` |

### `synth_raw.merchant_ref_raw`

Tab-delimited merchant reference pulled from the ops database. _(external, TEXTFILE; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| merchant_cd | `STRING` |
| merchant_name | `STRING` |
| mcc | `STRING` |
| city | `STRING` |
| region | `STRING` |

## SYNTH_STAGE

Typed staging tables.

### `synth_stage.acct_master_stg`

Typed account master. _(external, PARQUET, partitioned by load_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| acct_no | `STRING` |
| cust_no | `STRING` |
| product_cd | `STRING` |
| opened_on | `DATE` |
| closed_on | `DATE` |
| acct_status | `STRING` |
| limit_amt | `DECIMAL(18,2)` |
| balance_amt | `DECIMAL(18,2)` |
| ccy | `STRING` |
| row_hash | `STRING` |
| loaded_at | `TIMESTAMP` |
| load_dt | `STRING` |

### `synth_stage.cust_profile_stg`

Typed customer profiles with masked e-mail. _(external, PARQUET, partitioned by load_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| cust_no | `STRING` |
| display_name | `STRING` |
| birth_yr | `INT` |
| email_masked | `STRING` |
| phones | `ARRAY<STRING>` |
| addr | `STRUCT<street:STRING,city:STRING,region:STRING,postcode:STRING>` |
| tier | `STRING` |
| created_at | `TIMESTAMP` |
| row_hash | `STRING` |
| loaded_at | `TIMESTAMP` |
| load_dt | `STRING` |

### `synth_stage.txn_events_stg`

Typed transactions partitioned by business date and batch. _(external, PARQUET, partitioned by txn_dt, batch_no; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| txn_ref | `STRING` |
| acct_no | `STRING` |
| merchant_cd | `STRING` |
| event_ts | `TIMESTAMP` |
| amt | `DECIMAL(18,2)` |
| ccy | `STRING` |
| channel | `STRING` |
| txn_kind | `STRING` |
| loaded_at | `TIMESTAMP` |
| txn_dt | `STRING` |
| batch_no | `STRING` |

### `synth_stage.product_ref_stg`

Typed product reference. _(managed, ORC; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| product_cd | `STRING` |
| product_name | `STRING` |
| family | `STRING` |
| apr | `DECIMAL(9,4)` |
| fee | `DECIMAL(18,2)` |
| active_flag | `BOOLEAN` |

### `synth_stage.loan_app_stg`

Typed loan applications. _(external, PARQUET, partitioned by load_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| app_ref | `STRING` |
| cust_no | `STRING` |
| product_cd | `STRING` |
| channel | `STRING` |
| req_amt | `DECIMAL(18,2)` |
| submitted_at | `TIMESTAMP` |
| outcome | `STRING` |
| decided_at | `TIMESTAMP` |
| attrs | `MAP<STRING,STRING>` |
| load_dt | `STRING` |

### `synth_stage.contact_events_stg`

Typed contact events. _(external, PARQUET, partitioned by event_dt; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| contact_ref | `STRING` |
| cust_no | `STRING` |
| channel | `STRING` |
| reason | `STRING` |
| event_ts | `TIMESTAMP` |
| handle_secs | `INT` |
| sentiment | `DOUBLE` |
| labels | `ARRAY<STRING>` |
| event_dt | `STRING` |

### `synth_stage.vendor_risk_stg`

Latest vendor risk score per customer per batch. _(external, PARQUET, partitioned by batch_no; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| cust_no | `STRING` |
| vendor_score | `INT` |
| vendor_band | `STRING` |
| enquiries_6m | `INT` |
| flags | `ARRAY<STRING>` |
| as_of | `DATE` |
| batch_no | `STRING` |

### `synth_stage.merchant_ref_stg`

Typed merchant reference with MCC grouping. _(external, PARQUET; DDL `sql/ddl/01_raw_stage.hql`)_

| column | type |
|---|---|
| merchant_cd | `STRING` |
| merchant_name | `STRING` |
| mcc | `STRING` |
| mcc_group | `STRING` |
| city | `STRING` |
| region | `STRING` |

## SYNTH_CORE

Dimensions, facts and snapshots.

### `synth_core.d_customer`

Type-2 customer dimension. _(managed, ORC, bucketed by cust_no (8); DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| cust_no | `STRING` |
| display_name | `STRING` |
| birth_yr | `INT` |
| email_masked | `STRING` |
| primary_phone | `STRING` |
| addr | `STRUCT<street:STRING,city:STRING,region:STRING,postcode:STRING>` |
| tier | `STRING` |
| valid_from | `DATE` |
| valid_to | `DATE` |
| is_current | `BOOLEAN` |
| row_hash | `STRING` |

### `synth_core.d_account`

Type-2 account dimension. _(managed, ORC, bucketed by acct_no (8); DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| acct_key | `BIGINT` |
| acct_no | `STRING` |
| cust_no | `STRING` |
| product_cd | `STRING` |
| opened_on | `DATE` |
| closed_on | `DATE` |
| acct_status | `STRING` |
| limit_amt | `DECIMAL(18,2)` |
| ccy | `STRING` |
| valid_from | `DATE` |
| valid_to | `DATE` |
| is_current | `BOOLEAN` |

### `synth_core.d_product`

Product dimension. _(managed, PARQUET; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| product_key | `BIGINT` |
| product_cd | `STRING` |
| product_name | `STRING` |
| family | `STRING` |
| apr | `DECIMAL(9,4)` |
| fee | `DECIMAL(18,2)` |
| active_flag | `BOOLEAN` |

### `synth_core.d_merchant`

Merchant dimension. _(managed, PARQUET; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| merchant_key | `BIGINT` |
| merchant_cd | `STRING` |
| merchant_name | `STRING` |
| mcc | `STRING` |
| mcc_group | `STRING` |
| city | `STRING` |
| region | `STRING` |

### `synth_core.d_calendar`

Calendar dimension. _(managed, PARQUET; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| date_key | `INT` |
| cal_date | `DATE` |
| yr | `INT` |
| qtr | `INT` |
| mth | `INT` |
| month_id | `STRING` |
| dow | `INT` |
| is_weekend | `BOOLEAN` |
| is_month_end | `BOOLEAN` |

### `synth_core.f_txn`

Transaction fact. _(managed, PARQUET, partitioned by txn_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| txn_ref | `STRING` |
| acct_key | `BIGINT` |
| cust_key | `BIGINT` |
| merchant_key | `BIGINT` |
| event_ts | `TIMESTAMP` |
| amt_local | `DECIMAL(18,2)` |
| ccy | `STRING` |
| amt_usd | `DECIMAL(18,2)` |
| channel | `STRING` |
| txn_kind | `STRING` |
| batch_no | `STRING` |
| txn_dt | `STRING` |

### `synth_core.f_loan_app`

Loan application fact. _(managed, PARQUET, partitioned by app_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| app_ref | `STRING` |
| cust_key | `BIGINT` |
| product_key | `BIGINT` |
| channel | `STRING` |
| req_amt | `DECIMAL(18,2)` |
| outcome | `STRING` |
| decision_hrs | `DOUBLE` |
| attrs | `MAP<STRING,STRING>` |
| app_dt | `STRING` |

### `synth_core.s_account_daily`

Daily account snapshot. _(managed, PARQUET, partitioned by snap_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| acct_key | `BIGINT` |
| cust_key | `BIGINT` |
| product_key | `BIGINT` |
| balance_amt | `DECIMAL(18,2)` |
| limit_amt | `DECIMAL(18,2)` |
| utilisation | `DOUBLE` |
| dpd | `INT` |
| acct_status | `STRING` |
| snap_dt | `STRING` |

### `synth_core.v_open_accounts`

Current open accounts. _(view, VIEW; DDL `sql/views/views.hql`)_

| column | type |
|---|---|
| acct_key | `BIGINT` |
| acct_no | `STRING` |
| cust_no | `STRING` |
| product_cd | `STRING` |
| opened_on | `DATE` |
| limit_amt | `DECIMAL(18,2)` |
| ccy | `STRING` |

## SYNTH_FEATURES

Model features and scores.

### `synth_features.ft_txn_windows`

Rolling transaction window features. _(external, PARQUET, partitioned by asof_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| txn_cnt_7d | `INT` |
| txn_cnt_30d | `INT` |
| amt_usd_30d | `DECIMAL(18,2)` |
| max_amt_30d | `DECIMAL(18,2)` |
| merchants_30d | `INT` |
| asof_dt | `STRING` |

### `synth_features.ft_account_health`

Utilisation and delinquency features. _(external, PARQUET, partitioned by asof_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| avg_util_30d | `DOUBLE` |
| util_trend_90d | `DOUBLE` |
| max_dpd_90d | `INT` |
| asof_dt | `STRING` |

### `synth_features.ft_contact_signals`

Contact-centre behaviour features. _(external, PARQUET, partitioned by asof_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| contacts_30d | `INT` |
| complaints_90d | `INT` |
| avg_sentiment_30d | `DOUBLE` |
| top_labels | `ARRAY<STRING>` |
| asof_dt | `STRING` |

### `synth_features.ft_customer_profile`

Model-ready customer profile with a sparse feature map. _(external, PARQUET, partitioned by asof_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| vendor_score | `INT` |
| tenure_mths | `INT` |
| risk_flags | `ARRAY<STRING>` |
| feature_map | `MAP<STRING,DOUBLE>` |
| asof_dt | `STRING` |

### `synth_features.score_output`

Batch probability-of-default scores. _(external, PARQUET, partitioned by score_dt, model_id; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| model_ver | `STRING` |
| pd_score | `DOUBLE` |
| band | `STRING` |
| scored_at | `TIMESTAMP` |
| arm | `STRING` |
| score_dt | `STRING` |
| model_id | `STRING` |

### `synth_features.v_latest_profile`

Latest asof_dt slice of ft_customer_profile. _(view, VIEW; DDL `sql/views/views.hql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| vendor_score | `INT` |
| tenure_mths | `INT` |
| risk_flags | `ARRAY<STRING>` |
| feature_map | `MAP<STRING,DOUBLE>` |
| asof_dt | `STRING` |

## SYNTH_MART

Impala-facing marts.

### `synth_mart.m_daily_channel_kpi`

Daily KPIs by channel. _(external, PARQUET, partitioned by txn_dt; DDL `sql/ddl/03_mart_impala.sql`)_

| column | type |
|---|---|
| channel | `STRING` |
| txn_kind | `STRING` |
| txn_cnt | `BIGINT` |
| amt_usd | `DECIMAL(22,2)` |
| customers | `BIGINT` |
| txn_dt | `STRING` |

### `synth_mart.m_monthly_product`

Monthly product book. _(external, PARQUET, partitioned by month_id; DDL `sql/ddl/03_mart_impala.sql`)_

| column | type |
|---|---|
| product_key | `BIGINT` |
| product_name | `STRING` |
| open_accts | `BIGINT` |
| new_accts | `BIGINT` |
| balance_total | `DECIMAL(22,2)` |
| month_id | `STRING` |

### `synth_mart.m_customer_summary`

One row per customer; rebuilt nightly by Impala CTAS. _(managed, PARQUET; DDL `sql/ddl/03_mart_impala.sql`)_

| column | type |
|---|---|
| cust_key | `BIGINT` |
| cust_no | `STRING` |
| tier | `STRING` |
| region | `STRING` |
| open_accts | `BIGINT` |
| balance_total | `DECIMAL(22,2)` |
| latest_pd | `DOUBLE` |
| band | `STRING` |

### `synth_mart.m_risk_bands`

Exposure by product family and score band. _(external, PARQUET, partitioned by snap_dt; DDL `sql/ddl/03_mart_impala.sql`)_

| column | type |
|---|---|
| family | `STRING` |
| band | `STRING` |
| accts | `BIGINT` |
| exposure | `DECIMAL(22,2)` |
| avg_util | `DOUBLE` |
| dpd30_cnt | `BIGINT` |
| snap_dt | `STRING` |

### `synth_mart.m_app_funnel`

Monthly application funnel. _(external, PARQUET, partitioned by month_id; DDL `sql/ddl/03_mart_impala.sql`)_

| column | type |
|---|---|
| channel | `STRING` |
| family | `STRING` |
| submitted | `BIGINT` |
| approved | `BIGINT` |
| declined | `BIGINT` |
| approval_rate | `DOUBLE` |
| month_id | `STRING` |

### `synth_mart.v_kpi_board`

Executive KPI board (Impala view). _(view, VIEW; DDL `sql/ddl/03_mart_impala.sql`)_

| column | type |
|---|---|
| txn_dt | `STRING` |
| txn_cnt | `BIGINT` |
| amt_usd | `DECIMAL(22,2)` |
| exposure | `DECIMAL(22,2)` |

## SYNTH_AUDIT

Run log, data quality and batch control.

### `synth_audit.run_log`

One row per job run. _(managed, TEXTFILE, partitioned by run_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| run_id | `STRING` |
| job | `STRING` |
| status | `STRING` |
| started_at | `TIMESTAMP` |
| ended_at | `TIMESTAMP` |
| rows_out | `BIGINT` |
| err_msg | `STRING` |
| run_dt | `STRING` |

### `synth_audit.dq_outcome`

Data-quality check outcomes. _(managed, PARQUET, partitioned by run_dt; DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| table_fqn | `STRING` |
| checks | `ARRAY<STRUCT<check_name:STRING,passed:BOOLEAN,bad_rows:BIGINT>>` |
| checked_at | `TIMESTAMP` |
| verdict | `STRING` |
| run_dt | `STRING` |

### `synth_audit.batch_ctrl`

Hive ACID batch control table. _(managed, ORC, bucketed by batch_no (4); DDL `sql/ddl/02_core_features_audit.hql`)_

| column | type |
|---|---|
| batch_no | `STRING` |
| feed | `STRING` |
| business_dt | `STRING` |
| state | `STRING` |
| row_cnt | `BIGINT` |
| opened_at | `TIMESTAMP` |
| closed_at | `TIMESTAMP` |
