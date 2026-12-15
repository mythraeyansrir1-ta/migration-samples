# SynthMart Data Dictionary

Fully synthetic. Generated from `synthetic_table_catalog.csv`; keep both in sync.


## SYNTH_RAW

### SYNTH_RAW.raw_customer_master

Daily customer master extract. Storage: TEXTFILE (EXTERNAL). Produced by: `landing:upstream_core_banking`.

In prod `cust_id` arrives encrypted: base64(iv + AES-256-CBC(cust_id)), a fresh IV per row. The stage load decrypts it (`secure_ids.id_expr`, Hive UDF `synth_decrypt_id`, key in the jceks keystore) before any dedup or join. Dev extracts are in clear.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| first_nm | string | |
| last_nm | string | |
| birth_dt | date | |
| segment_cd | string | |
| branch_id | string | |
| open_dt | date | |
| status_cd | string | |
| zip5 | string | |
| load_date | string | yes |

### SYNTH_RAW.raw_account_master

Daily account master extract. Storage: TEXTFILE (EXTERNAL). Produced by: `landing:upstream_core_banking`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| product_cd | string | |
| open_dt | date | |
| close_dt | date | |
| acct_status | string | |
| branch_id | string | |
| currency_cd | string | |
| load_date | string | yes |

### SYNTH_RAW.raw_deposit_txn

Deposit transactions. Storage: AVRO (EXTERNAL). Produced by: `landing:upstream_core_banking`.

| column | type | partition |
|---|---|---|
| txn_id | string | |
| acct_id | string | |
| txn_ts | timestamp | |
| txn_amt | decimal(18,2) | |
| txn_type_cd | string | |
| channel_cd | string | |
| merchant_cat | string | |
| load_date | string | yes |

### SYNTH_RAW.raw_loan_txn

Loan transactions. Storage: AVRO (EXTERNAL). Produced by: `landing:upstream_core_banking`.

| column | type | partition |
|---|---|---|
| txn_id | string | |
| acct_id | string | |
| txn_ts | timestamp | |
| principal_amt | decimal(18,2) | |
| interest_amt | decimal(18,2) | |
| txn_type_cd | string | |
| load_date | string | yes |

### SYNTH_RAW.raw_card_txn

Card transactions. Storage: AVRO (EXTERNAL). Produced by: `landing:upstream_core_banking`.

| column | type | partition |
|---|---|---|
| txn_id | string | |
| acct_id | string | |
| txn_ts | timestamp | |
| txn_amt | decimal(18,2) | |
| mcc_cd | string | |
| channel_cd | string | |
| load_date | string | yes |

### SYNTH_RAW.raw_branch_ref

Branch reference. Storage: TEXTFILE (EXTERNAL). Produced by: `landing:reference_data`.

| column | type | partition |
|---|---|---|
| branch_id | string | |
| branch_nm | string | |
| region_cd | string | |
| market_cd | string | |
| open_dt | date | |
| sq_ft | int | |

### SYNTH_RAW.raw_product_ref

Product reference. Storage: TEXTFILE (EXTERNAL). Produced by: `landing:reference_data`.

| column | type | partition |
|---|---|---|
| product_cd | string | |
| product_nm | string | |
| product_family | string | |
| line_of_business | string | |
| is_active | tinyint | |

### SYNTH_RAW.raw_channel_events

Digital and branch channel events. Storage: JSON (EXTERNAL). Produced by: `landing:digital_events`.

| column | type | partition |
|---|---|---|
| event_id | string | |
| cust_id | string | |
| event_ts | timestamp | |
| channel_cd | string | |
| event_type | string | |
| device_type | string | |
| session_id | string | |
| load_date | string | yes |

### SYNTH_RAW.raw_rm_assignment

Relationship manager assignment. Storage: TEXTFILE (EXTERNAL). Produced by: `landing:crm_extract`.

In prod `cust_id` arrives encrypted: base64(iv + AES-256-CBC(cust_id)), a fresh IV per row. The stage load decrypts it (`secure_ids.id_expr`, Hive UDF `synth_decrypt_id`, key in the jceks keystore) before any dedup or join. Dev extracts are in clear.

| column | type | partition |
|---|---|---|
| a_user_id | string | |
| cust_id | string | |
| rm_role_cd | string | |
| assign_start_dt | date | |
| assign_end_dt | date | |
| load_date | string | yes |

### SYNTH_RAW.raw_credit_bureau

Monthly bureau attributes. Storage: PARQUET (EXTERNAL). Produced by: `landing:bureau_feed`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| bureau_score | smallint | |
| score_dt | date | |
| delinquency_cnt | tinyint | |
| utilization_pct | float | |
| inquiries_6m | tinyint | |
| load_date | string | yes |

### SYNTH_RAW.raw_business_calendar

Business calendar. Storage: TEXTFILE (EXTERNAL). Produced by: `landing:reference_data`.

| column | type | partition |
|---|---|---|
| cal_date | date | |
| is_business_day | tinyint | |
| fiscal_month | string | |
| fiscal_qtr | string | |


## SYNTH_STAGE

### SYNTH_STAGE.stg_customer

Cleansed customer. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| full_nm | string | |
| age_yrs | smallint | |
| segment_cd | string | |
| branch_id | string | |
| tenure_months | int | |
| status_cd | string | |
| zip5 | string | |
| load_date | string | yes |

### SYNTH_STAGE.stg_account

Cleansed account with product family. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| product_cd | string | |
| product_family | string | |
| open_dt | date | |
| close_dt | date | |
| is_open | tinyint | |
| branch_id | string | |
| load_date | string | yes |

### SYNTH_STAGE.stg_daily_balance

Account end-of-day balance. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| ledger_bal | decimal(18,2) | |
| avail_bal | decimal(18,2) | |
| product_family | string | |
| business_date | string | yes |

### SYNTH_STAGE.stg_txn_enriched

Unified transactions (deposit, loan, card). Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| txn_id | string | |
| acct_id | string | |
| cust_id | string | |
| txn_ts | timestamp | |
| txn_amt | decimal(18,2) | |
| txn_type_cd | string | |
| channel_cd | string | |
| source_sys | string | |
| txn_month | string | yes |

### SYNTH_STAGE.stg_loan_position

Loan positions. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| principal_bal | decimal(18,2) | |
| rate_pct | float | |
| days_past_due | smallint | |
| business_date | string | yes |

### SYNTH_STAGE.stg_card_position

Card positions. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| card_bal | decimal(18,2) | |
| credit_limit | decimal(18,2) | |
| utilization_pct | float | |
| business_date | string | yes |

### SYNTH_STAGE.stg_channel_events

Channel events, deduplicated. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| event_id | string | |
| cust_id | string | |
| event_ts | timestamp | |
| channel_cd | string | |
| event_type | string | |
| device_type | string | |
| event_date | string | yes |

### SYNTH_STAGE.stg_product_holdings

Product holdings snapshot. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| product_cd | string | |
| acct_cnt | int | |
| first_open_dt | date | |
| snapshot_month | string | yes |

### SYNTH_STAGE.stg_rm_portfolio

RM portfolio snapshot. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| a_user_id | string | |
| cust_id | string | |
| rm_role_cd | string | |
| is_primary | tinyint | |
| snapshot_month | string | yes |

### SYNTH_STAGE.stg_business_calendar

Business calendar with prior business date. Storage: PARQUET (MANAGED). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cal_date | date | |
| is_business_day | tinyint | |
| prior_business_date | date | |
| fiscal_month | string | |


## SYNTH_CORE

### SYNTH_CORE.core_customer_dim

Customer dimension (SCD1). Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| full_nm | string | |
| segment_cd | string | |
| branch_id | string | |
| region_cd | string | |
| age_yrs | smallint | |
| tenure_months | int | |
| household_id | string | |
| is_active | tinyint | |

### SYNTH_CORE.core_account_dim

Account dimension. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| product_cd | string | |
| product_family | string | |
| line_of_business | string | |
| open_dt | date | |
| close_dt | date | |
| is_open | tinyint | |

### SYNTH_CORE.core_daily_balances

Daily balances with MTD average. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| acct_id | string | |
| product_family | string | |
| ledger_bal | decimal(18,2) | |
| avail_bal | decimal(18,2) | |
| avg_bal_mtd | decimal(18,2) | |
| business_date | string | yes |

### SYNTH_CORE.core_monthly_balances

Monthly balance rollup. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| month_end_dt | date | |
| avg_bal | decimal(18,2) | |
| end_bal | decimal(18,2) | |
| max_bal | decimal(18,2) | |
| min_bal | decimal(18,2) | |
| period | string | yes |

### SYNTH_CORE.core_txn_monthly

Monthly transaction rollup. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| channel_cd | string | |
| txn_cnt | int | |
| txn_amt | decimal(18,2) | |
| debit_cnt | int | |
| credit_cnt | int | |
| period | string | yes |

### SYNTH_CORE.core_product_holdings

Monthly product holdings. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| acct_cnt | smallint | |
| holding_flag | tinyint | |
| tenure_months | int | |
| period | string | yes |

### SYNTH_CORE.core_household

Household membership. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| household_id | string | |
| cust_id | string | |
| hh_role_cd | string | |
| hh_size | tinyint | |

### SYNTH_CORE.core_branch_dim

Branch dimension. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| branch_id | string | |
| branch_nm | string | |
| region_cd | string | |
| market_cd | string | |

### SYNTH_CORE.core_revenue_monthly

Monthly revenue by product family. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| nii_amt | decimal(18,2) | |
| fee_amt | decimal(18,2) | |
| total_rev | decimal(18,2) | |
| period | string | yes |

### SYNTH_CORE.core_channel_usage_monthly

Monthly channel usage. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.pipeline_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| channel_cd | string | |
| session_cnt | int | |
| txn_cnt | int | |
| last_event_ts | timestamp | |
| period | string | yes |


## SYNTH_FEATURES

### SYNTH_FEATURES.ftr_credit_monthly

Credit features. Storage: PARQUET (EXTERNAL). Produced by: `features.feature_builders`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| bureau_score | smallint | |
| utilization_pct | float | |
| dpd_max | smallint | |
| loan_bal | decimal(18,2) | |
| card_bal | decimal(18,2) | |
| credit_limit | decimal(18,2) | |
| period | string | yes |

### SYNTH_FEATURES.ftr_deposit_monthly

Deposit features. Storage: PARQUET (EXTERNAL). Produced by: `features.feature_builders`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| dda_avg_bal | decimal(18,2) | |
| sav_avg_bal | decimal(18,2) | |
| cd_avg_bal | decimal(18,2) | |
| bal_trend_3m | double | |
| deposit_cnt | int | |
| withdrawal_cnt | int | |
| period | string | yes |

### SYNTH_FEATURES.ftr_revenue_monthly

Revenue features. Storage: PARQUET (EXTERNAL). Produced by: `features.feature_builders`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| nii_3m | decimal(18,2) | |
| fee_3m | decimal(18,2) | |
| total_rev_12m | decimal(18,2) | |
| rev_rank | int | |
| period | string | yes |

### SYNTH_FEATURES.ftr_customer_360

Customer 360 wide feature set. Storage: PARQUET (EXTERNAL). Produced by: `features.customer_360`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| segment_cd | string | |
| age_yrs | smallint | |
| tenure_months | int | |
| product_cnt | smallint | |
| total_bal | decimal(18,2) | |
| total_rev_12m | decimal(18,2) | |
| digital_flag | tinyint | |
| region_cd | string | |
| period | string | yes |

### SYNTH_FEATURES.ftr_delta_features

Period-over-period deltas. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.build_model_input`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| feature_nm | string | |
| curr_val | double | |
| prior_val | double | |
| delta_abs | double | |
| delta_pct | double | |
| period | string | yes |

### SYNTH_FEATURES.ftr_model_input

Attrition model input. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.build_model_input`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| segment_cd | string | |
| total_bal | decimal(18,2) | |
| product_cnt | smallint | |
| bureau_score | smallint | |
| utilization_pct | float | |
| bal_trend_3m | double | |
| total_rev_12m | decimal(18,2) | |
| digital_flag | tinyint | |
| attrition_flag | tinyint | |
| period | string | yes |

### SYNTH_FEATURES.ftr_txn_behavior

Transaction behaviour features. Storage: PARQUET (EXTERNAL). Produced by: `features.feature_builders`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| avg_txn_amt | double | |
| txn_cnt_3m | int | |
| max_txn_amt | decimal(18,2) | |
| merchant_div_idx | float | |
| period | string | yes |

### SYNTH_FEATURES.ftr_digital_engagement

Digital engagement features. Storage: PARQUET (EXTERNAL). Produced by: `features.feature_builders`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| login_days | int | |
| mobile_share | float | |
| last_login_dt | date | |
| engagement_band | string | |
| period | string | yes |


## SYNTH_MART

### SYNTH_MART.mart_customer_summary

Customer summary for SQL Server IQ app. Storage: PARQUET (EXTERNAL). Produced by: `iq_pipelines.build_customer_summary`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| a_user_id | string | |
| segment_cd | string | |
| total_bal | decimal(18,2) | |
| total_rev_12m | decimal(18,2) | |
| product_cnt | smallint | |
| attrition_score | double | |
| business_date | string | yes |

### SYNTH_MART.mart_attrition_scores

Attrition model scores. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.score_attrition`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| model_nm | string | |
| score | double | |
| score_decile | tinyint | |
| score_band | string | |
| model_version | string | |
| run_date | string | yes |

### SYNTH_MART.mart_rm_book

RM book of business. Storage: PARQUET (EXTERNAL). Produced by: `iq_pipelines.run_iq_loads`.

| column | type | partition |
|---|---|---|
| a_user_id | string | |
| cust_id | string | |
| rm_role_cd | string | |
| book_bal | decimal(18,2) | |
| book_rev | decimal(18,2) | |
| business_date | string | yes |

### SYNTH_MART.mart_shap_explanations

SHAP reason codes. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.score_attrition`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| model_nm | string | |
| feature_nm | string | |
| shap_value | double | |
| feature_rank | tinyint | |
| run_date | string | yes |

### SYNTH_MART.mart_score_history

Score history (all models). Storage: PARQUET (EXTERNAL). Produced by: `ml_model.score_attrition`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| model_nm | string | |
| score | double | |
| run_date | string | yes |


## SYNTH_AUDIT

### SYNTH_AUDIT.aud_job_runs

Job run log. Storage: PARQUET (MANAGED). Produced by: `iq_pipelines.run_iq_loads`.

| column | type | partition |
|---|---|---|
| job_nm | string | |
| run_id | string | |
| start_ts | timestamp | |
| end_ts | timestamp | |
| status_cd | string | |
| row_cnt | bigint | |
| business_date | string | |

### SYNTH_AUDIT.aud_model_metrics

Model performance metrics. Storage: PARQUET (MANAGED). Produced by: `ml_model.monitoring`.

| column | type | partition |
|---|---|---|
| model_nm | string | |
| model_version | string | |
| metric_nm | string | |
| metric_val | double | |
| run_date | string | yes |

### SYNTH_AUDIT.aud_psi_csi

PSI and CSI. Storage: PARQUET (MANAGED). Produced by: `ml_model.monitoring`.

| column | type | partition |
|---|---|---|
| model_nm | string | |
| feature_nm | string | |
| psi_val | double | |
| csi_val | double | |
| bin_cnt | tinyint | |
| period | string | yes |

### SYNTH_AUDIT.aud_drift_profiles

whylogs-style drift profiles. Storage: PARQUET (MANAGED). Produced by: `ml_model.monitoring`.

| column | type | partition |
|---|---|---|
| model_nm | string | |
| feature_nm | string | |
| profile_json | string | |
| run_date | string | yes |

