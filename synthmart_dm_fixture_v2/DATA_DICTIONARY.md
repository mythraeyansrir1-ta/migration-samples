# SynthMart Data Dictionary

Fully synthetic. Generated from `synthetic_table_catalog.csv`; keep both in sync.
The retention model's destination tables are `SYNTH_MART.cust_retention_scoring` (final), `SYNTH_MART.cust_retention_score_shap` and `SYNTH_MART.cust_retention_score`; its two very large sources are `SYNTH_FEAT.deposit_txn` and `SYNTH_CORE.account_fact_profit` (tens of billions of rows each).

## SYNTH_RAW

### SYNTH_RAW.raw_customer_master

Daily customer master extract. Storage: TEXTFILE (EXTERNAL). Produced by: `landing:upstream_core_banking`.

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

### SYNTH_RAW.raw_gl_balances

General ledger balances. Storage: PARQUET (EXTERNAL). Produced by: `landing:general_ledger`.

| column | type | partition |
|---|---|---|
| gl_acct_cd | string | |
| branch_id | string | |
| business_date | date | |
| gl_balance | decimal(20,2) | |
| currency_cd | string | |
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

Cleansed customer. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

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

Cleansed account with product family. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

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

Account end-of-day balance. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| ledger_bal | decimal(18,2) | |
| avail_bal | decimal(18,2) | |
| product_family | string | |
| business_date | string | yes |

### SYNTH_STAGE.stg_txn_enriched

Unified transactions (deposit, loan, card). Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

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

Loan positions. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| principal_bal | decimal(18,2) | |
| rate_pct | float | |
| days_past_due | smallint | |
| business_date | string | yes |

### SYNTH_STAGE.stg_card_position

Card positions. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

| column | type | partition |
|---|---|---|
| acct_id | string | |
| cust_id | string | |
| card_bal | decimal(18,2) | |
| credit_limit | decimal(18,2) | |
| utilization_pct | float | |
| business_date | string | yes |

### SYNTH_STAGE.stg_channel_events

Channel events, deduplicated. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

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

Product holdings snapshot. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| product_cd | string | |
| acct_cnt | int | |
| first_open_dt | date | |
| snapshot_month | string | yes |

### SYNTH_STAGE.stg_rm_portfolio

RM portfolio snapshot. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

| column | type | partition |
|---|---|---|
| a_user_id | string | |
| cust_id | string | |
| rm_role_cd | string | |
| is_primary | tinyint | |
| snapshot_month | string | yes |

### SYNTH_STAGE.stg_business_calendar

Business calendar with prior business date. Storage: PARQUET (MANAGED). Produced by: `data_engineering.stage_loads`.

| column | type | partition |
|---|---|---|
| cal_date | date | |
| is_business_day | tinyint | |
| prior_business_date | date | |
| fiscal_month | string | |


## SYNTH_CORE

### SYNTH_CORE.core_customer_dim

Customer dimension (SCD1). Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.core_dims`.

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

Account dimension. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.core_dims`.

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

Daily balances with MTD average. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.daily_balances`.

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

Monthly balance rollup. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.monthly_rollups`.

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

Monthly transaction rollup. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.monthly_rollups`.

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

Monthly product holdings. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.monthly_rollups`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| acct_cnt | smallint | |
| holding_flag | tinyint | |
| tenure_months | int | |
| period | string | yes |

### SYNTH_CORE.core_household

Household membership. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.core_dims`.

| column | type | partition |
|---|---|---|
| household_id | string | |
| cust_id | string | |
| hh_role_cd | string | |
| hh_size | tinyint | |

### SYNTH_CORE.core_branch_dim

Branch dimension. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.core_dims`.

| column | type | partition |
|---|---|---|
| branch_id | string | |
| branch_nm | string | |
| region_cd | string | |
| market_cd | string | |

### SYNTH_CORE.core_revenue_monthly

Monthly revenue by product family. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.monthly_rollups`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| nii_amt | decimal(18,2) | |
| fee_amt | decimal(18,2) | |
| total_rev | decimal(18,2) | |
| period | string | yes |

### SYNTH_CORE.core_channel_usage_monthly

Monthly channel usage. Storage: PARQUET (EXTERNAL). Produced by: `data_engineering.monthly_rollups`.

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

Credit features. Storage: PARQUET (EXTERNAL). Produced by: `features.credit_features`.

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

Deposit features. Storage: PARQUET (EXTERNAL). Produced by: `features.deposit_features`.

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

Revenue features. Storage: PARQUET (EXTERNAL). Produced by: `features.revenue_features`.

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

### SYNTH_FEATURES.ftr_channel_commercial

Commercial channel features. Storage: PARQUET (EXTERNAL). Produced by: `channel_model_commercial.build_features`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| branch_visits | int | |
| online_sessions | int | |
| rm_contacts | int | |
| wire_cnt | int | |
| ach_cnt | int | |
| pref_channel | string | |
| period | string | yes |

### SYNTH_FEATURES.ftr_channel_consumer

Consumer channel features. Storage: PARQUET (EXTERNAL). Produced by: `channel_model_consumer.build_features`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| mobile_sessions | int | |
| web_sessions | int | |
| atm_txn_cnt | int | |
| branch_txn_cnt | int | |
| call_cnt | int | |
| pref_channel | string | |
| period | string | yes |

### SYNTH_FEATURES.ftr_delta_features

Period-over-period deltas. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.delta_features`.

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

Attrition model input. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.features`.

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

Transaction behaviour features. Storage: PARQUET (EXTERNAL). Produced by: `features.txn_behavior`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| avg_txn_amt | double | |
| txn_cnt_3m | int | |
| max_txn_amt | decimal(18,2) | |
| merchant_div_idx | float | |
| period | string | yes |

### SYNTH_FEATURES.ftr_digital_engagement

Digital engagement features. Storage: PARQUET (EXTERNAL). Produced by: `features.digital_engagement`.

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

### SYNTH_MART.mart_portfolio_snapshot

RM portfolio snapshot. Storage: PARQUET (EXTERNAL). Produced by: `iq_pipelines.build_portfolio_snapshot`.

| column | type | partition |
|---|---|---|
| a_user_id | string | |
| region_cd | string | |
| cust_cnt | int | |
| total_bal | decimal(20,2) | |
| total_rev | decimal(20,2) | |
| business_date | string | yes |

### SYNTH_MART.mart_attrition_scores

Attrition model scores. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.scoring.score_attrition`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| model_nm | string | |
| score | double | |
| score_decile | tinyint | |
| score_band | string | |
| model_version | string | |
| run_date | string | yes |

### SYNTH_MART.mart_nbs_recommendations

Next best solution recommendations. Storage: PARQUET (EXTERNAL). Produced by: `next_best_solution.recommend`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| a_user_id | string | |
| rec_rank | tinyint | |
| product_family | string | |
| propensity | double | |
| reason_cd | string | |
| run_date | string | yes |

### SYNTH_MART.mart_channel_pref_commercial

Commercial channel preference. Storage: PARQUET (EXTERNAL). Produced by: `channel_model_commercial.score`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| a_user_id | string | |
| pref_channel | string | |
| pref_prob | double | |
| period | string | yes |

### SYNTH_MART.mart_channel_pref_consumer

Consumer channel preference. Storage: PARQUET (EXTERNAL). Produced by: `channel_model_consumer.score`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| pref_channel | string | |
| pref_prob | double | |
| second_channel | string | |
| period | string | yes |

### SYNTH_MART.mart_insights_feed

RM insight feed. Storage: PARQUET (EXTERNAL). Produced by: `insights.insights_feed`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| a_user_id | string | |
| insight_type | string | |
| insight_txt | string | |
| priority | smallint | |
| created_dt | date | |
| business_date | string | yes |

### SYNTH_MART.mart_rm_book

RM book of business. Storage: PARQUET (EXTERNAL). Produced by: `iq_pipelines.build_rm_book`.

| column | type | partition |
|---|---|---|
| a_user_id | string | |
| cust_id | string | |
| rm_role_cd | string | |
| book_bal | decimal(18,2) | |
| book_rev | decimal(18,2) | |
| business_date | string | yes |

### SYNTH_MART.mart_product_penetration

Product penetration by region. Storage: PARQUET (EXTERNAL). Produced by: `insights.product_penetration`.

| column | type | partition |
|---|---|---|
| region_cd | string | |
| product_family | string | |
| penetration_pct | float | |
| cust_cnt | int | |
| period | string | yes |

### SYNTH_MART.mart_deposit_trends

Deposit trend flags. Storage: PARQUET (EXTERNAL). Produced by: `insights.deposit_trends`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| a_user_id | string | |
| bal_change_30d | decimal(18,2) | |
| bal_change_90d | decimal(18,2) | |
| trend_flag | string | |
| business_date | string | yes |

### SYNTH_MART.mart_credit_exposure

Credit exposure. Storage: PARQUET (EXTERNAL). Produced by: `insights.credit_exposure`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| a_user_id | string | |
| total_exposure | decimal(20,2) | |
| utilization_pct | float | |
| risk_band | string | |
| period | string | yes |

### SYNTH_MART.mart_revenue_attribution

Revenue attribution. Storage: PARQUET (EXTERNAL). Produced by: `insights.revenue_attribution`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| product_family | string | |
| rev_amt | decimal(18,2) | |
| attribution_pct | float | |
| period | string | yes |

### SYNTH_MART.mart_shap_explanations

SHAP reason codes. Storage: PARQUET (EXTERNAL). Produced by: `ml_model.scoring.score_shap`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| model_nm | string | |
| feature_nm | string | |
| shap_value | double | |
| feature_rank | tinyint | |
| run_date | string | yes |

### SYNTH_MART.mart_greenprint_extract

Greenprint planning extract. Storage: PARQUET (EXTERNAL). Produced by: `greenprint_extraction.extract`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| a_user_id | string | |
| blueprint_section | string | |
| metric_nm | string | |
| metric_val | double | |
| business_date | string | yes |

### SYNTH_MART.mart_score_history

Score history (all models). Storage: PARQUET (EXTERNAL). Produced by: `ml_model.scoring.score_attrition`.

| column | type | partition |
|---|---|---|
| cust_id | string | |
| model_nm | string | |
| score | double | |
| run_date | string | yes |


## SYNTH_AUDIT

### SYNTH_AUDIT.aud_job_runs

Job run log. Storage: PARQUET (MANAGED). Produced by: `monitoring.job_tracker`.

| column | type | partition |
|---|---|---|
| job_nm | string | |
| run_id | string | |
| start_ts | timestamp | |
| end_ts | timestamp | |
| status_cd | string | |
| row_cnt | bigint | |
| business_date | string | |

### SYNTH_AUDIT.aud_row_counts

Row counts per table and date. Storage: PARQUET (MANAGED). Produced by: `data_engineering.reconciliation`.

| column | type | partition |
|---|---|---|
| table_nm | string | |
| business_date | string | |
| row_cnt | bigint | |
| check_ts | timestamp | |

### SYNTH_AUDIT.aud_model_metrics

Model performance metrics. Storage: PARQUET (MANAGED). Produced by: `ml_model.monitoring.monthly_monitoring`.

| column | type | partition |
|---|---|---|
| model_nm | string | |
| model_version | string | |
| metric_nm | string | |
| metric_val | double | |
| run_date | string | yes |

### SYNTH_AUDIT.aud_psi_csi

PSI and CSI. Storage: PARQUET (MANAGED). Produced by: `ml_model.monitoring.stability`.

| column | type | partition |
|---|---|---|
| model_nm | string | |
| feature_nm | string | |
| psi_val | double | |
| csi_val | double | |
| bin_cnt | tinyint | |
| period | string | yes |

### SYNTH_AUDIT.aud_reconciliation

Source/target reconciliation. Storage: PARQUET (MANAGED). Produced by: `data_engineering.reconciliation`.

| column | type | partition |
|---|---|---|
| table_nm | string | |
| business_date | string | |
| src_cnt | bigint | |
| tgt_cnt | bigint | |
| src_sum | decimal(22,2) | |
| tgt_sum | decimal(22,2) | |
| is_match | tinyint | |

### SYNTH_AUDIT.aud_drift_profiles

whylogs-style drift profiles. Storage: PARQUET (MANAGED). Produced by: `ml_model.drift.profile_writer`.

| column | type | partition |
|---|---|---|
| model_nm | string | |
| feature_nm | string | |
| profile_json | string | |
| run_date | string | yes |


## SYNTH_CORE

### SYNTH_CORE.customer

Customer master, one row per cust_key/cust_seq (Hive). Storage: PARQUET (EXTERNAL). Produced by: `landing:core_banking_mdm`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| cust_seq | string | |
| cust_name | string | |
| close_dt | string | |
| web_banking_nbr | string | |
| household_id | string | |
| cust_type | string | |
| tax_id | string | |
| cust_id | string | |
| private_wlth_ind | string | |
| charge_off_ind | string | |
| priority_bnk_ind | string | |
| valid_email_ind | string | |
| valid_prim_phone_ind | string | |
| first_acct_open_dt | string | |
| pwm_code | string | |
| priority_banking_bus_ind | string | |
| ccsi_current_ind | string | |
| cust_tiebreaker | string | |
| create_business_dt | string | |

### SYNTH_CORE.customer_account

Customer-to-account bridge (Hive). Storage: PARQUET (EXTERNAL). Produced by: `landing:core_banking_mdm`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| cust_seq | string | |
| ar_id | string | |
| acct_holder_ind | string | |
| prim_cust_ind | string | |

### SYNTH_CORE.account

Account master (Hive). Storage: PARQUET (EXTERNAL). Produced by: `landing:core_banking_mdm`.

| column | type | partition |
|---|---|---|
| ar_id | string | |
| close_dt | string | |
| closed_ind | string | |
| product_cd | string | |
| business_segment_cd | string | |
| open_dt | string | |
| closed_to_post_type_cd | string | |

### SYNTH_CORE.product_hier

Product hierarchy, small; broadcast joined (Hive). Storage: PARQUET (EXTERNAL). Produced by: `landing:core_banking_mdm`.

| column | type | partition |
|---|---|---|
| product_cd | string | |
| core_product_class_desc | string | |
| current_product_ind | string | |


## SYNTH_ORA

### SYNTH_ORA.customer

Customer master, one row per cust_key/cust_seq (Oracle mirror (JDBC)). Storage: ORACLE (ORACLE_MIRROR). Produced by: `landing:oracle_cust_mirror`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| cust_seq | string | |
| cust_name | string | |
| close_dt | string | |
| web_banking_nbr | string | |
| household_id | string | |
| cust_type | string | |
| tax_id | string | |
| cust_id | string | |
| private_wlth_ind | string | |
| charge_off_ind | string | |
| priority_bnk_ind | string | |
| valid_email_ind | string | |
| valid_prim_phone_ind | string | |
| first_acct_open_dt | string | |
| pwm_code | string | |
| priority_banking_bus_ind | string | |
| ccsi_current_ind | string | |
| cust_tiebreaker | string | |
| create_business_dt | string | |

### SYNTH_ORA.customer_account

Customer-to-account bridge (Oracle mirror (JDBC)). Storage: ORACLE (ORACLE_MIRROR). Produced by: `landing:oracle_cust_mirror`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| cust_seq | string | |
| ar_id | string | |
| acct_holder_ind | string | |
| prim_cust_ind | string | |

### SYNTH_ORA.account

Account master (Oracle mirror (JDBC)). Storage: ORACLE (ORACLE_MIRROR). Produced by: `landing:oracle_cust_mirror`.

| column | type | partition |
|---|---|---|
| ar_id | string | |
| close_dt | string | |
| closed_ind | string | |
| product_cd | string | |
| business_segment_cd | string | |
| open_dt | string | |
| closed_to_post_type_cd | string | |

### SYNTH_ORA.product_hier

Product hierarchy, small; broadcast joined (Oracle mirror (JDBC)). Storage: ORACLE (ORACLE_MIRROR). Produced by: `landing:oracle_cust_mirror`.

| column | type | partition |
|---|---|---|
| product_cd | string | |
| core_product_class_desc | string | |
| current_product_ind | string | |


## SYNTH_CORE

### SYNTH_CORE.customer_demograph

Customer demographic segment codes. Storage: PARQUET (EXTERNAL). Produced by: `landing:core_banking_mdm`.

| column | type | partition |
|---|---|---|
| cust_seq | string | |
| cust_key | string | |
| segment_ne | string | |
| spending_velocity | double | |

### SYNTH_CORE.segment_codes

Segment code lookup. Storage: PARQUET (EXTERNAL). Produced by: `landing:core_banking_mdm`.

| column | type | partition |
|---|---|---|
| segment_code | string | |
| lifestage | string | |
| affluence | string | |

### SYNTH_CORE.merchant_services

Merchant services relationships by tax id. Storage: PARQUET (EXTERNAL). Produced by: `landing:core_banking_mdm`.

| column | type | partition |
|---|---|---|
| tax_id | string | |
| date_open | string | |
| last_deposit_date | string | |
| current_ind | string | |

### SYNTH_CORE.customer_monthly_snapshot

Monthly customer snapshot stored in Kudu (impala::synth_core.customer_monthly_snapshot). Storage: KUDU (EXTERNAL). Produced by: `landing:kudu_snapshot`.

| column | type | partition |
|---|---|---|
| business_dt | string | |
| priority_bnk_ind | string | |
| wlth_mgmt_ind | string | |
| pcs_pwm_cust_ind | string | |
| vcc_active_ind | string | |
| quality_checking_ind | string | |
| private_wlth_mgmt_ind | string | |
| managed_cust_ind | string | |
| rrr_elig_ind | string | |
| rrr_activated_ind | string | |
| email_contactability_ind | string | |
| phone_contactability_ind | string | |
| mail_contactability_ind | string | |
| footprint_ind | string | |
| vcc_pix_ind | string | |
| cc_pix_ind | string | |
| mob_active_ind | string | |
| olb_active_ind | string | |
| bill_pay_active_ind | string | |
| pfm_active_ind | string | |
| direct_deposit_ind | string | |
| od_protection_ind | string | |
| estmt_ind | string | |
| insurance_ind | string | |
| single_svc_ind | string | |
| sd_acct_ind | string | |
| psycle_ne_ind | string | |
| priority_banking_bus_ind | string | |
| rdc_active_ind | string | |
| lockit_active_ind | string | |
| cust_type | string | |
| lifestyle_segment | string | |
| value_segment | string | |
| income | double | |
| orig_cust_key | string | |
| orig_cust_seq | string | |
| cust_tiebreaker | string | |

### SYNTH_CORE.account_fact_profit

Monthly account profitability fact. VERY LARGE: ~31 billion rows (one row per account per month since 2012). Storage: PARQUET (EXTERNAL). Produced by: `landing:profitability_engine`.

| column | type | partition |
|---|---|---|
| ar_id | string | |
| business_date | string | |
| revenue_amount | decimal(18,2) | |
| deposit_fee_amount | decimal(18,2) | |
| loan_fee_amount | decimal(18,2) | |
| card_fee_amount | decimal(18,2) | |
| service_charge_amount | decimal(18,2) | |
| overdraft_fee_amount | decimal(18,2) | |
| nsf_fee_amount | decimal(18,2) | |
| wire_fee_amount | decimal(18,2) | |
| atm_fee_amount | decimal(18,2) | |
| interchange_amount | decimal(18,2) | |
| net_interest_income_amount | decimal(18,2) | |
| interest_income_amount | decimal(18,2) | |
| interest_expense_amount | decimal(18,2) | |
| ftp_credit_amount | decimal(18,2) | |
| ftp_charge_amount | decimal(18,2) | |
| provision_amount | decimal(18,2) | |
| charge_off_amount | decimal(18,2) | |
| recovery_amount | decimal(18,2) | |
| direct_expense_amount | decimal(18,2) | |
| indirect_expense_amount | decimal(18,2) | |
| allocated_overhead_amount | decimal(18,2) | |
| capital_charge_amount | decimal(18,2) | |
| tax_amount | decimal(18,2) | |
| other_income_amount | decimal(18,2) | |
| other_expense_amount | decimal(18,2) | |
| fee_waiver_amount | decimal(18,2) | |
| rebate_amount | decimal(18,2) | |
| gross_profit_amount | decimal(18,2) | |
| net_profit_amount | decimal(18,2) | |


## SYNTH_MDM

### SYNTH_MDM.account_fact_profit

Oracle source of the profitability fact (read over JDBC). Storage: ORACLE (ORACLE_SOURCE). Produced by: `landing:oracle_mdm`.

| column | type | partition |
|---|---|---|
| ar_id | string | |
| business_date | date | |
| revenue_amount | decimal(18,2) | |
| deposit_fee_amount | decimal(18,2) | |
| loan_fee_amount | decimal(18,2) | |
| card_fee_amount | decimal(18,2) | |
| service_charge_amount | decimal(18,2) | |
| overdraft_fee_amount | decimal(18,2) | |
| nsf_fee_amount | decimal(18,2) | |
| wire_fee_amount | decimal(18,2) | |
| atm_fee_amount | decimal(18,2) | |
| interchange_amount | decimal(18,2) | |
| net_interest_income_amount | decimal(18,2) | |
| interest_income_amount | decimal(18,2) | |
| interest_expense_amount | decimal(18,2) | |
| ftp_credit_amount | decimal(18,2) | |
| ftp_charge_amount | decimal(18,2) | |
| provision_amount | decimal(18,2) | |
| charge_off_amount | decimal(18,2) | |
| recovery_amount | decimal(18,2) | |
| direct_expense_amount | decimal(18,2) | |
| indirect_expense_amount | decimal(18,2) | |
| allocated_overhead_amount | decimal(18,2) | |
| capital_charge_amount | decimal(18,2) | |
| tax_amount | decimal(18,2) | |
| other_income_amount | decimal(18,2) | |
| other_expense_amount | decimal(18,2) | |
| fee_waiver_amount | decimal(18,2) | |
| rebate_amount | decimal(18,2) | |
| gross_profit_amount | decimal(18,2) | |
| net_profit_amount | decimal(18,2) | |


## SYNTH_RAW_REF

### SYNTH_RAW_REF.ref_retail_cust_h

Mainframe retail customer reference snapshot. Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_ref`.

| column | type | partition |
|---|---|---|
| rr_tax_id | string | |
| rr_cust_no | string | |
| unq_id_in_src_sys | string | |
| rr_city | string | |
| rr_alpha | string | |
| rr_accum | string | |
| rr_tiebrkr | string | |
| ods_business_dt | string | yes |

### SYNTH_RAW_REF.ref_nonretail_cust_h

Mainframe non-retail customer reference snapshot. Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_ref`.

| column | type | partition |
|---|---|---|
| rn_tax_id | string | |
| rn_cust_no | string | |
| unq_id_in_src_sys | string | |
| rn_city | string | |
| rn_alpha | string | |
| rn_accum | string | |
| rn_tiebrkr | string | |
| ods_business_dt | string | yes |

### SYNTH_RAW_REF.ref_acct_bridge_h

Mainframe customer-account bridge snapshot. Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_ref`.

| column | type | partition |
|---|---|---|
| unq_id_in_src_sys | string | |
| rb_prodcode | string | |
| rb_acct | string | |
| rb_prim_flag | string | |
| rb_rel_nbr | string | |
| rb_alpha | string | |
| rb_accum | string | |
| rb_tiebrkr | string | |
| ods_business_dt | string | yes |

### SYNTH_RAW_REF.ref_acct_h

Mainframe account reference snapshot (ar_unq_id_in_src_sys encrypted). Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_ref`.

| column | type | partition |
|---|---|---|
| ra_acct | string | |
| ra_prodcode | string | |
| ar_unq_id_in_src_sys | string | |
| ra_dt_closed | string | |
| ra_type | string | |
| ods_business_dt | string | yes |


## SYNTH_RAW_DEP

### SYNTH_RAW_DEP.dp_master_h

Demand deposit master; month columns are by CALENDAR month. Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_deposits`.

| column | type | partition |
|---|---|---|
| unq_id_in_src_sys | string | |
| dpm_mtype | string | |
| dpm_account | string | |
| dpm_balcur | decimal(18,2) | |
| dpm_nsfitems | decimal(18,2) | |
| dpm_nsfretck | decimal(18,2) | |
| dpm_odcount | decimal(18,2) | |
| dpm_balavg_1 | decimal(18,2) | |
| dpm_ody_1 | decimal(18,2) | |
| dpm_nsfretcky_1 | decimal(18,2) | |
| dpm_nsfy_1 | decimal(18,2) | |
| dpm_balavg_2 | decimal(18,2) | |
| dpm_ody_2 | decimal(18,2) | |
| dpm_nsfretcky_2 | decimal(18,2) | |
| dpm_nsfy_2 | decimal(18,2) | |
| dpm_balavg_3 | decimal(18,2) | |
| dpm_ody_3 | decimal(18,2) | |
| dpm_nsfretcky_3 | decimal(18,2) | |
| dpm_nsfy_3 | decimal(18,2) | |
| dpm_balavg_4 | decimal(18,2) | |
| dpm_ody_4 | decimal(18,2) | |
| dpm_nsfretcky_4 | decimal(18,2) | |
| dpm_nsfy_4 | decimal(18,2) | |
| dpm_balavg_5 | decimal(18,2) | |
| dpm_ody_5 | decimal(18,2) | |
| dpm_nsfretcky_5 | decimal(18,2) | |
| dpm_nsfy_5 | decimal(18,2) | |
| dpm_balavg_6 | decimal(18,2) | |
| dpm_ody_6 | decimal(18,2) | |
| dpm_nsfretcky_6 | decimal(18,2) | |
| dpm_nsfy_6 | decimal(18,2) | |
| dpm_balavg_7 | decimal(18,2) | |
| dpm_ody_7 | decimal(18,2) | |
| dpm_nsfretcky_7 | decimal(18,2) | |
| dpm_nsfy_7 | decimal(18,2) | |
| dpm_balavg_8 | decimal(18,2) | |
| dpm_ody_8 | decimal(18,2) | |
| dpm_nsfretcky_8 | decimal(18,2) | |
| dpm_nsfy_8 | decimal(18,2) | |
| dpm_balavg_9 | decimal(18,2) | |
| dpm_ody_9 | decimal(18,2) | |
| dpm_nsfretcky_9 | decimal(18,2) | |
| dpm_nsfy_9 | decimal(18,2) | |
| dpm_balavg_10 | decimal(18,2) | |
| dpm_ody_10 | decimal(18,2) | |
| dpm_nsfretcky_10 | decimal(18,2) | |
| dpm_nsfy_10 | decimal(18,2) | |
| dpm_balavg_11 | decimal(18,2) | |
| dpm_ody_11 | decimal(18,2) | |
| dpm_nsfretcky_11 | decimal(18,2) | |
| dpm_nsfy_11 | decimal(18,2) | |
| dpm_balavg_12 | decimal(18,2) | |
| dpm_ody_12 | decimal(18,2) | |
| dpm_nsfretcky_12 | decimal(18,2) | |
| dpm_nsfy_12 | decimal(18,2) | |
| ods_business_dt | string | yes |

### SYNTH_RAW_DEP.sv_master_h

Savings master (same mainframe layout as demand); month columns are by CALENDAR month. Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_deposits`.

| column | type | partition |
|---|---|---|
| unq_id_in_src_sys | string | |
| dpm_mtype | string | |
| dpm_account | string | |
| dpm_balcur | decimal(18,2) | |
| dpm_nsfitems | decimal(18,2) | |
| dpm_nsfretck | decimal(18,2) | |
| dpm_odcount | decimal(18,2) | |
| dpm_balavg_1 | decimal(18,2) | |
| dpm_ody_1 | decimal(18,2) | |
| dpm_nsfretcky_1 | decimal(18,2) | |
| dpm_nsfy_1 | decimal(18,2) | |
| dpm_balavg_2 | decimal(18,2) | |
| dpm_ody_2 | decimal(18,2) | |
| dpm_nsfretcky_2 | decimal(18,2) | |
| dpm_nsfy_2 | decimal(18,2) | |
| dpm_balavg_3 | decimal(18,2) | |
| dpm_ody_3 | decimal(18,2) | |
| dpm_nsfretcky_3 | decimal(18,2) | |
| dpm_nsfy_3 | decimal(18,2) | |
| dpm_balavg_4 | decimal(18,2) | |
| dpm_ody_4 | decimal(18,2) | |
| dpm_nsfretcky_4 | decimal(18,2) | |
| dpm_nsfy_4 | decimal(18,2) | |
| dpm_balavg_5 | decimal(18,2) | |
| dpm_ody_5 | decimal(18,2) | |
| dpm_nsfretcky_5 | decimal(18,2) | |
| dpm_nsfy_5 | decimal(18,2) | |
| dpm_balavg_6 | decimal(18,2) | |
| dpm_ody_6 | decimal(18,2) | |
| dpm_nsfretcky_6 | decimal(18,2) | |
| dpm_nsfy_6 | decimal(18,2) | |
| dpm_balavg_7 | decimal(18,2) | |
| dpm_ody_7 | decimal(18,2) | |
| dpm_nsfretcky_7 | decimal(18,2) | |
| dpm_nsfy_7 | decimal(18,2) | |
| dpm_balavg_8 | decimal(18,2) | |
| dpm_ody_8 | decimal(18,2) | |
| dpm_nsfretcky_8 | decimal(18,2) | |
| dpm_nsfy_8 | decimal(18,2) | |
| dpm_balavg_9 | decimal(18,2) | |
| dpm_ody_9 | decimal(18,2) | |
| dpm_nsfretcky_9 | decimal(18,2) | |
| dpm_nsfy_9 | decimal(18,2) | |
| dpm_balavg_10 | decimal(18,2) | |
| dpm_ody_10 | decimal(18,2) | |
| dpm_nsfretcky_10 | decimal(18,2) | |
| dpm_nsfy_10 | decimal(18,2) | |
| dpm_balavg_11 | decimal(18,2) | |
| dpm_ody_11 | decimal(18,2) | |
| dpm_nsfretcky_11 | decimal(18,2) | |
| dpm_nsfy_11 | decimal(18,2) | |
| dpm_balavg_12 | decimal(18,2) | |
| dpm_ody_12 | decimal(18,2) | |
| dpm_nsfretcky_12 | decimal(18,2) | |
| dpm_nsfy_12 | decimal(18,2) | |
| ods_business_dt | string | yes |


## SYNTH_RAW_TM

### SYNTH_RAW_TM.td_master_h

Time deposit master; month columns are by CALENDAR month. Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_deposits`.

| column | type | partition |
|---|---|---|
| unq_id_in_src_sys | string | |
| tdm_mtype | string | |
| tdm_account | string | |
| tdm_balcur | decimal(18,2) | |
| tdm_nsfitems | decimal(18,2) | |
| tdm_nsfretck | decimal(18,2) | |
| tdm_odcount | decimal(18,2) | |
| tdm_balavg_1 | decimal(18,2) | |
| tdm_ody_1 | decimal(18,2) | |
| tdm_nsfretcky_1 | decimal(18,2) | |
| tdm_nsfy_1 | decimal(18,2) | |
| tdm_balavg_2 | decimal(18,2) | |
| tdm_ody_2 | decimal(18,2) | |
| tdm_nsfretcky_2 | decimal(18,2) | |
| tdm_nsfy_2 | decimal(18,2) | |
| tdm_balavg_3 | decimal(18,2) | |
| tdm_ody_3 | decimal(18,2) | |
| tdm_nsfretcky_3 | decimal(18,2) | |
| tdm_nsfy_3 | decimal(18,2) | |
| tdm_balavg_4 | decimal(18,2) | |
| tdm_ody_4 | decimal(18,2) | |
| tdm_nsfretcky_4 | decimal(18,2) | |
| tdm_nsfy_4 | decimal(18,2) | |
| tdm_balavg_5 | decimal(18,2) | |
| tdm_ody_5 | decimal(18,2) | |
| tdm_nsfretcky_5 | decimal(18,2) | |
| tdm_nsfy_5 | decimal(18,2) | |
| tdm_balavg_6 | decimal(18,2) | |
| tdm_ody_6 | decimal(18,2) | |
| tdm_nsfretcky_6 | decimal(18,2) | |
| tdm_nsfy_6 | decimal(18,2) | |
| tdm_balavg_7 | decimal(18,2) | |
| tdm_ody_7 | decimal(18,2) | |
| tdm_nsfretcky_7 | decimal(18,2) | |
| tdm_nsfy_7 | decimal(18,2) | |
| tdm_balavg_8 | decimal(18,2) | |
| tdm_ody_8 | decimal(18,2) | |
| tdm_nsfretcky_8 | decimal(18,2) | |
| tdm_nsfy_8 | decimal(18,2) | |
| tdm_balavg_9 | decimal(18,2) | |
| tdm_ody_9 | decimal(18,2) | |
| tdm_nsfretcky_9 | decimal(18,2) | |
| tdm_nsfy_9 | decimal(18,2) | |
| tdm_balavg_10 | decimal(18,2) | |
| tdm_ody_10 | decimal(18,2) | |
| tdm_nsfretcky_10 | decimal(18,2) | |
| tdm_nsfy_10 | decimal(18,2) | |
| tdm_balavg_11 | decimal(18,2) | |
| tdm_ody_11 | decimal(18,2) | |
| tdm_nsfretcky_11 | decimal(18,2) | |
| tdm_nsfy_11 | decimal(18,2) | |
| tdm_balavg_12 | decimal(18,2) | |
| tdm_ody_12 | decimal(18,2) | |
| tdm_nsfretcky_12 | decimal(18,2) | |
| tdm_nsfy_12 | decimal(18,2) | |
| ods_business_dt | string | yes |


## SYNTH_RAW_LN

### SYNTH_RAW_LN.loan_master_h

Installment loan master (unq_id_in_src_sys encrypted). Storage: ORC (EXTERNAL). Produced by: `landing:mainframe_loans`.

| column | type | partition |
|---|---|---|
| unq_id_in_src_sys | string | |
| cur_ln_bal_ixr | decimal(18,2) | |
| out_prn_bal_1_ixr | decimal(18,2) | |
| out_prn_bal_2_ixr | decimal(18,2) | |
| out_prn_bal_3_ixr | decimal(18,2) | |
| out_prn_bal_4_ixr | decimal(18,2) | |
| out_prn_bal_5_ixr | decimal(18,2) | |
| out_prn_bal_6_ixr | decimal(18,2) | |
| out_prn_bal_7_ixr | decimal(18,2) | |
| out_prn_bal_8_ixr | decimal(18,2) | |
| out_prn_bal_9_ixr | decimal(18,2) | |
| out_prn_bal_10_ixr | decimal(18,2) | |
| out_prn_bal_11_ixr | decimal(18,2) | |
| out_prn_bal_12_ixr | decimal(18,2) | |
| ods_business_dt | string | yes |


## SYNTH_RAW_DIG

### SYNTH_RAW_DIG.digital_daily_h

Daily digital banking activity per relationship (tin+tb). Storage: ORC (EXTERNAL). Produced by: `landing:digital_banking`.

| column | type | partition |
|---|---|---|
| dig_relt_tin | string | |
| dig_relt_tb | string | |
| dig_mth_cnt_logins_olb | int | |
| dig_mth_cnt_logins_mob | int | |
| dig_mth_cnt_pymts_olb | int | |
| dig_mth_cnt_pymts_mob | int | |
| dig_mth_cnt_tfrs_olb | int | |
| dig_mth_cnt_tfrs_mob | int | |
| dig_mth_cnt_zashpay_tfrs | int | |
| dig_mth_cnt_wu_tfrs | int | |
| dig_mth_cnt_wu_pymts | int | |
| dig_mth_amt_pymts_olb | decimal(18,2) | |
| dig_mth_amt_pymts_mob | decimal(18,2) | |
| dig_mth_amt_tfrs_olb | decimal(18,2) | |
| dig_mth_amt_tfrs_mob | decimal(18,2) | |
| dig_mth_amt_zashpay_tfrs | decimal(18,2) | |
| dig_mth_amt_wu_tfrs | decimal(18,2) | |
| dig_mth_amt_wu_pymts | decimal(18,2) | |
| dig_mth30_cnt_logins_olb | int | |
| dig_mth30_cnt_logins_mob | int | |
| dig_mth30_cnt_pymts_olb | int | |
| dig_mth30_cnt_pymts_mob | int | |
| dig_mth30_cnt_tfrs_olb | int | |
| dig_mth30_cnt_tfrs_mob | int | |
| dig_mth30_cnt_zashpay_tfrs | int | |
| dig_mth30_cnt_wu_tfrs | int | |
| dig_mth30_cnt_wu_pymts | int | |
| dig_mth30_amt_pymts_olb | decimal(18,2) | |
| dig_mth30_amt_pymts_mob | decimal(18,2) | |
| dig_mth30_amt_tfrs_olb | decimal(18,2) | |
| dig_mth30_amt_tfrs_mob | decimal(18,2) | |
| dig_mth30_amt_zashpay_tfrs | decimal(18,2) | |
| dig_mth30_amt_wu_tfrs | decimal(18,2) | |
| dig_mth30_amt_wu_pymts | decimal(18,2) | |
| dig_lst_dt_login_olb | timestamp | |
| dig_lst_dt_login_mob | timestamp | |
| dig_lst_dt_pymt_olb | timestamp | |
| dig_lst_dt_pymt_mob | timestamp | |
| dig_lst_dt_trfr_olb | timestamp | |
| dig_lst_dt_trfr_mob | timestamp | |
| dig_lst_dt_pfm | timestamp | |
| ods_business_dt | string | yes |


## SYNTH_RAW_CC

### SYNTH_RAW_CC.call_master_h

Contact-center call header. Storage: ORC (EXTERNAL). Produced by: `landing:contact_center`.

| column | type | partition |
|---|---|---|
| id | bigint | |
| cust_key | string | |
| updatedon | string | |
| ods_business_dt | string | yes |

### SYNTH_RAW_CC.call_reason_h

Contact-center call reasons. Storage: ORC (EXTERNAL). Produced by: `landing:contact_center`.

| column | type | partition |
|---|---|---|
| callmasterid | bigint | |
| callcategory | string | |
| callreason | string | |
| updatedon | string | |
| ods_business_dt | string | yes |


## SYNTH_FEAT

### SYNTH_FEAT.call_reason_lookup

Call reason lookup. Storage: PARQUET (EXTERNAL). Produced by: `landing:contact_center`.

| column | type | partition |
|---|---|---|
| description | string | |
| id | bigint | |

### SYNTH_FEAT.deposit_txn

Deposit transactions. VERY LARGE: ~48 billion rows (~1 TB compressed), partitioned by txn_month. Storage: PARQUET (EXTERNAL). Produced by: `landing:deposit_transactions`.

| column | type | partition |
|---|---|---|
| unq_id_in_src_sys | string | |
| ods_trdatetime | timestamp | |
| ods_tramt | decimal(18,2) | |
| ods_trcnt | int | |
| card_purchase_debit | decimal(18,2) | |
| pin_purchase_debit | decimal(18,2) | |
| card_credit | decimal(18,2) | |
| card_purchase_debit_count | int | |
| pin_purchase_debit_count | int | |
| card_credit_count | int | |
| ach_credit | decimal(18,2) | |
| ach_debit | decimal(18,2) | |
| ach_credit_count | int | |
| ach_debit_count | int | |
| teller_credit | decimal(18,2) | |
| teller_debit | decimal(18,2) | |
| teller_credit_count | int | |
| teller_debit_count | int | |
| zelle_credit | decimal(18,2) | |
| zelle_debit | decimal(18,2) | |
| zelle_credit_count | int | |
| zelle_debit_count | int | |
| atm_credit | decimal(18,2) | |
| atm_debit | decimal(18,2) | |
| atm_credit_count | int | |
| atm_debit_count | int | |
| ach_trfr_credit | decimal(18,2) | |
| ach_trfr_debit | decimal(18,2) | |
| ach_trfr_credit_count | int | |
| ach_trfr_debit_count | int | |
| inte_trfr_credit | decimal(18,2) | |
| inte_trfr_debit | decimal(18,2) | |
| inte_trfr_credit_count | int | |
| inte_trfr_debit_count | int | |
| wire_credit | decimal(18,2) | |
| wire_debit | decimal(18,2) | |
| wire_credit_count | int | |
| wire_debit_count | int | |
| elec_credit | decimal(18,2) | |
| elec_debit | decimal(18,2) | |
| elec_credit_count | int | |
| elec_debit_count | int | |
| txn_month | string | yes |

### SYNTH_FEAT.account_revenue

Hive copy of SYNTH_MDM.account_fact_profit for the requested dates. Storage: PARQUET (EXTERNAL). Produced by: `retention_model.preprocess`.

| column | type | partition |
|---|---|---|
| ar_id | string | |
| revenue_amount | decimal(18,2) | |
| deposit_fee_amount | decimal(18,2) | |
| loan_fee_amount | decimal(18,2) | |
| card_fee_amount | decimal(18,2) | |
| service_charge_amount | decimal(18,2) | |
| overdraft_fee_amount | decimal(18,2) | |
| nsf_fee_amount | decimal(18,2) | |
| wire_fee_amount | decimal(18,2) | |
| atm_fee_amount | decimal(18,2) | |
| interchange_amount | decimal(18,2) | |
| net_interest_income_amount | decimal(18,2) | |
| interest_income_amount | decimal(18,2) | |
| interest_expense_amount | decimal(18,2) | |
| ftp_credit_amount | decimal(18,2) | |
| ftp_charge_amount | decimal(18,2) | |
| provision_amount | decimal(18,2) | |
| charge_off_amount | decimal(18,2) | |
| recovery_amount | decimal(18,2) | |
| direct_expense_amount | decimal(18,2) | |
| indirect_expense_amount | decimal(18,2) | |
| allocated_overhead_amount | decimal(18,2) | |
| capital_charge_amount | decimal(18,2) | |
| tax_amount | decimal(18,2) | |
| other_income_amount | decimal(18,2) | |
| other_expense_amount | decimal(18,2) | |
| fee_waiver_amount | decimal(18,2) | |
| rebate_amount | decimal(18,2) | |
| gross_profit_amount | decimal(18,2) | |
| net_profit_amount | decimal(18,2) | |
| business_date | string | yes |


## SYNTH_MART

### SYNTH_MART.cust_retention_scoring

FINAL TABLE: monthly customer retention (attrition) scores with model inputs. Storage: PARQUET (EXTERNAL). Produced by: `retention_model.model_scoring_rfc_shap`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| rawprediction | string | |
| probability | string | |
| prediction | double | |
| prob0 | double | |
| prob1 | double | |
| single_svc_ind | string | |
| mob_active_ind | string | |
| olb_active_ind | string | |
| bill_pay_active_ind | string | |
| priority_banking_bus_ind | string | |
| dd_dpm_balcur | double | |
| rev_1 | double | |
| rev_2 | double | |
| rev_3 | double | |
| rev_4 | double | |
| rev_5 | double | |
| rev_6 | double | |
| ods_tramt0 | double | |
| ods_tramt1 | double | |
| ods_tramt2 | double | |
| ods_tramt3 | double | |
| ods_tramt4 | double | |
| ods_tramt5 | double | |
| dd_ls_dpm_balavg_q3_avg | double | |
| dd_ls_dpm_balavg_q2_avg | double | |
| dd_ls_dpm_balavg_q1_avg | double | |
| dd_ls_dpm_balavg_q0_avg | double | |
| ods_trcntc0_avg | double | |
| ods_trcntc1_avg | double | |
| ods_trcntc0_c1_perc | double | |
| no_of_products_c0_avg | double | |
| no_of_products_c1_avg | double | |
| rev_c0_avg | double | |
| rev_c1_avg | double | |
| rev_c0_c1_diff | double | |
| risk_flag | string | |
| business_date | string | yes |

### SYNTH_MART.cust_retention_score_shap

Top-3 SHAP reason codes per scored customer. Storage: PARQUET (EXTERNAL). Produced by: `retention_model.model_scoring_rfc_shap`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| prediction | double | |
| probability | double | |
| risk_flag | string | |
| reason1 | string | |
| reason2 | string | |
| reason3 | string | |
| friendly_reason | string | |
| business_date | string | yes |


## SYNTH_SANDBOX

### SYNTH_SANDBOX.cust_retention_scoring

FINAL TABLE: monthly customer retention (attrition) scores with model inputs. Storage: PARQUET (EXTERNAL). Produced by: `retention_model.model_scoring_rfc_shap`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| rawprediction | string | |
| probability | string | |
| prediction | double | |
| prob0 | double | |
| prob1 | double | |
| single_svc_ind | string | |
| mob_active_ind | string | |
| olb_active_ind | string | |
| bill_pay_active_ind | string | |
| priority_banking_bus_ind | string | |
| dd_dpm_balcur | double | |
| rev_1 | double | |
| rev_2 | double | |
| rev_3 | double | |
| rev_4 | double | |
| rev_5 | double | |
| rev_6 | double | |
| ods_tramt0 | double | |
| ods_tramt1 | double | |
| ods_tramt2 | double | |
| ods_tramt3 | double | |
| ods_tramt4 | double | |
| ods_tramt5 | double | |
| dd_ls_dpm_balavg_q3_avg | double | |
| dd_ls_dpm_balavg_q2_avg | double | |
| dd_ls_dpm_balavg_q1_avg | double | |
| dd_ls_dpm_balavg_q0_avg | double | |
| ods_trcntc0_avg | double | |
| ods_trcntc1_avg | double | |
| ods_trcntc0_c1_perc | double | |
| no_of_products_c0_avg | double | |
| no_of_products_c1_avg | double | |
| rev_c0_avg | double | |
| rev_c1_avg | double | |
| rev_c0_c1_diff | double | |
| risk_flag | string | |
| business_date | string | yes |

### SYNTH_SANDBOX.cust_retention_score_shap

Top-3 SHAP reason codes per scored customer. Storage: PARQUET (EXTERNAL). Produced by: `retention_model.model_scoring_rfc_shap`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| prediction | double | |
| probability | double | |
| risk_flag | string | |
| reason1 | string | |
| reason2 | string | |
| reason3 | string | |
| friendly_reason | string | |
| business_date | string | yes |


## SYNTH_MART

### SYNTH_MART.cust_retention_score

Daily copy of the latest cust_retention_scoring partition. Storage: PARQUET (EXTERNAL). Produced by: `retention_model.createtables`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| rawprediction | string | |
| probability | string | |
| prediction | double | |
| prob0 | double | |
| prob1 | double | |
| single_svc_ind | string | |
| mob_active_ind | string | |
| olb_active_ind | string | |
| bill_pay_active_ind | string | |
| priority_banking_bus_ind | string | |
| dd_dpm_balcur | double | |
| rev_1 | double | |
| rev_2 | double | |
| rev_3 | double | |
| rev_4 | double | |
| rev_5 | double | |
| rev_6 | double | |
| ods_tramt0 | double | |
| ods_tramt1 | double | |
| ods_tramt2 | double | |
| ods_tramt3 | double | |
| ods_tramt4 | double | |
| ods_tramt5 | double | |
| dd_ls_dpm_balavg_q3_avg | double | |
| dd_ls_dpm_balavg_q2_avg | double | |
| dd_ls_dpm_balavg_q1_avg | double | |
| dd_ls_dpm_balavg_q0_avg | double | |
| ods_trcntc0_avg | double | |
| ods_trcntc1_avg | double | |
| ods_trcntc0_c1_perc | double | |
| no_of_products_c0_avg | double | |
| no_of_products_c1_avg | double | |
| rev_c0_avg | double | |
| rev_c1_avg | double | |
| rev_c0_c1_diff | double | |
| risk_flag | string | |
| business_date | string | yes |

### SYNTH_MART.cust_retention_traindata

Retention model training reference (train.parquet registered as a table). Storage: PARQUET (EXTERNAL). Produced by: `retention_model.loadtraindata2table`.

| column | type | partition |
|---|---|---|
| cust_key | string | |
| cust_type | string | |
| period | string | |
| addresschange1 | double | |
| addresschange2 | double | |
| addresschange3 | double | |
| addresschange4 | double | |
| addresschange5 | double | |
| addresschange6 | double | |
| callcount | double | |
| callcategory | string | |
| callreason | string | |
| dd_dpm_balcur | double | |
| dd_dpm_nsfitems | double | |
| dd_dpm_nsfretck | double | |
| dd_dpm_odcount | double | |
| dd_ls_dpm_balavg_1 | double | |
| dd_ls_dpm_balavg_2 | double | |
| dd_ls_dpm_balavg_3 | double | |
| dd_ls_dpm_balavg_4 | double | |
| dd_ls_dpm_balavg_5 | double | |
| dd_ls_dpm_balavg_6 | double | |
| dd_ls_dpm_balavg_7 | double | |
| dd_ls_dpm_balavg_8 | double | |
| dd_ls_dpm_balavg_9 | double | |
| dd_ls_dpm_balavg_10 | double | |
| dd_ls_dpm_balavg_11 | double | |
| dd_ls_dpm_balavg_12 | double | |
| dd_ls_dpm_ody_1 | double | |
| dd_ls_dpm_ody_2 | double | |
| dd_ls_dpm_ody_3 | double | |
| dd_ls_dpm_ody_4 | double | |
| dd_ls_dpm_ody_5 | double | |
| dd_ls_dpm_ody_6 | double | |
| dd_ls_dpm_ody_7 | double | |
| dd_ls_dpm_ody_8 | double | |
| dd_ls_dpm_ody_9 | double | |
| dd_ls_dpm_ody_10 | double | |
| dd_ls_dpm_ody_11 | double | |
| dd_ls_dpm_ody_12 | double | |
| dd_ls_dpm_nsfretcky_1 | double | |
| dd_ls_dpm_nsfretcky_2 | double | |
| dd_ls_dpm_nsfretcky_3 | double | |
| dd_ls_dpm_nsfretcky_4 | double | |
| dd_ls_dpm_nsfretcky_5 | double | |
| dd_ls_dpm_nsfretcky_6 | double | |
| dd_ls_dpm_nsfretcky_7 | double | |
| dd_ls_dpm_nsfretcky_8 | double | |
| dd_ls_dpm_nsfretcky_9 | double | |
| dd_ls_dpm_nsfretcky_10 | double | |
| dd_ls_dpm_nsfretcky_11 | double | |
| dd_ls_dpm_nsfretcky_12 | double | |
| dd_ls_dpm_nsfy_1 | double | |
| dd_ls_dpm_nsfy_2 | double | |
| dd_ls_dpm_nsfy_3 | double | |
| dd_ls_dpm_nsfy_4 | double | |
| dd_ls_dpm_nsfy_5 | double | |
| dd_ls_dpm_nsfy_6 | double | |
| dd_ls_dpm_nsfy_7 | double | |
| dd_ls_dpm_nsfy_8 | double | |
| dd_ls_dpm_nsfy_9 | double | |
| dd_ls_dpm_nsfy_10 | double | |
| dd_ls_dpm_nsfy_11 | double | |
| dd_ls_dpm_nsfy_12 | double | |
| td_dpm_balcur | double | |
| td_dpm_nsfitems | double | |
| td_dpm_nsfretck | double | |
| td_dpm_odcount | double | |
| td_ls_dpm_balavg_1 | double | |
| td_ls_dpm_balavg_2 | double | |
| td_ls_dpm_balavg_3 | double | |
| td_ls_dpm_balavg_4 | double | |
| td_ls_dpm_balavg_5 | double | |
| td_ls_dpm_balavg_6 | double | |
| td_ls_dpm_balavg_7 | double | |
| td_ls_dpm_balavg_8 | double | |
| td_ls_dpm_balavg_9 | double | |
| td_ls_dpm_balavg_10 | double | |
| td_ls_dpm_balavg_11 | double | |
| td_ls_dpm_balavg_12 | double | |
| td_ls_dpm_ody_1 | double | |
| td_ls_dpm_ody_2 | double | |
| td_ls_dpm_ody_3 | double | |
| td_ls_dpm_ody_4 | double | |
| td_ls_dpm_ody_5 | double | |
| td_ls_dpm_ody_6 | double | |
| td_ls_dpm_ody_7 | double | |
| td_ls_dpm_ody_8 | double | |
| td_ls_dpm_ody_9 | double | |
| td_ls_dpm_ody_10 | double | |
| td_ls_dpm_ody_11 | double | |
| td_ls_dpm_ody_12 | double | |
| td_ls_dpm_nsfretcky_1 | double | |
| td_ls_dpm_nsfretcky_2 | double | |
| td_ls_dpm_nsfretcky_3 | double | |
| td_ls_dpm_nsfretcky_4 | double | |
| td_ls_dpm_nsfretcky_5 | double | |
| td_ls_dpm_nsfretcky_6 | double | |
| td_ls_dpm_nsfretcky_7 | double | |
| td_ls_dpm_nsfretcky_8 | double | |
| td_ls_dpm_nsfretcky_9 | double | |
| td_ls_dpm_nsfretcky_10 | double | |
| td_ls_dpm_nsfretcky_11 | double | |
| td_ls_dpm_nsfretcky_12 | double | |
| td_ls_dpm_nsfy_1 | double | |
| td_ls_dpm_nsfy_2 | double | |
| td_ls_dpm_nsfy_3 | double | |
| td_ls_dpm_nsfy_4 | double | |
| td_ls_dpm_nsfy_5 | double | |
| td_ls_dpm_nsfy_6 | double | |
| td_ls_dpm_nsfy_7 | double | |
| td_ls_dpm_nsfy_8 | double | |
| td_ls_dpm_nsfy_9 | double | |
| td_ls_dpm_nsfy_10 | double | |
| td_ls_dpm_nsfy_11 | double | |
| td_ls_dpm_nsfy_12 | double | |
| ti_dpm_balcur | double | |
| ti_dpm_nsfitems | double | |
| ti_dpm_nsfretck | double | |
| ti_dpm_odcount | double | |
| ti_ls_dpm_balavg_1 | double | |
| ti_ls_dpm_balavg_2 | double | |
| ti_ls_dpm_balavg_3 | double | |
| ti_ls_dpm_balavg_4 | double | |
| ti_ls_dpm_balavg_5 | double | |
| ti_ls_dpm_balavg_6 | double | |
| ti_ls_dpm_balavg_7 | double | |
| ti_ls_dpm_balavg_8 | double | |
| ti_ls_dpm_balavg_9 | double | |
| ti_ls_dpm_balavg_10 | double | |
| ti_ls_dpm_balavg_11 | double | |
| ti_ls_dpm_balavg_12 | double | |
| ti_ls_dpm_ody_1 | double | |
| ti_ls_dpm_ody_2 | double | |
| ti_ls_dpm_ody_3 | double | |
| ti_ls_dpm_ody_4 | double | |
| ti_ls_dpm_ody_5 | double | |
| ti_ls_dpm_ody_6 | double | |
| ti_ls_dpm_ody_7 | double | |
| ti_ls_dpm_ody_8 | double | |
| ti_ls_dpm_ody_9 | double | |
| ti_ls_dpm_ody_10 | double | |
| ti_ls_dpm_ody_11 | double | |
| ti_ls_dpm_ody_12 | double | |
| ti_ls_dpm_nsfretcky_1 | double | |
| ti_ls_dpm_nsfretcky_2 | double | |
| ti_ls_dpm_nsfretcky_3 | double | |
| ti_ls_dpm_nsfretcky_4 | double | |
| ti_ls_dpm_nsfretcky_5 | double | |
| ti_ls_dpm_nsfretcky_6 | double | |
| ti_ls_dpm_nsfretcky_7 | double | |
| ti_ls_dpm_nsfretcky_8 | double | |
| ti_ls_dpm_nsfretcky_9 | double | |
| ti_ls_dpm_nsfretcky_10 | double | |
| ti_ls_dpm_nsfretcky_11 | double | |
| ti_ls_dpm_nsfretcky_12 | double | |
| ti_ls_dpm_nsfy_1 | double | |
| ti_ls_dpm_nsfy_2 | double | |
| ti_ls_dpm_nsfy_3 | double | |
| ti_ls_dpm_nsfy_4 | double | |
| ti_ls_dpm_nsfy_5 | double | |
| ti_ls_dpm_nsfy_6 | double | |
| ti_ls_dpm_nsfy_7 | double | |
| ti_ls_dpm_nsfy_8 | double | |
| ti_ls_dpm_nsfy_9 | double | |
| ti_ls_dpm_nsfy_10 | double | |
| ti_ls_dpm_nsfy_11 | double | |
| ti_ls_dpm_nsfy_12 | double | |
| curr_bal_ln | double | |
| ls_out_prn_bal_1 | double | |
| ls_out_prn_bal_2 | double | |
| ls_out_prn_bal_3 | double | |
| ls_out_prn_bal_4 | double | |
| ls_out_prn_bal_5 | double | |
| ls_out_prn_bal_6 | double | |
| ls_out_prn_bal_7 | double | |
| ls_out_prn_bal_8 | double | |
| ls_out_prn_bal_9 | double | |
| ls_out_prn_bal_10 | double | |
| ls_out_prn_bal_11 | double | |
| ls_out_prn_bal_12 | double | |
| dig_mth_cnt_logins_olb | double | |
| dig_mth_cnt_logins_mob | double | |
| dig_mth_cnt_pymts_olb | double | |
| dig_mth_cnt_pymts_mob | double | |
| dig_mth_cnt_tfrs_olb | double | |
| dig_mth_cnt_tfrs_mob | double | |
| dig_mth_cnt_zashpay_tfrs | double | |
| dig_mth_cnt_wu_tfrs | double | |
| dig_mth_cnt_wu_pymts | double | |
| dig_mth_amt_pymts_olb | double | |
| dig_mth_amt_pymts_mob | double | |
| dig_mth_amt_tfrs_olb | double | |
| dig_mth_amt_tfrs_mob | double | |
| dig_mth_amt_zashpay_tfrs | double | |
| dig_mth_amt_wu_tfrs | double | |
| dig_mth_amt_wu_pymts | double | |
| dig_mth30_cnt_logins_olb | double | |
| dig_mth30_cnt_logins_mob | double | |
| dig_mth30_cnt_pymts_olb | double | |
| dig_mth30_cnt_pymts_mob | double | |
| dig_mth30_cnt_tfrs_olb | double | |
| dig_mth30_cnt_tfrs_mob | double | |
| dig_mth30_cnt_zashpay_tfrs | double | |
| dig_mth30_cnt_wu_tfrs | double | |
| dig_mth30_cnt_wu_pymts | double | |
| dig_mth30_amt_pymts_olb | double | |
| dig_mth30_amt_pymts_mob | double | |
| dig_mth30_amt_tfrs_olb | double | |
| dig_mth30_amt_tfrs_mob | double | |
| dig_mth30_amt_zashpay_tfrs | double | |
| dig_mth30_amt_wu_tfrs | double | |
| dig_mth30_amt_wu_pymts | double | |
| dig_lst_dt_login_olb | double | |
| dig_lst_dt_login_mob | double | |
| dig_lst_dt_pymt_olb | double | |
| dig_lst_dt_pymt_mob | double | |
| dig_lst_dt_trfr_olb | double | |
| dig_lst_dt_trfr_mob | double | |
| dig_lst_dt_pfm | double | |
| ods_tramt0 | double | |
| ods_trcnt0 | double | |
| card_pin_debit0 | double | |
| card_credit0 | double | |
| card_pin_debit_count0 | double | |
| card_credit_count0 | double | |
| ach_credit0 | double | |
| teller_credit0 | double | |
| zelle_credit0 | double | |
| atm_credit0 | double | |
| ach_trfr_credit0 | double | |
| inte_trfr_credit0 | double | |
| wire_credit0 | double | |
| elec_credit0 | double | |
| ach_debit0 | double | |
| teller_debit0 | double | |
| zelle_debit0 | double | |
| atm_debit0 | double | |
| ach_trfr_debit0 | double | |
| inte_trfr_debit0 | double | |
| wire_debit0 | double | |
| elec_debit0 | double | |
| ach_credit_count0 | double | |
| teller_credit_count0 | double | |
| zelle_credit_count0 | double | |
| atm_credit_count0 | double | |
| ach_trfr_credit_count0 | double | |
| inte_trfr_credit_count0 | double | |
| wire_credit_count0 | double | |
| elec_credit_count0 | double | |
| ach_debit_count0 | double | |
| teller_debit_count0 | double | |
| zelle_debit_count0 | double | |
| atm_debit_count0 | double | |
| ach_trfr_debit_count0 | double | |
| inte_trfr_debit_count0 | double | |
| wire_debit_count0 | double | |
| elec_debit_count0 | double | |
| ods_tramt1 | double | |
| ods_trcnt1 | double | |
| card_pin_debit1 | double | |
| card_credit1 | double | |
| card_pin_debit_count1 | double | |
| card_credit_count1 | double | |
| ach_credit1 | double | |
| teller_credit1 | double | |
| zelle_credit1 | double | |
| atm_credit1 | double | |
| ach_trfr_credit1 | double | |
| inte_trfr_credit1 | double | |
| wire_credit1 | double | |
| elec_credit1 | double | |
| ach_debit1 | double | |
| teller_debit1 | double | |
| zelle_debit1 | double | |
| atm_debit1 | double | |
| ach_trfr_debit1 | double | |
| inte_trfr_debit1 | double | |
| wire_debit1 | double | |
| elec_debit1 | double | |
| ach_credit_count1 | double | |
| teller_credit_count1 | double | |
| zelle_credit_count1 | double | |
| atm_credit_count1 | double | |
| ach_trfr_credit_count1 | double | |
| inte_trfr_credit_count1 | double | |
| wire_credit_count1 | double | |
| elec_credit_count1 | double | |
| ach_debit_count1 | double | |
| teller_debit_count1 | double | |
| zelle_debit_count1 | double | |
| atm_debit_count1 | double | |
| ach_trfr_debit_count1 | double | |
| inte_trfr_debit_count1 | double | |
| wire_debit_count1 | double | |
| elec_debit_count1 | double | |
| ods_tramt2 | double | |
| ods_trcnt2 | double | |
| card_pin_debit2 | double | |
| card_credit2 | double | |
| card_pin_debit_count2 | double | |
| card_credit_count2 | double | |
| ach_credit2 | double | |
| teller_credit2 | double | |
| zelle_credit2 | double | |
| atm_credit2 | double | |
| ach_trfr_credit2 | double | |
| inte_trfr_credit2 | double | |
| wire_credit2 | double | |
| elec_credit2 | double | |
| ach_debit2 | double | |
| teller_debit2 | double | |
| zelle_debit2 | double | |
| atm_debit2 | double | |
| ach_trfr_debit2 | double | |
| inte_trfr_debit2 | double | |
| wire_debit2 | double | |
| elec_debit2 | double | |
| ach_credit_count2 | double | |
| teller_credit_count2 | double | |
| zelle_credit_count2 | double | |
| atm_credit_count2 | double | |
| ach_trfr_credit_count2 | double | |
| inte_trfr_credit_count2 | double | |
| wire_credit_count2 | double | |
| elec_credit_count2 | double | |
| ach_debit_count2 | double | |
| teller_debit_count2 | double | |
| zelle_debit_count2 | double | |
| atm_debit_count2 | double | |
| ach_trfr_debit_count2 | double | |
| inte_trfr_debit_count2 | double | |
| wire_debit_count2 | double | |
| elec_debit_count2 | double | |
| ods_tramt3 | double | |
| ods_trcnt3 | double | |
| card_pin_debit3 | double | |
| card_credit3 | double | |
| card_pin_debit_count3 | double | |
| card_credit_count3 | double | |
| ach_credit3 | double | |
| teller_credit3 | double | |
| zelle_credit3 | double | |
| atm_credit3 | double | |
| ach_trfr_credit3 | double | |
| inte_trfr_credit3 | double | |
| wire_credit3 | double | |
| elec_credit3 | double | |
| ach_debit3 | double | |
| teller_debit3 | double | |
| zelle_debit3 | double | |
| atm_debit3 | double | |
| ach_trfr_debit3 | double | |
| inte_trfr_debit3 | double | |
| wire_debit3 | double | |
| elec_debit3 | double | |
| ach_credit_count3 | double | |
| teller_credit_count3 | double | |
| zelle_credit_count3 | double | |
| atm_credit_count3 | double | |
| ach_trfr_credit_count3 | double | |
| inte_trfr_credit_count3 | double | |
| wire_credit_count3 | double | |
| elec_credit_count3 | double | |
| ach_debit_count3 | double | |
| teller_debit_count3 | double | |
| zelle_debit_count3 | double | |
| atm_debit_count3 | double | |
| ach_trfr_debit_count3 | double | |
| inte_trfr_debit_count3 | double | |
| wire_debit_count3 | double | |
| elec_debit_count3 | double | |
| ods_tramt4 | double | |
| ods_trcnt4 | double | |
| card_pin_debit4 | double | |
| card_credit4 | double | |
| card_pin_debit_count4 | double | |
| card_credit_count4 | double | |
| ach_credit4 | double | |
| teller_credit4 | double | |
| zelle_credit4 | double | |
| atm_credit4 | double | |
| ach_trfr_credit4 | double | |
| inte_trfr_credit4 | double | |
| wire_credit4 | double | |
| elec_credit4 | double | |
| ach_debit4 | double | |
| teller_debit4 | double | |
| zelle_debit4 | double | |
| atm_debit4 | double | |
| ach_trfr_debit4 | double | |
| inte_trfr_debit4 | double | |
| wire_debit4 | double | |
| elec_debit4 | double | |
| ach_credit_count4 | double | |
| teller_credit_count4 | double | |
| zelle_credit_count4 | double | |
| atm_credit_count4 | double | |
| ach_trfr_credit_count4 | double | |
| inte_trfr_credit_count4 | double | |
| wire_credit_count4 | double | |
| elec_credit_count4 | double | |
| ach_debit_count4 | double | |
| teller_debit_count4 | double | |
| zelle_debit_count4 | double | |
| atm_debit_count4 | double | |
| ach_trfr_debit_count4 | double | |
| inte_trfr_debit_count4 | double | |
| wire_debit_count4 | double | |
| elec_debit_count4 | double | |
| ods_tramt5 | double | |
| ods_trcnt5 | double | |
| card_pin_debit5 | double | |
| card_credit5 | double | |
| card_pin_debit_count5 | double | |
| card_credit_count5 | double | |
| ach_credit5 | double | |
| teller_credit5 | double | |
| zelle_credit5 | double | |
| atm_credit5 | double | |
| ach_trfr_credit5 | double | |
| inte_trfr_credit5 | double | |
| wire_credit5 | double | |
| elec_credit5 | double | |
| ach_debit5 | double | |
| teller_debit5 | double | |
| zelle_debit5 | double | |
| atm_debit5 | double | |
| ach_trfr_debit5 | double | |
| inte_trfr_debit5 | double | |
| wire_debit5 | double | |
| elec_debit5 | double | |
| ach_credit_count5 | double | |
| teller_credit_count5 | double | |
| zelle_credit_count5 | double | |
| atm_credit_count5 | double | |
| ach_trfr_credit_count5 | double | |
| inte_trfr_credit_count5 | double | |
| wire_credit_count5 | double | |
| elec_credit_count5 | double | |
| ach_debit_count5 | double | |
| teller_debit_count5 | double | |
| zelle_debit_count5 | double | |
| atm_debit_count5 | double | |
| ach_trfr_debit_count5 | double | |
| inte_trfr_debit_count5 | double | |
| wire_debit_count5 | double | |
| elec_debit_count5 | double | |
| merchant_accounts | double | |
| merchant_services | double | |
| lifestage | string | |
| affluence | string | |
| spending_velocity | double | |
| window_date | string | |
| rev_1 | double | |
| rev_2 | double | |
| rev_3 | double | |
| rev_4 | double | |
| rev_5 | double | |
| rev_6 | double | |
| rev_7 | double | |
| rev_8 | double | |
| rev_9 | double | |
| rev_10 | double | |
| priority_bnk_ind | string | |
| wlth_mgmt_ind | string | |
| pcs_pwm_cust_ind | string | |
| vcc_active_ind | string | |
| quality_checking_ind | string | |
| private_wlth_mgmt_ind | string | |
| managed_cust_ind | string | |
| rrr_elig_ind | string | |
| rrr_activated_ind | string | |
| email_contactability_ind | string | |
| phone_contactability_ind | string | |
| mail_contactability_ind | string | |
| footprint_ind | string | |
| vcc_pix_ind | string | |
| cc_pix_ind | string | |
| mob_active_ind | string | |
| olb_active_ind | string | |
| bill_pay_active_ind | string | |
| pfm_active_ind | string | |
| direct_deposit_ind | string | |
| od_protection_ind | string | |
| estmt_ind | string | |
| insurance_ind | string | |
| single_svc_ind | string | |
| sd_acct_ind | string | |
| psycle_ne_ind | string | |
| priority_banking_bus_ind | string | |
| rdc_active_ind | string | |
| lockit_active_ind | string | |
| lifestyle_segment | string | |
| value_segment | string | |
| income | double | |
| relationship_age | double | |
| no_of_products_1 | double | |
| no_of_products_2 | double | |
| no_of_products_3 | double | |
| no_of_products_4 | double | |
| no_of_products_5 | double | |
| no_of_products_6 | double | |
| last_acct_open_dt | double | |
| avg_bck | double | |
| avg_fwd | double | |
| per_dec | double | |
| label | int | |
| load_date | string | |
| dd_ls_dpm_balavg_q3_avg | double | |
| dd_ls_dpm_balavg_q2_avg | double | |
| dd_ls_dpm_balavg_q1_avg | double | |
| dd_ls_dpm_balavg_q0_avg | double | |
| dd_ls_dpm_balavg_m0_m1_diff | double | |
| dd_ls_dpm_balavg_q0_q1_diff | double | |
| dd_ls_dpm_balavg_q0_q2_diff | double | |
| dd_ls_dpm_balavg_q0_q3_diff | double | |
| dd_ls_dpm_balavg_q0_q1_perc | double | |
| dd_ls_dpm_balavg_q0_q2_perc | double | |
| dd_ls_dpm_balavg_q0_q3_perc | double | |
| dd_ls_dpm_ody_q3_avg | double | |
| dd_ls_dpm_ody_q2_avg | double | |
| dd_ls_dpm_ody_q1_avg | double | |
| dd_ls_dpm_ody_q0_avg | double | |
| dd_ls_dpm_ody_m0_m1_diff | double | |
| dd_ls_dpm_ody_q0_q1_diff | double | |
| dd_ls_dpm_ody_q0_q2_diff | double | |
| dd_ls_dpm_ody_q0_q3_diff | double | |
| dd_ls_dpm_ody_q0_q1_perc | double | |
| dd_ls_dpm_ody_q0_q2_perc | double | |
| dd_ls_dpm_ody_q0_q3_perc | double | |
| dd_ls_dpm_nsfretcky_q3_avg | double | |
| dd_ls_dpm_nsfretcky_q2_avg | double | |
| dd_ls_dpm_nsfretcky_q1_avg | double | |
| dd_ls_dpm_nsfretcky_q0_avg | double | |
| dd_ls_dpm_nsfretcky_m0_m1_diff | double | |
| dd_ls_dpm_nsfretcky_q0_q1_diff | double | |
| dd_ls_dpm_nsfretcky_q0_q2_diff | double | |
| dd_ls_dpm_nsfretcky_q0_q3_diff | double | |
| dd_ls_dpm_nsfretcky_q0_q1_perc | double | |
| dd_ls_dpm_nsfretcky_q0_q2_perc | double | |
| dd_ls_dpm_nsfretcky_q0_q3_perc | double | |
| dd_ls_dpm_nsfy_q3_avg | double | |
| dd_ls_dpm_nsfy_q2_avg | double | |
| dd_ls_dpm_nsfy_q1_avg | double | |
| dd_ls_dpm_nsfy_q0_avg | double | |
| dd_ls_dpm_nsfy_m0_m1_diff | double | |
| dd_ls_dpm_nsfy_q0_q1_diff | double | |
| dd_ls_dpm_nsfy_q0_q2_diff | double | |
| dd_ls_dpm_nsfy_q0_q3_diff | double | |
| dd_ls_dpm_nsfy_q0_q1_perc | double | |
| dd_ls_dpm_nsfy_q0_q2_perc | double | |
| dd_ls_dpm_nsfy_q0_q3_perc | double | |
| td_ls_dpm_balavg_q3_avg | double | |
| td_ls_dpm_balavg_q2_avg | double | |
| td_ls_dpm_balavg_q1_avg | double | |
| td_ls_dpm_balavg_q0_avg | double | |
| td_ls_dpm_balavg_m0_m1_diff | double | |
| td_ls_dpm_balavg_q0_q1_diff | double | |
| td_ls_dpm_balavg_q0_q2_diff | double | |
| td_ls_dpm_balavg_q0_q3_diff | double | |
| td_ls_dpm_balavg_q0_q1_perc | double | |
| td_ls_dpm_balavg_q0_q2_perc | double | |
| td_ls_dpm_balavg_q0_q3_perc | double | |
| td_ls_dpm_ody_q3_avg | double | |
| td_ls_dpm_ody_q2_avg | double | |
| td_ls_dpm_ody_q1_avg | double | |
| td_ls_dpm_ody_q0_avg | double | |
| td_ls_dpm_ody_m0_m1_diff | double | |
| td_ls_dpm_ody_q0_q1_diff | double | |
| td_ls_dpm_ody_q0_q2_diff | double | |
| td_ls_dpm_ody_q0_q3_diff | double | |
| td_ls_dpm_ody_q0_q1_perc | double | |
| td_ls_dpm_ody_q0_q2_perc | double | |
| td_ls_dpm_ody_q0_q3_perc | double | |
| td_ls_dpm_nsfretcky_q3_avg | double | |
| td_ls_dpm_nsfretcky_q2_avg | double | |
| td_ls_dpm_nsfretcky_q1_avg | double | |
| td_ls_dpm_nsfretcky_q0_avg | double | |
| td_ls_dpm_nsfretcky_m0_m1_diff | double | |
| td_ls_dpm_nsfretcky_q0_q1_diff | double | |
| td_ls_dpm_nsfretcky_q0_q2_diff | double | |
| td_ls_dpm_nsfretcky_q0_q3_diff | double | |
| td_ls_dpm_nsfretcky_q0_q1_perc | double | |
| td_ls_dpm_nsfretcky_q0_q2_perc | double | |
| td_ls_dpm_nsfretcky_q0_q3_perc | double | |
| td_ls_dpm_nsfy_q3_avg | double | |
| td_ls_dpm_nsfy_q2_avg | double | |
| td_ls_dpm_nsfy_q1_avg | double | |
| td_ls_dpm_nsfy_q0_avg | double | |
| td_ls_dpm_nsfy_m0_m1_diff | double | |
| td_ls_dpm_nsfy_q0_q1_diff | double | |
| td_ls_dpm_nsfy_q0_q2_diff | double | |
| td_ls_dpm_nsfy_q0_q3_diff | double | |
| td_ls_dpm_nsfy_q0_q1_perc | double | |
| td_ls_dpm_nsfy_q0_q2_perc | double | |
| td_ls_dpm_nsfy_q0_q3_perc | double | |
| ti_ls_dpm_balavg_q3_avg | double | |
| ti_ls_dpm_balavg_q2_avg | double | |
| ti_ls_dpm_balavg_q1_avg | double | |
| ti_ls_dpm_balavg_q0_avg | double | |
| ti_ls_dpm_balavg_m0_m1_diff | double | |
| ti_ls_dpm_balavg_q0_q1_diff | double | |
| ti_ls_dpm_balavg_q0_q2_diff | double | |
| ti_ls_dpm_balavg_q0_q3_diff | double | |
| ti_ls_dpm_balavg_q0_q1_perc | double | |
| ti_ls_dpm_balavg_q0_q2_perc | double | |
| ti_ls_dpm_balavg_q0_q3_perc | double | |
| ti_ls_dpm_ody_q3_avg | double | |
| ti_ls_dpm_ody_q2_avg | double | |
| ti_ls_dpm_ody_q1_avg | double | |
| ti_ls_dpm_ody_q0_avg | double | |
| ti_ls_dpm_ody_m0_m1_diff | double | |
| ti_ls_dpm_ody_q0_q1_diff | double | |
| ti_ls_dpm_ody_q0_q2_diff | double | |
| ti_ls_dpm_ody_q0_q3_diff | double | |
| ti_ls_dpm_ody_q0_q1_perc | double | |
| ti_ls_dpm_ody_q0_q2_perc | double | |
| ti_ls_dpm_ody_q0_q3_perc | double | |
| ti_ls_dpm_nsfretcky_q3_avg | double | |
| ti_ls_dpm_nsfretcky_q2_avg | double | |
| ti_ls_dpm_nsfretcky_q1_avg | double | |
| ti_ls_dpm_nsfretcky_q0_avg | double | |
| ti_ls_dpm_nsfretcky_m0_m1_diff | double | |
| ti_ls_dpm_nsfretcky_q0_q1_diff | double | |
| ti_ls_dpm_nsfretcky_q0_q2_diff | double | |
| ti_ls_dpm_nsfretcky_q0_q3_diff | double | |
| ti_ls_dpm_nsfretcky_q0_q1_perc | double | |
| ti_ls_dpm_nsfretcky_q0_q2_perc | double | |
| ti_ls_dpm_nsfretcky_q0_q3_perc | double | |
| ti_ls_dpm_nsfy_q3_avg | double | |
| ti_ls_dpm_nsfy_q2_avg | double | |
| ti_ls_dpm_nsfy_q1_avg | double | |
| ti_ls_dpm_nsfy_q0_avg | double | |
| ti_ls_dpm_nsfy_m0_m1_diff | double | |
| ti_ls_dpm_nsfy_q0_q1_diff | double | |
| ti_ls_dpm_nsfy_q0_q2_diff | double | |
| ti_ls_dpm_nsfy_q0_q3_diff | double | |
| ti_ls_dpm_nsfy_q0_q1_perc | double | |
| ti_ls_dpm_nsfy_q0_q2_perc | double | |
| ti_ls_dpm_nsfy_q0_q3_perc | double | |
| ls_out_prn_bal_q3_avg | double | |
| ls_out_prn_bal_q2_avg | double | |
| ls_out_prn_bal_q1_avg | double | |
| ls_out_prn_bal_q0_avg | double | |
| ls_out_prn_bal_m0_m1_diff | double | |
| ls_out_prn_bal_q0_q1_diff | double | |
| ls_out_prn_bal_q0_q2_diff | double | |
| ls_out_prn_bal_q0_q3_diff | double | |
| ls_out_prn_bal_q0_q1_perc | double | |
| ls_out_prn_bal_q0_q2_perc | double | |
| ls_out_prn_bal_q0_q3_perc | double | |
| ods_tramtc0_avg | double | |
| ods_tramtc1_avg | double | |
| ods_tramtm0_m1_diff | double | |
| ods_tramtc0_c1_diff | double | |
| ods_tramtc0_c1_perc | double | |
| ods_trcntc0_avg | double | |
| ods_trcntc1_avg | double | |
| ods_trcntm0_m1_diff | double | |
| ods_trcntc0_c1_diff | double | |
| ods_trcntc0_c1_perc | double | |
| card_pin_debitc0_avg | double | |
| card_pin_debitc1_avg | double | |
| card_pin_debitm0_m1_diff | double | |
| card_pin_debitc0_c1_diff | double | |
| card_pin_debitc0_c1_perc | double | |
| card_creditc0_avg | double | |
| card_creditc1_avg | double | |
| card_creditm0_m1_diff | double | |
| card_creditc0_c1_diff | double | |
| card_creditc0_c1_perc | double | |
| card_pin_debit_countc0_avg | double | |
| card_pin_debit_countc1_avg | double | |
| card_pin_debit_countm0_m1_diff | double | |
| card_pin_debit_countc0_c1_diff | double | |
| card_pin_debit_countc0_c1_perc | double | |
| card_credit_countc0_avg | double | |
| card_credit_countc1_avg | double | |
| card_credit_countm0_m1_diff | double | |
| card_credit_countc0_c1_diff | double | |
| card_credit_countc0_c1_perc | double | |
| ach_creditc0_avg | double | |
| ach_creditc1_avg | double | |
| ach_creditm0_m1_diff | double | |
| ach_creditc0_c1_diff | double | |
| ach_creditc0_c1_perc | double | |
| teller_creditc0_avg | double | |
| teller_creditc1_avg | double | |
| teller_creditm0_m1_diff | double | |
| teller_creditc0_c1_diff | double | |
| teller_creditc0_c1_perc | double | |
| zelle_creditc0_avg | double | |
| zelle_creditc1_avg | double | |
| zelle_creditm0_m1_diff | double | |
| zelle_creditc0_c1_diff | double | |
| zelle_creditc0_c1_perc | double | |
| atm_creditc0_avg | double | |
| atm_creditc1_avg | double | |
| atm_creditm0_m1_diff | double | |
| atm_creditc0_c1_diff | double | |
| atm_creditc0_c1_perc | double | |
| ach_trfr_creditc0_avg | double | |
| ach_trfr_creditc1_avg | double | |
| ach_trfr_creditm0_m1_diff | double | |
| ach_trfr_creditc0_c1_diff | double | |
| ach_trfr_creditc0_c1_perc | double | |
| inte_trfr_creditc0_avg | double | |
| inte_trfr_creditc1_avg | double | |
| inte_trfr_creditm0_m1_diff | double | |
| inte_trfr_creditc0_c1_diff | double | |
| inte_trfr_creditc0_c1_perc | double | |
| wire_creditc0_avg | double | |
| wire_creditc1_avg | double | |
| wire_creditm0_m1_diff | double | |
| wire_creditc0_c1_diff | double | |
| wire_creditc0_c1_perc | double | |
| elec_creditc0_avg | double | |
| elec_creditc1_avg | double | |
| elec_creditm0_m1_diff | double | |
| elec_creditc0_c1_diff | double | |
| elec_creditc0_c1_perc | double | |
| ach_debitc0_avg | double | |
| ach_debitc1_avg | double | |
| ach_debitm0_m1_diff | double | |
| ach_debitc0_c1_diff | double | |
| ach_debitc0_c1_perc | double | |
| teller_debitc0_avg | double | |
| teller_debitc1_avg | double | |
| teller_debitm0_m1_diff | double | |
| teller_debitc0_c1_diff | double | |
| teller_debitc0_c1_perc | double | |
| zelle_debitc0_avg | double | |
| zelle_debitc1_avg | double | |
| zelle_debitm0_m1_diff | double | |
| zelle_debitc0_c1_diff | double | |
| zelle_debitc0_c1_perc | double | |
| atm_debitc0_avg | double | |
| atm_debitc1_avg | double | |
| atm_debitm0_m1_diff | double | |
| atm_debitc0_c1_diff | double | |
| atm_debitc0_c1_perc | double | |
| ach_trfr_debitc0_avg | double | |
| ach_trfr_debitc1_avg | double | |
| ach_trfr_debitm0_m1_diff | double | |
| ach_trfr_debitc0_c1_diff | double | |
| ach_trfr_debitc0_c1_perc | double | |
| inte_trfr_debitc0_avg | double | |
| inte_trfr_debitc1_avg | double | |
| inte_trfr_debitm0_m1_diff | double | |
| inte_trfr_debitc0_c1_diff | double | |
| inte_trfr_debitc0_c1_perc | double | |
| wire_debitc0_avg | double | |
| wire_debitc1_avg | double | |
| wire_debitm0_m1_diff | double | |
| wire_debitc0_c1_diff | double | |
| wire_debitc0_c1_perc | double | |
| elec_debitc0_avg | double | |
| elec_debitc1_avg | double | |
| elec_debitm0_m1_diff | double | |
| elec_debitc0_c1_diff | double | |
| elec_debitc0_c1_perc | double | |
| ach_credit_countc0_avg | double | |
| ach_credit_countc1_avg | double | |
| ach_credit_countm0_m1_diff | double | |
| ach_credit_countc0_c1_diff | double | |
| ach_credit_countc0_c1_perc | double | |
| teller_credit_countc0_avg | double | |
| teller_credit_countc1_avg | double | |
| teller_credit_countm0_m1_diff | double | |
| teller_credit_countc0_c1_diff | double | |
| teller_credit_countc0_c1_perc | double | |
| zelle_credit_countc0_avg | double | |
| zelle_credit_countc1_avg | double | |
| zelle_credit_countm0_m1_diff | double | |
| zelle_credit_countc0_c1_diff | double | |
| zelle_credit_countc0_c1_perc | double | |
| atm_credit_countc0_avg | double | |
| atm_credit_countc1_avg | double | |
| atm_credit_countm0_m1_diff | double | |
| atm_credit_countc0_c1_diff | double | |
| atm_credit_countc0_c1_perc | double | |
| ach_trfr_credit_countc0_avg | double | |
| ach_trfr_credit_countc1_avg | double | |
| ach_trfr_credit_countm0_m1_diff | double | |
| ach_trfr_credit_countc0_c1_diff | double | |
| ach_trfr_credit_countc0_c1_perc | double | |
| inte_trfr_credit_countc0_avg | double | |
| inte_trfr_credit_countc1_avg | double | |
| inte_trfr_credit_countm0_m1_diff | double | |
| inte_trfr_credit_countc0_c1_diff | double | |
| inte_trfr_credit_countc0_c1_perc | double | |
| wire_credit_countc0_avg | double | |
| wire_credit_countc1_avg | double | |
| wire_credit_countm0_m1_diff | double | |
| wire_credit_countc0_c1_diff | double | |
| wire_credit_countc0_c1_perc | double | |
| elec_credit_countc0_avg | double | |
| elec_credit_countc1_avg | double | |
| elec_credit_countm0_m1_diff | double | |
| elec_credit_countc0_c1_diff | double | |
| elec_credit_countc0_c1_perc | double | |
| ach_debit_countc0_avg | double | |
| ach_debit_countc1_avg | double | |
| ach_debit_countm0_m1_diff | double | |
| ach_debit_countc0_c1_diff | double | |
| ach_debit_countc0_c1_perc | double | |
| teller_debit_countc0_avg | double | |
| teller_debit_countc1_avg | double | |
| teller_debit_countm0_m1_diff | double | |
| teller_debit_countc0_c1_diff | double | |
| teller_debit_countc0_c1_perc | double | |
| zelle_debit_countc0_avg | double | |
| zelle_debit_countc1_avg | double | |
| zelle_debit_countm0_m1_diff | double | |
| zelle_debit_countc0_c1_diff | double | |
| zelle_debit_countc0_c1_perc | double | |
| atm_debit_countc0_avg | double | |
| atm_debit_countc1_avg | double | |
| atm_debit_countm0_m1_diff | double | |
| atm_debit_countc0_c1_diff | double | |
| atm_debit_countc0_c1_perc | double | |
| ach_trfr_debit_countc0_avg | double | |
| ach_trfr_debit_countc1_avg | double | |
| ach_trfr_debit_countm0_m1_diff | double | |
| ach_trfr_debit_countc0_c1_diff | double | |
| ach_trfr_debit_countc0_c1_perc | double | |
| inte_trfr_debit_countc0_avg | double | |
| inte_trfr_debit_countc1_avg | double | |
| inte_trfr_debit_countm0_m1_diff | double | |
| inte_trfr_debit_countc0_c1_diff | double | |
| inte_trfr_debit_countc0_c1_perc | double | |
| wire_debit_countc0_avg | double | |
| wire_debit_countc1_avg | double | |
| wire_debit_countm0_m1_diff | double | |
| wire_debit_countc0_c1_diff | double | |
| wire_debit_countc0_c1_perc | double | |
| elec_debit_countc0_avg | double | |
| elec_debit_countc1_avg | double | |
| elec_debit_countm0_m1_diff | double | |
| elec_debit_countc0_c1_diff | double | |
| elec_debit_countc0_c1_perc | double | |
| no_of_products_c0_avg | double | |
| no_of_products_c1_avg | double | |
| no_of_products_m0_m1_diff | double | |
| no_of_products_c0_c1_diff | double | |
| no_of_products_c0_c1_perc | double | |
| rev_c0_avg | double | |
| rev_c1_avg | double | |
| rev_c0_c1_diff | double | |
| rev_c0_c1_perc | double | |

