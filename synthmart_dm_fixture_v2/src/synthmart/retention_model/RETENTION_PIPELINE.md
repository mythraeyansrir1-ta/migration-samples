# Retention model - training and scoring pipeline

This page describes how the retention (attrition) model data set is built, from the population
of business-banking customers down to the train / test parquet files and the monthly scoring run.
All code lives in `synthmart/retention_model/`. Paths below use `<MART>` for the data mart name
from `spark_model_config.data_mart_name` (`SYNTH_MART`), `<date>` for the training run date and
`<dt>` for one of the six window dates in `spark_model_config.new_dates`.

## 1. Overview

| Step | Module | Entry point | Output |
|------|--------|-------------|--------|
| 1 | training_dataset.py | `training_set().feature_trainingset(date)` | `FD_RET_<date>/<dt>.parquet` |
| 2 | training_dataset.py | `training_set().delta_features_trainingset(date)` | `FD_RET_ADDEDDELTA_<date>/<dt>.parquet` |
| 3 | training_dataset.py | `training_set().Impute_trainingset(date)` | `FD_RET_IMPUTED_<date>/<dt>.parquet` |
| 4 | training_dataset.py | `training_set().featureset_sampling(date)` | `FD_RET_IMPUTED_sample_<date>/<dt>.parquet` |
| 5 | training_dataset.py | `training_set().trainmodel_sampling(date)` and `train_test_split(date)` | validation, model data set, train, test |
| - | hyperparameter_tuning.py | `HPT().hyperparamtuning(date, "rfc")` | printed grid results |
| - | model_training.py | `model().modeling(mart, data_date, model_date, "rfc")` | `ModelObj/model_rfc<model_date>` |
| - | loadtraindata2table.py | script | `synth_mart.cust_retention_traindata` |
| - | model_scoring_rfc_shap.py | `score_pipeline().score_set_batches(date)` | `synth_mart.cust_retention_scoring`, `synth_mart.cust_retention_score_shap` |
| - | createtables.py | `main()` | `synth_mart.cust_retention_score` |
| - | model_monitoring.py | script | HTML email |

The training run is started by hand (or by the Airflow DAG `dags/example_dag.py` through a Livy
session). The scoring run executes monthly on the last calendar day of the previous month.

## 2. The five training stages

### Stage 1 - feature set per window

For every window date `<dt>` in `new_dates` (six month-start dates, newest first) the 13 feature
DataFrames are built from `features.features`, cached and counted, then inner joined on `cust_key`.
A `period` column holds the window date and `load_date` the run date. The joined set is reduced to
`spark_model_config.training_columns` and written with `coalesce(10)` to

    /tables/<MART>/RETAIN/FD_RET_<date>/<dt>.parquet

The per-instance caches (`features._cache` and `preprocess._cache`) are cleared after each window.

### Stage 2 - delta features

Each window file is read back and passed to `delta_features.create_delta_features(data, dt)`, which
adds quarterly averages (`Q3_avg` .. `Q0_avg`), month-over-month and quarter-over-quarter
differences and percentages for the 12-month columns, and `C0` / `C1` (last three vs first three
months) aggregates for the 6-month transaction, product and revenue columns.

    /tables/<MART>/RETAIN/FD_RET_ADDEDDELTA_<date>/<dt>.parquet

### Stage 3 - imputation

`Utils.Impute.impute` fills strings with `unknown` and numbers with 0. Columns of other types are
not carried over.

    /tables/<MART>/RETAIN/FD_RET_IMPUTED_<date>/<dt>.parquet

### Stage 4 - sampling per window

Customers that already appeared in an earlier window are removed (anti-join on `cust_key`), then
the label-0 rows are down-sampled to twice the number of label-1 rows (seed 42).

    /tables/<MART>/RETAIN/FD_RET_IMPUTED_sample_<date>/<dt>.parquet

### Stage 5 - validation, model set, train / test

All sampled windows are unioned. A 10 percent validation sample of each label is held out; the
rest is the model data set. The model data set is split 80/20 into train and test after a further
50 percent down-sample of label 0.

    /tables/<MART>/RETAIN/FD_RET_IMPUTED_validation_<date>/valid_10.parquet
    /tables/<MART>/RETAIN/FD_RET_IMPUTED_model_dataset_<date>/model_dataset.parquet
    /tables/<MART>/RETAIN/FD_RET_IMPUTED_model_dataset_<date>/train.parquet
    /tables/<MART>/RETAIN/FD_RET_IMPUTED_model_dataset_<date>/test.parquet

## 3. The DataFrames

| DF | Builder | Main sources | Grain | Columns |
|----|---------|--------------|-------|---------|
| df1 | `bsb_customers` | customer, customer_account, account, product_hier | customer | cust_key, cust_seq, tax_id, web_banking_nbr, cust_id, cust_name |
| df2 | `customer_address_change` | ref_retail_cust_h, ref_nonretail_cust_h | customer | addresschange1..6 |
| df3 | `customer_callcount` | call_master_h | customer | callcount |
| df4 | `customer_dep_sav_tm_attr` | dp_master_h, sv_master_h, td_master_h | customer | DD_/TD_/TI_ balance, NSF and overdraft columns |
| df5 | `customer_digital` | digital_daily_h | customer | 39 digital counters, amounts and last dates |
| df6 | `customer_dpst_trans` | deposit_txn | customer | 38 transaction measures x 6 months |
| df7 | `customer_loan_balances` | loan_master_h | customer | curr_bal_ln, ls_out_prn_bal_1..12 |
| df8 | `customer_merchant` | merchant_services | customer | merchant_accounts, merchant_services |
| df9 | `customer_otherattribute` | customer_demograph, segment_codes | customer | lifestage, affluence, spending_velocity |
| df10 | `customer_revenue` | account_fact_profit | customer | rev_1..rev_6 (rev_7..10 and target_label in training) |
| df11 | `customer_snapshotattribute` | customer_monthly_snapshot (Kudu) | customer | 29 flag columns, segments, income |
| df12 | `customer_attribute` | customer, customer_account, account | customer | relationship_age, no_of_products_1..6, last_acct_open_dt |
| df13 | `customer_lastcr` | call_master_h, call_reason_h, call_reason_lookup | customer | callcategory, callreason |

Notes:

- The call count covers the last 6 months of call-centre contacts (distinct call days).
- The account-level builders (df4, df6, df7) start from `cust_account_no`, which maps each customer
  to the open accounts in the legacy reference snapshots and decrypts the account ids.
- The deposit transaction table is the largest source; it is read once for all six months.

## 4. Dependency chain

    spark_model_config ──> features ──> preprocess ──> Hive / Oracle / Kudu sources
            │                 │
            │                 └──> Utils (monthsix_four, maximum_date, decrypt, change_dt)
            v
    training_dataset ──> delta_features ──> Utils.Impute
            │
            v
    hyperparameter_tuning ──> model_training.model_PP
            │
            v
    model_training.modeling ──> ModelObj/model_<name><date>
            │
            v
    model_scoring_rfc_shap ──> scoring_dataset_noparquets ──> features (scoring)
            │
            └──> scoreschema.yml ──> synth_mart.cust_retention_scoring / _score_shap

## 5. Join logic

- Population: customer inner customer_account on `cust_key`, inner account on `ar_id`, inner
  product_hier on `product_cd` (product broadcast). Business segment `SMB_SEG`, customer and account
  open on the window date. One row per `cust_key` (latest `create_business_dt`).
- Builders join back to the population with left joins, so every builder returns every customer.
- The 13 DataFrames are combined with inner joins on `cust_key` in the order df1, df2 ... df13.
- Revenue: population left join customer_account (`cust_key`, `cust_seq`), left join account on
  `ar_id`, left join the revenue rows on `ar_id`.
- Snapshot attributes join on the original key and sequence (`orig_cust_key`, `orig_cust_seq`).

## 6. Label

The label compares the average revenue of the four forward months (`rev_7`..`rev_10`) with the
backward months (`rev_1`..`rev_6`). A customer is labelled 1 when the backward average is higher
and the decline is at least 70 percent.

## 7. Scoring outputs

| Table | Location | Partition | Writer |
|-------|----------|-----------|--------|
| synth_mart.cust_retention_scoring | /tables/SYNTH_MART/cust_retention_scoring | business_date | `score_model` (overwrite) |
| synth_mart.cust_retention_score_shap | /tables/SYNTH_MART/cust_retention_score_shap | business_date | `score_set_batches` (overwrite, Low risk) and `run_shap` (append) |
| synth_mart.cust_retention_score | /tables/SYNTH_MART/cust_retention_score | business_date | `createtables.main` |
| synth_mart.cust_retention_traindata | /tables/SYNTH_MART/cust_retention_traindata | - | `loadtraindata2table.py` |

Risk flag: `prob1` below 0.5 is Low, 0.5 to 0.8 Moderate, 0.8 and above High. Reason codes come from
the three largest absolute SHAP values per customer, mapped to display text with
`/tables/SYNTH_MART/RETAIN_V2/shap_column_text_mapping.csv`.

## 8. Rerunning

- A single training window can be rebuilt by calling `feature_trainingset` with `new_dates` reduced
  to that date; later stages read whatever files exist.
- Scoring for a past month: `score_pipeline().score_set_batches(date="YYYY-MM-DD")`. The final table
  write is a partition overwrite; the shap table is overwritten for Low risk rows and appended for
  the rest, so delete the shap partition first.
- Sandbox runs (DL_ENVIRONMENT=test) write to `synth_sandbox`; `copy_sandbox_to_prod.py` promotes them.
