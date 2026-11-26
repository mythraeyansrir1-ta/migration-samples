# SYNTH_FEATURES

Model features and batch scores.

_Synthetic data dictionary. Every column below is fictional._

## synth_features.feat_txn_velocity

Rolling transaction velocity features.

- Type: external (PARQUET)
- HDFS location: `/user/analytics/features/feat_txn_velocity`
- Partitioned by: `feature_date`
- DDL: `sql/ddl/06_synth_features_tables.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| txn_count_1d | `INT` |
| txn_count_7d | `INT` |
| txn_count_30d | `INT` |
| amount_sum_7d | `DECIMAL(18,2)` |
| amount_sum_30d | `DECIMAL(18,2)` |
| distinct_merchants_30d | `INT` |
| max_txn_amount_30d | `DECIMAL(18,2)` |

## synth_features.feat_balance_trend

Balance and utilization trend features.

- Type: external (PARQUET)
- HDFS location: `/user/analytics/features/feat_balance_trend`
- Partitioned by: `feature_date`
- DDL: `sql/ddl/06_synth_features_tables.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| avg_utilization_30d | `DOUBLE` |
| utilization_slope_90d | `DOUBLE` |
| max_dpd_90d | `INT` |
| balance_change_30d | `DECIMAL(18,2)` |

## synth_features.feat_interaction_signals

Interaction-derived behavioural signals.

- Type: external (PARQUET)
- HDFS location: `/user/analytics/features/feat_interaction_signals`
- Partitioned by: `feature_date`
- DDL: `sql/ddl/06_synth_features_tables.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| interactions_30d | `INT` |
| complaints_90d | `INT` |
| avg_sentiment_30d | `DOUBLE` |
| top_channel | `STRING` |
| recent_tags | `ARRAY<STRING>` |

## synth_features.feat_application_profile

Application history features.

- Type: external (PARQUET)
- HDFS location: `/user/analytics/features/feat_application_profile`
- Partitioned by: `feature_date`
- DDL: `sql/ddl/06_synth_features_tables.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| applications_180d | `INT` |
| declines_180d | `INT` |
| avg_requested_amount | `DOUBLE` |
| last_application_channel | `STRING` |

## synth_features.feat_customer_risk

Customer risk features including a sparse feature map.

- Type: external (PARQUET)
- HDFS location: `/user/analytics/features/feat_customer_risk`
- Partitioned by: `feature_date`
- DDL: `sql/ddl/06_synth_features_tables.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| bureau_score | `INT` |
| score_band | `STRING` |
| risk_flags | `ARRAY<STRING>` |
| feature_vector | `MAP<STRING,DOUBLE>` |
| tenure_months | `INT` |

## synth_features.feat_store_wide

Wide model-ready feature table (one row per customer per feature_date).

- Type: external (PARQUET)
- HDFS location: `/user/analytics/features/feat_store_wide`
- Partitioned by: `feature_date`
- DDL: `sql/ddl/06_synth_features_tables.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| txn_count_30d | `INT` |
| amount_sum_30d | `DECIMAL(18,2)` |
| avg_utilization_30d | `DOUBLE` |
| max_dpd_90d | `INT` |
| interactions_30d | `INT` |
| complaints_90d | `INT` |
| applications_180d | `INT` |
| bureau_score | `INT` |
| tenure_months | `INT` |

## synth_features.model_scores

Batch model scores.

- Type: external (PARQUET)
- HDFS location: `/user/analytics/features/model_scores`
- Partitioned by: `score_date`, `model_name`
- DDL: `sql/ddl/06_synth_features_tables.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| model_version | `STRING` |
| score | `DOUBLE` |
| score_band | `STRING` |
| scored_ts | `TIMESTAMP` |
| assignment_group | `STRING` |

## synth_features.vw_latest_features

Latest feature_date slice of feat_store_wide.

- Type: view (VIEW)
- DDL: `sql/views/features_vw_latest_features.hql`

| column | type |
|---|---|
| customer_sk | `BIGINT` |
| txn_count_30d | `INT` |
| amount_sum_30d | `DECIMAL(18,2)` |
| avg_utilization_30d | `DOUBLE` |
| max_dpd_90d | `INT` |
| interactions_30d | `INT` |
| complaints_90d | `INT` |
| applications_180d | `INT` |
| bureau_score | `INT` |
| tenure_months | `INT` |
| feature_date | `STRING` |
