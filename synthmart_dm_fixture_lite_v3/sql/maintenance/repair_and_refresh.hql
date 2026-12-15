-- Partition repair + Impala metadata refresh after the nightly loads.
-- Mixed Hive / Impala file (yes, really). Two ways it gets run:
--   beeline -u "$HIVE_JDBC_URL" -f sql/maintenance/repair_and_refresh.hql        (MSCK part; INVALIDATE lines fail, ignored)
--   impala-shell -i impala-dev.synthcorp.invalid -c -f sql/maintenance/repair_and_refresh.hql
--     (-c = continue on error: Impala rejects the MSCK lines and runs the INVALIDATE / REFRESH ones)
-- Keep the order: repair first, then invalidate.

-- Hive: pick up partitions written directly to HDFS by the parquet writers
MSCK REPAIR TABLE SYNTH_CORE.core_daily_balances;
MSCK REPAIR TABLE SYNTH_CORE.core_monthly_balances;
MSCK REPAIR TABLE SYNTH_CORE.core_txn_monthly;
MSCK REPAIR TABLE SYNTH_FEATURES.ftr_model_input;
MSCK REPAIR TABLE SYNTH_MART.mart_attrition_scores;
MSCK REPAIR TABLE SYNTH_MART.mart_shap_explanations;
MSCK REPAIR TABLE SYNTH_MART.mart_customer_summary;

-- Impala: reload metadata for the tables the dashboards read
INVALIDATE METADATA SYNTH_MART.mart_attrition_scores;
INVALIDATE METADATA SYNTH_MART.mart_shap_explanations;
INVALIDATE METADATA SYNTH_MART.mart_customer_summary;
INVALIDATE METADATA SYNTH_MART.mart_rm_book;
INVALIDATE METADATA SYNTH_AUDIT.aud_job_runs;
INVALIDATE METADATA SYNTH_AUDIT.aud_model_metrics;

-- cheaper than INVALIDATE when only new files were added to an existing partition
REFRESH SYNTH_CORE.core_monthly_balances;
REFRESH SYNTH_CORE.core_txn_monthly;
