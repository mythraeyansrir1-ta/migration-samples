# Data dependencies inventory

Fully synthetic. One row per (source table, consuming job); derived from `synthetic_lineage.csv` and `synthetic_table_catalog.csv`.

| Schema Name | Table Name | Consuming Pipelines / Jobs | Downstream Data Products |
|---|---|---|---|
| SYNTH_CORE | account | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_CORE | account_fact_profit | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_CORE | customer | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_CORE | customer_account | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_CORE | product_hier | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_FEAT | deposit_txn | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_MART | cust_retention_score_shap | retention_score_reasonableness (retention_score_reasonableness.py) | - |
| SYNTH_MART | cust_retention_scoring | retention_model.createtables (src/synthmart/retention_model/createtables.py) | SYNTH_MART.cust_retention_score |
| SYNTH_MART | cust_retention_scoring | retention_score_reasonableness (retention_score_reasonableness.py) | - |
| SYNTH_RAW_REF | ref_acct_bridge_h | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_RAW_REF | ref_acct_h | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_RAW_REF | ref_retail_cust_h | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_CORE | customer_monthly_snapshot | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
| SYNTH_ORA | customer | retention_model.model_scoring_rfc_shap (src/synthmart/retention_model/model_scoring_rfc_shap.py) | SYNTH_MART.cust_retention_score; SYNTH_MART.cust_retention_score_shap; SYNTH_MART.cust_retention_scoring |
