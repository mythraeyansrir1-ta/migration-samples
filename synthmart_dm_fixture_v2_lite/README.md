# synthmart_dm (retention scoring, lite)

Monthly customer retention (attrition) scoring for the SynthMart data mart on the Cloudera cluster: two very
large source tables, a chain of sibling joins and aggregations that runs for hours, a random forest score with
SHAP reason codes, and three destination tables.

> **Fixture notice.** This repository is a fully synthetic test fixture: a very lite cut of
> `synthmart_dm_fixture_v2` (the retention scoring path only). Every table, column, host, credential and
> row is made up. Hosts end in `.invalid`, credentials are `CHANGE_ME` placeholders, and nothing connects anywhere:
> the shell wrapper only prints unless `DRY_RUN=0`.

## Data flow

```
SOURCE 1  synth_feat.deposit_txn          ~48 bn rows, ~1 TB, partitioned by txn_month
SOURCE 2  synth_core.account_fact_profit  ~31 bn rows, every account x month-end, not partitioned

sibling dimension / reference tables
  synth_core.customer, customer_account, account, product_hier      population (SMB customers, open accounts)
  synth_raw_ref.ref_retail_cust_h == ref_acct_bridge_h -- ref_acct_h  cust_key -> encrypted account id
                                     (alpha/accum/tiebrkr)            (decrypted with the Hive UDF default.decrypt)
  Kudu impala::synth_core.customer_monthly_snapshot                   product / channel flags, segments
  Oracle SYNTH_ORA.customer (optional twin of synth_core.customer, config.yml use_oracle_population)

features.py
  bsb_customers / cust_account / population_accounts   4-way join + window dedup
  customer_dpst_trans        deposit_txn, ONE CASE-bucketed scan of 6 months, 12 measures x 6     3-4 h
  customer_revenue           account_fact_profit, 6 month-ends, rev / nii / fee x 6              1-2 h
  customer_txn_revenue_mix   full outer join of the two sibling frames above, ratios x 6
  customer_attribute         tenure, products held at 6 month boundaries
  customer_snapshotattribute Kudu flags
scoring_dataset.py   stage parquet for the two big frames -> inner join of 6 frames on cust_key (128 columns)
                     -> delta features (85 columns) -> impute
model_scoring_rfc_shap.py   StringIndexer + VectorAssembler -> RandomForestClassificationModel -> risk buckets
                            -> SHAP (pandas, 8 batches on the driver, ~2 h)

DESTINATION 1  synth_mart.cust_retention_scoring     FINAL TABLE, partitioned by business_date
DESTINATION 2  synth_mart.cust_retention_score_shap  top-3 reason codes
DESTINATION 3  synth_mart.cust_retention_score       daily copy for the CRM extract (createtables.py)
```

A full run takes 6-9 hours on 300 GB / 50 vcpu. The two big builder outputs are written to
`/tables/SYNTH_MART/RETAIN/STAGE/FD_RET_{TXN,REV}_<date>` so a failure in the join or SHAP step restarts from the
stage instead of rescanning ~80 billion rows. The model object (`/tables/SYNTH_MART/RETAIN/ModelObj/...`) is
trained in the full repository; this cut only scores.

## Layout

| path | what |
|---|---|
| `src/synthmart/retention_model/` | `preprocess` (source reads), `features` (builders), `delta_features`, `scoring_dataset`, `model_scoring_rfc_shap`, `createtables`, `utils`, `spark_model_config` (column contract), `scoreschema.yml`, `shap_column_text_mapping.csv` |
| `src/sparkprofile/`, `src/hive_apply/`, `src/lakeio/` | platform helpers: sized SparkSession with Hive support, schema registration (prints only), yml loaders and schema-driven Hive writers, vault stub |
| `dags/retention_scoring_dag.py` | Airflow: score (Livy, 14 h timeout) then the daily-copy refresh |
| `scripts/run_retention_scoring.sh` | manual `spark-submit` rerun (prints only unless `DRY_RUN=0`) |
| `sql/hive/` | `MSCK REPAIR` after the run |
| `sql/sqlserver/` | merge procedure for the CRM / SynthIQ copy of the scores |
| `notebooks/` | post-run check (risk mix, prob1 histogram, reason coverage) |
| `retention_score_reasonableness.py` | current vs prior run: risk mix, PSI of prob1, input drift, SHAP coverage |
| `tests/` | pytest suite (local SparkSession, no Hive / Kudu / Oracle) |

## Running

```bash
make test                                   # PYTHONPATH=src pytest -q tests
python -m synthmart.retention_model.model_scoring_rfc_shap     # on the cluster
python -m synthmart.retention_model.createtables
DRY_RUN=1 scripts/run_retention_scoring.sh  # prints the spark-submit command
```

## Ground truth (for migration-assessment tools)

| file | what |
|---|---|
| `synthetic_table_catalog.csv` | every table the code reads or writes: columns, partitions, storage, location, sizes |
| `expected_findings.json`, `fixture_manifest.csv` | one finding per migration-relevant construct (Hive table refs, dynamic SQL, cache / collect, Python UDFs, Kudu, JDBC, HDFS paths, ...) with POSITIVE / NEGATIVE outcome; match on file + category + line +/-2 |
| `synthetic_lineage.csv` | job -> input object -> output object, with the upstream file |
| `DATA_DEPENDENCIES_INVENTORY.csv` / `.md` | per source table: consuming job and downstream data products |

Language mix (GitHub linguist): Python 97.3%, Jupyter Notebook 1.7%, TSQL 0.5%, Shell 0.3%, HiveQL 0.1%,
Makefile 0.1%.
