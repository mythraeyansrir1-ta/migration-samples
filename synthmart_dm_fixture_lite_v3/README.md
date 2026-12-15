# synthmart

SynthMart data-mart jobs on the Cloudera cluster (Hive + Spark on YARN): raw-to-core loads, monthly
features, the attrition model (train, score, SHAP reason codes, monitoring) and the IQ loads that push mart
tables to the SQL Server reporting database.

> **Fixture notice.** This repository is fully synthetic. Every name, table, host and number is invented.
> Hosts end in `.invalid`, credentials are `CHANGE_ME` placeholders, and nothing connects anywhere: shell,
> JDBC and stored-procedure calls only print unless `DRY_RUN=0`. It is the *lite* edition of
> `synthmart_dm_fixture`: the same pipeline, tables and coding style folded into far fewer, larger files,
> for testing PySpark-to-target migration tooling.
>
> **v3** adds a dependency the migration cannot resolve from the code alone: in prod, core banking sends
> `cust_id` encrypted, and the jobs decrypt it with the platform team's Hive Java UDF, whose AES key sits in a
> Hadoop credential keystore (see [Protected customer ids](#protected-customer-ids)).

## Pipeline

```
SYNTH_RAW (landing) --> data_engineering.pipeline_loads --> SYNTH_STAGE, SYNTH_CORE
  --> features.feature_builders (credit, deposit, revenue, txn, digital) --> SYNTH_FEATURES + parquet
  --> features.customer_360 --> ftr_customer_360 + C360 parquet
  --> ml_model.build_model_input --> ftr_model_input / ftr_delta_features + MODEL_INPUT, DELTA parquet
  --> ml_model.train_attrition_model --> /tables/SYNTH_MART/ATTRITION/ModelObj/*, models/attrition_rf_v3.pkl
  --> ml_model.score_attrition --> mart_attrition_scores, mart_score_history, mart_shap_explanations
  --> ml_model.monitoring --> aud_model_metrics, aud_psi_csi, aud_drift_profiles
  --> iq_pipelines.build_customer_summary --> mart_customer_summary
  --> iq_pipelines.run_iq_loads --> mart_rm_book, aud_job_runs, SQL Server dbo.IQ_* tables
```

Parquet areas follow `/tables/<data_mart_name>/<AREA>/FD_<AREA>_<run_date>/<period>.parquet`.

## Layout

| Path | What |
|---|---|
| `src/synthmart/data_engineering/` | `pipeline_loads.py` (stage, core dims, daily balances, monthly rollups), `utils.py` (SQL Server / Oracle JDBC, stored procs, dates), `secure_ids.py` (decryption of the encrypted customer ids) |
| `src/synthmart/features/` | `feature_builders.py`, `customer_360.py` |
| `src/synthmart/ml_model/` | `config.py`, `ml_utils.py`, `build_model_input.py`, `train_attrition_model.py`, `score_attrition.py`, `monitoring.py` |
| `src/synthmart/iq_pipelines/` | `schema_constants.py`, `build_customer_summary.py`, `run_iq_loads.py` |
| `src/sparkprofile.py`, `src/lakeio.py`, `src/hive_apply.py` | Spark session sizing, data-lake IO (config, catalog schemas, secrets, Hive/parquet writers), schema registration |
| `r2_style_reasonableness_test.py` | ad-hoc score/feature reasonableness checks vs the prior run |
| `dags/` | Airflow DAG submitting the monthly model jobs through Livy |
| `scripts/` | `spark_submit_job.sh`, `run_job.sh` wrappers |
| `sql/` | Hive DDL for every table, partition repair / Impala refresh |
| `legacy/` | one old Python 2 extract kept for reference (not packaged, see `python2_only_files.txt`) |
| `Jupyter_Notebooks/` | model development and SHAP notebooks |
| `tests/` | unit tests (Spark tests skip without a JVM) |

## Running

```bash
make dev                                   # editable install + dev requirements
make test                                  # pytest --cov=src/synthmart
scripts/run_job.sh synthmart.data_engineering.pipeline_loads --stage all
scripts/spark_submit_job.sh ml_model/train_attrition_model --job spark
DRY_RUN=0 scripts/run_job.sh synthmart.iq_pipelines.run_iq_loads --job all   # really loads SQL Server
```

Environment comes from `config/env.sh` (`SQL_ENVIRONMENT`, `DRY_RUN`, `PYTHONPATH=src`) and
`config/<env>.yaml` (hosts, data mart name, vault folder).

## Protected customer ids

In prod, `SYNTH_RAW.raw_customer_master` and `SYNTH_RAW.raw_rm_assignment` carry `cust_id` encrypted at source:
`base64(iv + AES-256-CBC(cust_id))`, PKCS7 padding, a fresh IV per row. The same customer gets a different token
every day, so the stage loads decrypt before the dedup (`row_number() OVER (PARTITION BY <decrypted id>)`) and
before any join.

| Piece | Where | Owned by |
|---|---|---|
| `synth_decrypt_id` Hive UDF (`com.synthcorp.hive.udf.DecryptId`) | `hdfs://synthns/user/hive/udfs/synth-crypto-udf-2.1.jar` | platform team |
| AES key | Hadoop credential keystore `credential_provider` (jceks on HDFS), alias `ids_key_alias` (`config/prod.yaml`) | security team, rotated yearly |
| Python fallback (local docker, tests) | `secure_ids.decrypt_value` / `decrypt_ids` (pycryptodome), key = sha256 of the vault passphrase `synth_ids_key` | this repo |
| Switch | `ids_encrypted` in `config/<env>.yaml` (prod true, dev false); `SYNTH_IDS_ENCRYPTED=0/1` overrides | |

`secure_ids.prepare(spark)` registers the Hive UDF, or the Python fallback under the same name where the jar
cannot load; `secure_ids.id_expr("cust_id")` gives the column as SQL must use it. The key never appears in the
code. A migration has to choose how the target decrypts (a function the security team provides, a built-in
decrypt with the key in a secret store, an external service, or ids decrypted upstream): nothing in the
repository can supply the key.

## Ground truth for migration testing

| File | Content |
|---|---|
| `synthetic_table_catalog.csv`, `DATA_DICTIONARY.md` | every table the code touches: columns, types, partitions, storage, location, writer |
| `synthetic_lineage.csv` | per job: input/output tables and paths, upstream jobs, external sources |
| `fixture_manifest.csv`, `expected_findings.json` | one row per migration-relevant construct (file, line, category, POSITIVE/NEGATIVE) with per-category counts and counting rules, for precision/recall scoring |

`protected_values` (v3) counts the cipher import, cipher constructions, the decrypt UDF registrations and the two places
the stage loads decrypt `cust_id`; hashing for key derivation and the masking UDF are its NEGATIVE cases.
