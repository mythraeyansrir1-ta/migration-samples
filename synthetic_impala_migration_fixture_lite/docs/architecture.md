# minimart architecture

Fictional, synthetic system description. Hostnames end in `.invalid`; nothing here is real.

## Platform

- CDH 6-era cluster: HDFS (nameservice `minins`), YARN, Hive 2 metastore + HiveServer2, Impala 3, Oozie 5.
- Spark 2.4 jobs are written in PySpark and packaged as `dist/minimart.zip` (`make package`), shipped with `--py-files`.
- Kerberos everywhere: jobs authenticate with a service keytab (`kinit -kt`), Oozie uses `hcat`/`hive2` credentials.

## Daily flow (`dags/coord_daily.xml` -> `dags/wf_daily.xml`)

1. `scripts/ops_checks.sh landing-check` waits for `_SUCCESS` under `/data/landing/<feed>/load_dt=...`.
2. `ingestion/jdbc_pull_reference.py` copies merchant/product reference rows from the ops database into
   `/data/landing/merchant_ref` and `/data/landing/product_ref`.
3. In parallel:
   - `ingestion/load_transactions.py` parses pipe-delimited batches with RDDs into `synth_stage.txn_events_stg`;
   - `ingestion/load_customers_accounts.py` stages accounts, profiles, contacts, vendor risk and Avro loan applications;
   - `sql/staging/stg_reference_load.hql` stages merchant and product reference data.
4. `data_engineering/build_core.py` maintains the SCD2 dimensions, type-1 dimensions, facts and the daily snapshot.
5. `features/risk_features.py` -> `scoring/batch_score.py` -> `analytics/marts.py`.
6. `monitoring/dq_audit.py` writes check outcomes and closes batches in the ACID `synth_audit.batch_ctrl` via beeline.
7. `scripts/ops_checks.sh refresh` runs Impala `REFRESH` / `COMPUTE INCREMENTAL STATS` on the marts.

## Month end (`dags/wf_monthly.xml`)

`sql/marts/mart_monthly_impala.sql` (Impala), `sql/maintenance/maintenance.hql` (Hive), then
`reporting/exports.py` through `scripts/spark_submit_job.sh`.

## Known technical debt

- `src/legacy/old_txn_job.py` is Python 2.7 / HiveContext and still used for replays.
- Spark cannot write the ACID control table, so batch control goes through beeline `MERGE`.
- `synth_mart.m_customer_summary` is dropped and recreated by Impala CTAS every month end.
- Loan applications are read with the `com.databricks.spark.avro` format name.
