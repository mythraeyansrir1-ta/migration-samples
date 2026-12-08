# Local T2 validation reports

Local T2 (`cld2snp run-t2-validation`) runs a step's job unchanged on both sides, on the same generated input, and
compares every table it writes after each run date:

- **Cloudera side:** PySpark 2.4 in local mode with a Hive metastore.
- **Migrated side:** Snowpark local testing, with SQL on DuckDB and stages emulated in local folders.

Each report covers three run dates: 2025-07-01, 2025-07-02, and a rerun of 2025-07-01. Open `index.html`, or a
step's `report.html`. Each step folder also has its plan, input data, delivered files, both sides' outputs and
every job log.

## cloudera_store_analytics

| Report | Step | Result |
|---|---|---|
| [S021](cloudera_store_analytics/S021/report.html) | `stg_inventory_snapshot_load` (SQL step: HiveQL on Spark, migrated SQL on DuckDB) | **3/3 match**: 19 / 38 / 38 rows; the other rows are rejected for the same reasons on both sides. `load_ts` (CURRENT_TIMESTAMP) is not compared. |
| [S018](cloudera_store_analytics/S018/report.html) | `customer_cdc_ingest` (CDC file + control file delivered to HDFS and to the stage) | **0/3, differs**: the migrated job rejects all 30 records as INVALID_CDC_TS and fails its 1% reject limit. |
| [S018, whole-second cdc_ts](cloudera_store_analytics/S018-whole-second-cdc_ts/report.html) | the same run, `cdc_ts` without milliseconds | **3/3 match**: 30 / 60 / 60 rows, every value equal by (customer_ref, ingest_dt). |

**Why S018 differs.** `cdc_ts` arrives as `yyyy-MM-dd HH:mm:ss.SSS` (the table's DDL).

- The Cloudera job checks it with `to_timestamp(cdc_ts, "yyyy-MM-dd HH:mm:ss")`. Spark 2.4 parses leniently and
  accepts the milliseconds.
- The migrated job uses `TRY_TO_TIMESTAMP_NTZ(cdc_ts, 'YYYY-MM-DD HH24:MI:SS')`, which rejects them.

The whole-second run shows this check is the only difference. This was found on Snowpark local testing: confirm it
on a Snowflake account.

Both sides ran the code as migrated: neither the source nor the migrated code was changed for these runs.
