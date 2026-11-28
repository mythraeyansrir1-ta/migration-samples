# ADR-003: Impala as the serving engine for the reporting marts

| | |
|---|---|
| Status | Accepted (implemented in releases 2.8.0 - 2.9.0) |
| Date | 2021-05-17 |
| Deciders | ORF, HVL, DZE (Retail Data Engineering); Retail BI and Data Platform consulted |
| Ticket | RDE-1201 (exec KPI dashboard), RDE-1210, RDE-1228 |
| Related | ADR-001, `config/impala/refresh_tables.txt`, `scripts/impala_refresh.sh`, `common/impala_utils.py`, `sql/maintenance/invalidate_refresh_impala.sql`, `sql/maintenance/compute_stats_impala.sql` |

## Context

Until 2021 the BI tools (Tableau, the store operations portal) queried `synth_mart` through
HiveServer2. With the executive KPI dashboard (RDE-1201) and the move of the daily flash report to
self-service, the access pattern changed:

* many small, interactive queries (tile refreshes, filters by region / store / category) during
  business hours, hundreds of users at 07:00 Eastern;
* HiveServer2 queries on MapReduce / Hive-on-Spark took 20-90 seconds each and competed with the
  overnight ETL in the same queues when the nightly run was late;
* the marts are small compared with the core facts (daily partitions of thousands to a few million
  rows) and are written once per night;
* Impala was already part of the CDH 6.3 cluster and used by Finance for ad-hoc work.

The writers are Spark jobs and HiveQL files. Neither notifies Impala's catalog, so whatever we chose
had to deal with metadata freshness.

## Decision

1. **Impala serves the reporting marts.** BI tools connect to `impalad-lb.cdh.synthmart.example`
   (request pool `root.synthmart.reporting`). Hive / Spark remain the only **writers**; Impala never
   writes to the data mart.
2. Tables served this way are tagged `synthmart.serving=impala` in the DDL: `daily_store_sales`,
   `weekly_category_performance`, `inventory_health`, `margin_summary`, `exec_kpi_dashboard`. Other
   marts and selected core tables are refreshed for ad-hoc use.
3. **Metadata freshness is part of the pipeline**: `scripts/impala_refresh.sh` runs at the end of
   `wf_stage_core_daily` and `wf_marts_reporting_daily`, executing the entries of
   `config/impala/refresh_tables.txt` (`refresh`, `invalidate`, `compute_stats`,
   `compute_incremental_stats`) in a single impala-shell session, then
   `sql/maintenance/invalidate_refresh_impala.sql` for partition-level refreshes (RDE-1228). Jobs with
   `impala.refresh_after_write` also refresh their own outputs through `common/impala_utils.py`.
   A refresh failure is reported but does not fail the ETL (`fail_on_refresh_error: false`).
4. **Statistics**: `COMPUTE INCREMENTAL STATS` for the large partitioned tables monthly
   (`impala_refresh.sh --compute-stats`, `sql/maintenance/compute_stats_impala.sql`), sampled stats
   with extrapolation on the biggest facts (RDE-2455). The hottest marts are cached in an HDFS cache
   pool (RDE-1210).
5. Two views are defined in Impala dialect for the BI layer: `synth_mart.v_exec_kpi_latest` and
   `synth_mart.v_store_sales_wow` (`.sql` files under `sql/views/`). Report queries that run on Impala
   live in `sql/marts/impala_daily_flash_sales.sql` and `sql/marts/impala_inventory_exceptions.sql`,
   rendered with `${hivevar:run_dt}` by the report jobs.
6. Mart column types are restricted to what Impala 3.2 handles well; complex types stay out of the
   serving views (e.g. `exec_kpi_dashboard.kpi_detail` is in the table but not in `v_exec_kpi_latest`,
   RDE-2388).

## Consequences

Positive:

* Dashboard tile queries dropped to sub-second / low-second latency; the 07:00 Eastern peak no longer
  touches the ETL queues.
* BI load is isolated in its own request pool and YARN queue.
* Finance and Retail BI use one engine for ad-hoc and dashboards.

Negative / accepted costs:

* Every new mart, column or partition scheme needs an entry in `refresh_tables.txt`; forgetting it
  shows up as "yesterday's numbers" in the dashboard, the most common morning ticket.
* Two SQL dialects in the repository: Impala views cannot be expanded by Spark, so Spark jobs read the
  base tables (`ExecDashboardExportJob` reads `kpi_detail` from the table, not the view).
* DDL deploys need `impala_refresh.sh --invalidate-only` afterwards.
* Parquet files written by Spark must stay Impala-compatible (`writeLegacyFormat=true`, decimals,
  no nested types in served columns).
* Impala does not read the ACID audit table; the SLA breach log is reported through beeline.

## Alternatives considered

* **HiveServer2 with LLAP.** Not available on CDH 6.3.
* **Copy the marts into the reporting PostgreSQL database.** Kept only for the CRM / e-commerce
  extracts that external applications need (`JdbcReportPublisherJob`, `ScorePublishJob`); rejected for
  BI because of duplicated storage and a second load path for every mart.
* **Tableau extracts only.** Used for the executive dashboard (`TableauExtractRefreshJob`) on top of
  Impala, but not sufficient for the store-level self-service queries.
