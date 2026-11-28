# ADR-001: External Parquet tables for the core and feature layers

| | |
|---|---|
| Status | Accepted (implemented in release 2.6.0) |
| Date | 2021-01-18 |
| Deciders | DZE, JDO, RBW, TNG (Retail Data Engineering); Data Platform team consulted |
| Ticket | RDE-1015 (CDH 6.3 upgrade) |
| Supersedes | - |
| Related | ADR-002, ADR-003, `sql/ddl/core/*.hql`, `sql/ddl/features/300_feature_tables.hql`, `common/table_registry.py` |

## Context

Until the end of 2020 every table of the data mart was a **managed** Hive table under
`/user/hive/warehouse/<db>.db/`, created from the CDH 5.16 cluster. The upgrade to CDH 6.3 (Hive 2.1,
Spark 2.4 parcel) forced us to revisit that:

* **Accidental data loss.** Twice in 2020 a `DROP TABLE` (once from a DDL deploy script, once by hand
  during an incident) deleted months of fact data together with the definition. Rebuilding
  `fact_sales_line` from staging was impossible for dates older than the 120-day stage retention.
* **Metastore rebuilds.** The upgrade plan included exporting and re-importing the metastore. With
  managed tables the data directory is owned by the metastore entry; any mistake in the re-import
  risked the data.
* **Spark writers.** The core layer is written by Spark (`insertInto` with dynamic partition
  overwrite). Spark 2.4 writes managed and external Parquet tables the same way, but Hive 2.1 on
  CDH 6.3 treats managed tables as candidates for ACID / transactional defaults in future upgrades,
  which Spark 2.4 cannot write.
* **Sharing with other teams.** Customer Data Science and Finance read the core facts from their own
  Spark and Impala jobs. A stable, documented HDFS location (`/data/synthmart/warehouse/core/<table>`)
  is easier to grant (HDFS ACLs + Sentry) and to reason about than the warehouse directory.
* **Retention.** Partition retention in the warehouse relied on `DROP PARTITION` deleting data. We
  wanted the purge to be an explicit, logged step.

## Decision

1. All tables of `synth_core` and (from RDE-977) `synth_features` are **EXTERNAL**, stored as
   **Parquet with snappy compression**, at `/data/synthmart/warehouse/<layer>/<table>/`.
   `synth_audit` follows the same rule under `/data/synthmart/audit/<table>/` (RDE-1432).
2. `synth_raw` stays external over the landed files (`/data/synthmart/raw/<feed>/`).
3. `synth_stage` and `synth_mart` stay **managed** Parquet: stage data can always be re-created from
   raw, and the marts are re-derivable and served through Impala, where managed tables keep `COMPUTE
   STATS` and HDFS caching simple (ADR-003). Stage tables get `auto.purge=true` so overwrites do not
   fill the trash (RDE-1601).
4. The physical facts (external flag, format, partitioning, bucketing, location) are registered in
   `common/table_registry.py` (`TABLE_METADATA`) and checked against the DDL by
   `tests/sql/test_sql_ddl_catalog.py`.
5. Partition retention is a two-step process: `sql/maintenance/drop_expired_partitions.hql` drops
   metastore partitions, then `run_maintenance.py --action purge_partitions` deletes the directories
   of external partitions and logs what it removed.
6. Spark writes with `spark.sql.parquet.writeLegacyFormat=true` so decimals stay readable by Hive 2.1
   and Impala 3.2.

## Consequences

Positive:

* A `DROP TABLE` or a metastore rebuild never deletes core data; the table is re-created from
  `sql/ddl` and partitions re-registered (`MSCK REPAIR` / `RegisterRawPartitionsJob` style).
* Other teams get a stable path contract; Sentry / HDFS ACL grants are per directory.
* The upgrade itself became a metadata exercise: data was moved once with `hdfs dfs -mv`, tables were
  recreated as external over it.

Negative / accepted costs:

* Two places own a table: the metastore entry and the directory. Dropped partitions leave
  directories behind until `purge_partitions` runs; partitions written outside Hive are invisible until
  registered.
* `DROP PARTITION` no longer frees space, which surprised people more than once; documented in
  `drop_expired_partitions.hql` and the data model page.
* Hive statistics are not maintained automatically for external tables; Impala `COMPUTE INCREMENTAL
  STATS` runs from `config/impala/refresh_tables.txt` (RDE-1840).
* Bucketed definitions (e.g. `dim_customer`) are not honoured by the Spark writers (see ADR-002 and
  the data model page).
* Column order in the DDL became a hard contract because Spark writes positionally; columns may only
  be appended (`ALTER TABLE ... ADD COLUMNS`), never inserted in the middle. RDE-1316 (adding
  `dim_customer.is_deleted` ahead of `load_ts`) is the example of what happens otherwise: older files
  read the column as NULL.

## Alternatives considered

* **Keep managed tables and protect them with Sentry.** Rejected: protects against people, not against
  DDL scripts, and does not help the metastore re-import.
* **ORC for core.** Rejected for now: Impala 3.2 on CDH 6.3 has limited ORC support, and the Spark /
  pandas tooling of the analysts is Parquet based. ORC is used only where Hive ACID requires it
  (`synth_audit.sla_breach_log`).
* **Kudu for the facts.** Evaluated with the platform team for the late-arriving updates; rejected
  because of the operational cost of a new service and the 20B-row history volume.
