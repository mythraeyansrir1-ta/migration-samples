# Oozie schedules

Workflows and coordinators live in `dags/` and are grouped by `dags/bundle_synthmart.xml`.
Times are in the fictional cluster's local time zone.

| coordinator | workflow | frequency | waits on |
|---|---|---|---|
| `coord_ingestion_daily.xml` | `wf_ingestion_daily.xml` | daily 02:00 | `_SUCCESS` under `/data/landing/transactions/load_date=${D}` |
| `coord_core_build.xml` | `wf_core_build.xml` | daily 03:30 | ingestion done flag |
| `coord_features_scoring.xml` | `wf_features_scoring.xml` | daily 05:00 | core build done flag |
| `coord_marts_daily.xml` | `wf_marts_impala.xml` | daily 06:30 | features done flag |
| `coord_monitoring_hourly.xml` | `wf_monitoring.xml` | hourly | none |
| (bundle, monthly) | `wf_monthly_reports.xml` | 1st of month | month-end snapshot |

Action types used: `shell` (wrappers in `scripts/`), `spark` (PySpark files under `src/synthmart/`),
`hive2` (HiveQL in `sql/`), plus `email` for failure notifications to a placeholder address.

Shared properties come from `config/job.properties` and `config/coordinator.properties`.
