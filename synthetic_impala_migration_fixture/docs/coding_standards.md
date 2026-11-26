# Coding standards

- Python 3.6-compatible syntax for everything under `src/synthmart/` except `legacy/`.
- Use `from pyspark.sql import functions as F`; avoid `import *`.
- Table names come from `synthmart.common.table_names`; never hard-code `schema.table` strings in jobs.
- HDFS paths come from `synthmart.common.paths`.
- Jobs must be idempotent for a given `--run-date`: overwrite partitions, never append blindly.
- Keep driver-side work small. Prefer aggregations over `collect()`; use `toPandas()` only on
  aggregated results.
- Seed every random operation (`sample`, `randomSplit`, `rand`) so reruns are reproducible.
- Build SQL from templates in `sql/` with `common.sql_templates.render`, not string concatenation.
- No real credentials anywhere. Placeholders are `CHANGE_ME`; real values come from the scheduler
  environment.

## Local development

You do not need spark-submit to run unit tests: `make test` runs pytest with a local Spark session,
and pure-Python tests run without Spark at all. The phrase "spark-submit" in this document is
documentation only; the actual wrapper used on the cluster is described in the runbook.

## Reviews

Every PR touching `sql/ddl/` must update `synthetic_table_catalog.csv` and the data dictionary.
