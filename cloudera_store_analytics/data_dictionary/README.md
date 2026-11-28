# Data dictionary

Table- and column-level documentation for the SynthMart Retail Analytics Data Mart.

| Schema | Tables | Views | Description |
|---|---|---|---|
| [`synth_raw`](synth_raw.md) | 12 | 0 | Raw landing layer |
| [`synth_stage`](synth_stage.md) | 14 | 0 | Staging layer |
| [`synth_core`](synth_core.md) | 13 | 4 | Conformed core layer |
| [`synth_features`](synth_features.md) | 7 | 1 | Feature layer |
| [`synth_mart`](synth_mart.md) | 10 | 2 | Mart layer |
| [`synth_audit`](synth_audit.md) | 4 | 1 | Audit layer |

See [`business_glossary.md`](business_glossary.md) for business terms, `synthetic_table_catalog.csv` (repository root) for a machine-readable version of this information and `synthetic_lineage.csv` for job-level lineage.

## Conventions

* Partition columns hold ISO dates as strings (`YYYY-MM-DD`) except `snapshot_month` (`YYYY-MM`), `fiscal_period_id` (`FY2023P12`) and `period_id` (fiscal period id).
* Monetary amounts are `DECIMAL(18,2)` in transaction currency unless the column ends in `_usd`.
* Surrogate keys (`*_sk`) are `BIGINT`; `-1` marks an unknown member (late-arriving or unmatched dimension row).
* `load_ts` is the UTC timestamp of the job run that wrote the row.
* Raw tables keep every business column as `STRING`, exactly as delivered.
