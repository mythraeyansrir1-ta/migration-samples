-- =====================================================================================================================
-- sql/views/v_dq_failures_recent.hql
--
-- Failed and errored data quality checks of the last 7 days (dq_check_results status FAIL or ERROR).
-- The window is computed at query time against current_date, so the view always shows a rolling week.
-- date_sub() returns DATE on Hive 2.1, it is cast back to STRING so the comparison stays a string comparison on
-- the check_dt partition column and prunes partitions.
-- severity_rank and failed_pct save the audit report from repeating the same CASE and division in every query.
--
-- Readers: monitoring/audit_report.py
--
-- Change history
--   2021-03-15  PQS  RDE-1102  first version (FAIL only)
--   2021-11-15  PQS  RDE-1468  ERROR results included, rules that cannot run are as bad as failing ones
--   2022-07-04  ORF  RDE-1752  severity_rank and failed_pct for the audit report ordering
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_audit.v_dq_failures_recent;

CREATE VIEW synth_audit.v_dq_failures_recent (
    check_id                    COMMENT 'Unique id of the check result',
    run_id                      COMMENT 'Run id of the job that executed the check',
    rule_id                     COMMENT 'Rule id from config/dq_rules.yaml',
    rule_type                   COMMENT 'Rule type',
    table_name                  COMMENT 'Checked table',
    column_name                 COMMENT 'Checked column, null for table level rules',
    severity                    COMMENT 'Rule severity: INFO, WARN or CRITICAL',
    severity_rank               COMMENT 'Sort key of severity: 1 CRITICAL, 2 WARN, 3 INFO, 9 unknown',
    status                      COMMENT 'Result: FAIL or ERROR',
    observed_value              COMMENT 'Measured value',
    threshold_value             COMMENT 'Threshold the observed value was compared with',
    failed_row_count            COMMENT 'Rows violating the rule',
    total_row_count             COMMENT 'Rows checked',
    failed_pct                  COMMENT 'failed_row_count over total_row_count in percent',
    sample_failures             COMMENT 'Sample of offending values or keys',
    details                     COMMENT 'Rule specific details',
    checked_ts                  COMMENT 'Time the check ran',
    check_dt                    COMMENT 'Business date the check ran for (YYYY-MM-DD)'
)
COMMENT 'Data quality checks with status FAIL or ERROR during the last 7 days'
AS
SELECT
    r.check_id,
    r.run_id,
    r.rule_id,
    r.rule_type,
    r.table_name,
    r.column_name,
    r.severity,
    CASE r.severity
        WHEN 'CRITICAL' THEN 1
        WHEN 'WARN' THEN 2
        WHEN 'INFO' THEN 3
        ELSE 9
    END AS severity_rank,
    r.status,
    r.observed_value,
    r.threshold_value,
    r.failed_row_count,
    r.total_row_count,
    CASE
        WHEN r.total_row_count IS NULL OR r.total_row_count = 0 THEN NULL
        ELSE round(r.failed_row_count * 100.0 / r.total_row_count, 4)
    END AS failed_pct,
    r.sample_failures,
    r.details,
    r.checked_ts,
    r.check_dt
FROM synth_audit.dq_check_results r
WHERE r.check_dt >= CAST(date_sub(current_date, 7) AS STRING)
  AND r.status IN ('FAIL', 'ERROR');
