-- =====================================================================================================================
-- sql/views/v_exec_kpi_latest.sql                                                         (Impala 3.2, impala-shell)
--
-- Executive KPI scorecard of the most recent report date in exec_kpi_dashboard.
-- Created through impala-shell: the view text is Impala SQL, do not query it from Hive.
--
--   impala-shell -i impalad-lb.cdh.synthmart.example:21000 -k --ssl -f sql/views/v_exec_kpi_latest.sql
--
-- kpi_detail (MAP<STRING,STRING>) is not part of the view: Impala cannot return complex types in a select list.
-- reporting/exec_dashboard_export.py reads the detail map from synth_mart.exec_kpi_dashboard through Spark.
-- status_sort orders RED before AMBER before GREEN for the dashboard tiles.
--
-- Readers: reporting/exec_dashboard_export.py
--
-- Change history
--   2021-05-24  ORF  RDE-1201  first version
--   2022-02-28  ORF  RDE-1614  status_sort for the Tableau tile ordering
--   2024-01-08  ORF  RDE-2388  kpi_detail added to the table, kept out of the view (complex type)
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_mart.v_exec_kpi_latest;

CREATE VIEW synth_mart.v_exec_kpi_latest (
    kpi_group                   COMMENT 'KPI group, for example SALES, MARGIN, CUSTOMER or INVENTORY',
    kpi_name                    COMMENT 'KPI code',
    region_cd                   COMMENT 'Region code, ALL for the chain total',
    channel                     COMMENT 'Sales channel, ALL for the channel total',
    kpi_value                   COMMENT 'KPI value of the latest report date',
    kpi_value_ly                COMMENT 'KPI value of the comparable date last year',
    kpi_target                  COMMENT 'Target from business.kpi_targets',
    variance_to_target_pct      COMMENT 'Variance against target in percent',
    yoy_change_pct              COMMENT 'Change against last year in percent',
    status_rag                  COMMENT 'Status against target: GREEN, AMBER or RED',
    status_sort                 COMMENT 'Sort key of status_rag: 1 RED, 2 AMBER, 3 GREEN, 9 unknown',
    load_ts                     COMMENT 'Time the KPI row was written',
    report_dt                   COMMENT 'Report date (YYYY-MM-DD), the latest loaded'
)
COMMENT 'Executive KPI scorecard of the latest report date (Impala view)'
AS
SELECT
    k.kpi_group,
    k.kpi_name,
    k.region_cd,
    k.channel,
    k.kpi_value,
    k.kpi_value_ly,
    k.kpi_target,
    k.variance_to_target_pct,
    k.yoy_change_pct,
    k.status_rag,
    CASE k.status_rag
        WHEN 'RED' THEN 1
        WHEN 'AMBER' THEN 2
        WHEN 'GREEN' THEN 3
        ELSE 9
    END,
    k.load_ts,
    k.report_dt
FROM synth_mart.exec_kpi_dashboard k
WHERE k.report_dt = (
    SELECT MAX(report_dt)
    FROM synth_mart.exec_kpi_dashboard
);
