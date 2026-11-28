-- =====================================================================================================
-- mart_demand_forecast_accuracy.hql
--
-- Forecast accuracy KPI rows: MAPE, WMAPE, bias and interval coverage of the demand forecast against actual
-- weekly units, by region and by region x category. A single SELECT, run by analytics/exec_kpi_builder.py
-- (ExecKpiBuildJob) through SqlRunner.query_file() and unioned with marts/mart_exec_kpi_dashboard.hql,
-- so the output has exactly the same columns:
--   kpi_group (FORECAST | FORECAST_CATEGORY), kpi_name, region_cd, channel, kpi_value, kpi_value_ly, kpi_detail
-- FORECAST rows carry the target key forecast_mape_pct (business.kpi_targets). FORECAST_CATEGORY rows have
-- the category in kpi_detail['category_cd'] and are shown in the dashboard drill-down only.
-- Spark SQL 2.4 and Hive 2.1 syntax only (debugging with beeline).
--
-- Sources : synth_mart.demand_forecast (scoring/demand_forecast_scoring.py), synth_core.fact_sales_line,
--           synth_core.dim_date, synth_core.v_product_current, synth_core.dim_store
--
-- Evaluation rules (agreed with Supply Chain Planning, RDE-1702):
--   * the 4 complete fiscal weeks before the week of report_dt are evaluated
--   * horizon 1 only: the forecast made in the week before the target week, the one replenishment used.
--     If a run was repeated, the latest forecast_run_dt for the key wins.
--   * actual units = sale lines minus return lines of the sku at the store in the target week
--   * MAPE skips sku-store-weeks with no actual sales and caps a single APE at 200 % so a slow mover that
--     sold 1 instead of 5 does not dominate. WMAPE = sum |error| / sum actual (no cap). Bias is
--     (forecast - actual) / actual, positive = over-forecast.
--   * interval coverage = share of sku-store-weeks whose actual lies in [forecast_lower, forecast_upper]
--   * forecast coverage = share of actual units sold by a sku-store that had a forecast at all
--   * kpi_value_ly: the same metric over the 4 weeks before the evaluated ones (trend), not last year
--
-- Parameters (hivevar):
--   report_dt : business date the dashboard is built for, YYYY-MM-DD
--
-- Change history:
--   2021-09-07  RDE-1340  DL   initial version (MAPE by category, separate CSV export)
--   2022-08-02  RDE-1702  DL   horizon-1 only, APE cap, WMAPE and bias, KPI row shape for ExecKpiBuildJob
--   2023-06-20  RDE-1985  HW   interval coverage and forecast coverage, prior 4 weeks as trend value
-- =====================================================================================================

WITH report_week AS (
    SELECT d.week_start_date
    FROM synth_core.dim_date d
    WHERE d.calendar_date = CAST('${hivevar:report_dt}' AS DATE)
),

eval_weeks AS (
    -- 8 complete weeks: 1-4 weeks back are evaluated (CUR), 5-8 back give the trend value (PRV)
    SELECT
        date_format(d.calendar_date, 'yyyy-MM-dd')                   AS sale_dt,
        date_format(d.week_start_date, 'yyyy-MM-dd')                 AS week_start_dt,
        CASE WHEN d.week_start_date >= date_sub(rw.week_start_date, 28) THEN 'CUR' ELSE 'PRV' END AS window_cd
    FROM synth_core.dim_date d
    CROSS JOIN report_week rw
    WHERE d.week_start_date >= date_sub(rw.week_start_date, 56)
      AND d.week_start_date <= date_sub(rw.week_start_date, 7)
),

actual_weekly AS (
    SELECT
        f.sku_id,
        f.store_id,
        w.week_start_dt,
        w.window_cd,
        sum(CASE WHEN f.is_return THEN -abs(f.qty) ELSE f.qty END)   AS actual_units
    FROM synth_core.fact_sales_line f
    JOIN eval_weeks w
      ON (f.sale_dt = w.sale_dt)
    WHERE f.sale_dt >= date_sub('${hivevar:report_dt}', 70)
      AND f.sale_dt <= '${hivevar:report_dt}'
    GROUP BY f.sku_id, f.store_id, w.week_start_dt, w.window_cd
),

forecast_h1 AS (
    SELECT
        x.sku_id,
        x.store_id,
        x.forecast_week_start_dt,
        x.forecast_units,
        x.forecast_lower,
        x.forecast_upper,
        x.model_version
    FROM (
        SELECT
            df.sku_id,
            df.store_id,
            df.forecast_week_start_dt,
            df.forecast_units,
            df.forecast_lower,
            df.forecast_upper,
            df.model_version,
            ROW_NUMBER() OVER (
                PARTITION BY df.sku_id, df.store_id, df.forecast_week_start_dt
                ORDER BY df.forecast_run_dt DESC
            )                                                        AS run_rank
        FROM synth_mart.demand_forecast df
        WHERE df.forecast_run_dt >= date_sub('${hivevar:report_dt}', 77)
          AND df.forecast_run_dt <= '${hivevar:report_dt}'
          AND df.horizon_week = 1
    ) x
    WHERE x.run_rank = 1
),

paired AS (
    SELECT /*+ MAPJOIN(p, st) */
        coalesce(st.region_cd, 'UNK')                                AS region_cd,
        coalesce(p.category_cd, 'C0000')                             AS category_cd,
        a.window_cd,
        a.actual_units,
        fc.forecast_units,
        fc.forecast_lower,
        fc.forecast_upper,
        CASE WHEN fc.sku_id IS NULL THEN 0 ELSE 1 END                AS has_forecast,
        CASE WHEN fc.sku_id IS NOT NULL AND a.actual_units > 0
             THEN least(abs(fc.forecast_units - a.actual_units) / a.actual_units, 2.0) END AS ape,
        CASE WHEN fc.sku_id IS NOT NULL THEN abs(fc.forecast_units - a.actual_units) END AS abs_error,
        CASE WHEN fc.sku_id IS NOT NULL
             THEN CASE WHEN a.actual_units >= fc.forecast_lower AND a.actual_units <= fc.forecast_upper THEN 1 ELSE 0 END
        END                                                          AS in_interval
    FROM actual_weekly a
    LEFT OUTER JOIN forecast_h1 fc
      ON (fc.sku_id = a.sku_id AND fc.store_id = a.store_id AND fc.forecast_week_start_dt = a.week_start_dt)
    LEFT OUTER JOIN synth_core.v_product_current p
      ON (a.sku_id = p.sku_id)
    LEFT OUTER JOIN synth_core.dim_store st
      ON (a.store_id = st.store_id)
),

category_metrics AS (
    SELECT
        pr.region_cd,
        pr.category_cd,
        pr.window_cd,
        sum(pr.ape)                                                  AS ape_sum,
        count(pr.ape)                                                AS ape_cnt,
        sum(pr.abs_error)                                            AS abs_error_sum,
        sum(CASE WHEN pr.has_forecast = 1 THEN pr.actual_units ELSE 0 END) AS forecasted_actual_units,
        sum(CASE WHEN pr.has_forecast = 1 THEN pr.forecast_units ELSE 0 END) AS forecast_units,
        sum(pr.in_interval)                                          AS in_interval_cnt,
        count(pr.in_interval)                                        AS interval_cnt,
        sum(pr.actual_units)                                         AS actual_units
    FROM paired pr
    GROUP BY pr.region_cd, pr.category_cd, pr.window_cd
),

levels AS (
    SELECT 'FORECAST_CATEGORY' AS kpi_group, m.region_cd, m.category_cd, m.window_cd, m.ape_sum, m.ape_cnt,
           m.abs_error_sum, m.forecasted_actual_units, m.forecast_units, m.in_interval_cnt, m.interval_cnt,
           m.actual_units
    FROM category_metrics m
    UNION ALL
    SELECT 'FORECAST', m.region_cd, 'ALL', m.window_cd, sum(m.ape_sum), sum(m.ape_cnt), sum(m.abs_error_sum),
           sum(m.forecasted_actual_units), sum(m.forecast_units), sum(m.in_interval_cnt), sum(m.interval_cnt),
           sum(m.actual_units)
    FROM category_metrics m
    GROUP BY m.region_cd, m.window_cd
    UNION ALL
    SELECT 'FORECAST', 'ALL', 'ALL', m.window_cd, sum(m.ape_sum), sum(m.ape_cnt), sum(m.abs_error_sum),
           sum(m.forecasted_actual_units), sum(m.forecast_units), sum(m.in_interval_cnt), sum(m.interval_cnt),
           sum(m.actual_units)
    FROM category_metrics m
    GROUP BY m.window_cd
),

metric_values AS (
    SELECT
        l.kpi_group,
        l.region_cd,
        l.category_cd,
        l.window_cd,
        l.ape_cnt,
        CAST(CASE WHEN l.ape_cnt > 0 THEN l.ape_sum / l.ape_cnt * 100 END AS DOUBLE)              AS mape_pct,
        CAST(CASE WHEN l.forecasted_actual_units > 0
                  THEN l.abs_error_sum / l.forecasted_actual_units * 100 END AS DOUBLE)            AS wmape_pct,
        CAST(CASE WHEN l.forecasted_actual_units > 0
                  THEN (l.forecast_units - l.forecasted_actual_units) / l.forecasted_actual_units * 100 END
             AS DOUBLE)                                                                            AS bias_pct,
        CAST(CASE WHEN l.interval_cnt > 0 THEN l.in_interval_cnt / l.interval_cnt * 100 END AS DOUBLE) AS interval_pct,
        CAST(CASE WHEN l.actual_units > 0 THEN l.forecasted_actual_units / l.actual_units * 100 END AS DOUBLE)
                                                                                                   AS coverage_pct
    FROM levels l
),

current_vs_prior AS (
    SELECT
        cur.kpi_group,
        cur.region_cd,
        cur.category_cd,
        cur.ape_cnt,
        cur.mape_pct, prv.mape_pct AS mape_pct_prior,
        cur.wmape_pct, prv.wmape_pct AS wmape_pct_prior,
        cur.bias_pct, prv.bias_pct AS bias_pct_prior,
        cur.interval_pct, prv.interval_pct AS interval_pct_prior,
        cur.coverage_pct, prv.coverage_pct AS coverage_pct_prior
    FROM metric_values cur
    LEFT OUTER JOIN metric_values prv
      ON (prv.kpi_group = cur.kpi_group AND prv.region_cd = cur.region_cd
          AND prv.category_cd = cur.category_cd AND prv.window_cd = 'PRV')
    WHERE cur.window_cd = 'CUR'
)

SELECT
    c.kpi_group,
    k.kpi_name,
    c.region_cd,
    'ALL'                                                            AS channel,
    k.kpi_value,
    k.kpi_value_ly,
    map('source_table', 'synth_mart.demand_forecast',
        'window', 'LAST_4_WEEKS_H1',
        'as_of_dt', '${hivevar:report_dt}',
        'category_cd', c.category_cd,
        'observations', CAST(c.ape_cnt AS STRING),
        'basis', k.basis)                                            AS kpi_detail
FROM current_vs_prior c
LATERAL VIEW inline(array(
    named_struct('kpi_name', 'forecast_mape_pct', 'kpi_value', c.mape_pct, 'kpi_value_ly', c.mape_pct_prior,
                 'basis', 'mean APE capped at 200 pct, actual > 0'),
    named_struct('kpi_name', 'forecast_wmape_pct', 'kpi_value', c.wmape_pct, 'kpi_value_ly', c.wmape_pct_prior,
                 'basis', 'sum abs error / sum actual'),
    named_struct('kpi_name', 'forecast_bias_pct', 'kpi_value', c.bias_pct, 'kpi_value_ly', c.bias_pct_prior,
                 'basis', '(forecast - actual) / actual'),
    named_struct('kpi_name', 'forecast_interval_coverage_pct', 'kpi_value', c.interval_pct,
                 'kpi_value_ly', c.interval_pct_prior, 'basis', 'actual inside prediction interval'),
    named_struct('kpi_name', 'forecast_coverage_pct', 'kpi_value', c.coverage_pct,
                 'kpi_value_ly', c.coverage_pct_prior, 'basis', 'actual units with a forecast / actual units')
)) k;
