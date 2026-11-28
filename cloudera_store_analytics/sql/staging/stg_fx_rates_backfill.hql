-- =====================================================================================================
-- stg_fx_rates_backfill.hql
--
-- Fills calendar gaps in synth_stage.stg_fx_rates. Finance (fin.daily_fx_rates) publishes DAILY_CLOSE
-- rates on banking days only, and occasionally drops one direction of a currency pair. Fact builders
-- convert every sale_dt, so weekends, bank holidays and late publications need a rate.
--
-- Runs in two places:
--   * oozie wf_ingest_daily hive2 action after the JDBC extracts (start_dt = run date - 7, end_dt = run date)
--   * ingestion/jdbc_extracts.py FxRatesJdbcExtractJob with params backfill_gaps=true, via SqlRunner
-- so it must parse in Hive 2.1 and Spark SQL 2.4.
--
-- Source  : synth_stage.stg_fx_rates (published rows, is_carried_forward = false), synth_core.dim_date
-- Target  : synth_stage.stg_fx_rates partition rate_dt (dynamic), APPEND only
--
-- Why INSERT INTO and not INSERT OVERWRITE: only (pair, day) combinations without any row are written,
-- existing partitions are never rewritten, and Spark refuses to overwrite a table it is reading from.
-- When Finance publishes a late rate, FxRatesJdbcExtractJob overwrites that rate_dt partition with the
-- published rows, which removes the gap-fill rows. Re-running this file is idempotent.
--
-- Fill order for a missing (from, to, rate_type, day):
--   1. inverse of the opposite direction published the same day (1 / rate)
--   2. last published rate of the pair within the previous 7 days (carry forward)
--   3. nothing - the gap is reported by the last statement and DQ rule fx_rates_complete alerts
-- Both 1 and 2 are written with is_carried_forward = true (= not published by Finance for that day).
--
-- Parameters (hivevar):
--   start_dt : first calendar date to check, YYYY-MM-DD
--   end_dt   : last calendar date to check, YYYY-MM-DD (inclusive)
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar start_dt=2024-01-08 --hivevar end_dt=2024-01-15 \
--           -f sql/staging/stg_fx_rates_backfill.hql
--
-- Change history:
--   2020-01-21  RDE-503   JT   initial version (weekend carry forward with a self-join on rate_dt - 1..3)
--   2021-11-09  RDE-1411  JT   rewritten with LAST_VALUE(.., true) over a calendar spine, 7-day cap
--   2022-04-26  RDE-1590  AS   inverse-pair derivation, INSERT INTO so the Spark path can run it
--   2023-07-18  RDE-2010  PN   unfillable gap report as last statement
-- =====================================================================================================

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET hive.strict.checks.cartesian.product=false;
SET hive.auto.convert.join=true;
SET mapreduce.job.queuename=root.synthmart.etl;


WITH calendar AS (
    -- 10 extra days in front so a gap at start_dt can still carry from the previous banking day
    SELECT
        date_format(d.calendar_date, 'yyyy-MM-dd')                   AS rate_dt
    FROM synth_core.dim_date d
    WHERE d.calendar_date >= CAST(date_sub('${hivevar:start_dt}', 10) AS DATE)
      AND d.calendar_date <= CAST('${hivevar:end_dt}' AS DATE)
),

published AS (
    SELECT
        p.from_currency_cd,
        p.to_currency_cd,
        p.rate_type,
        p.rate,
        p.source_ts,
        p.rate_dt
    FROM (
        SELECT
            f.from_currency_cd, f.to_currency_cd, f.rate_type, f.rate, f.source_ts, f.rate_dt,
            ROW_NUMBER() OVER (
                PARTITION BY f.from_currency_cd, f.to_currency_cd, f.rate_type, f.rate_dt
                ORDER BY f.source_ts DESC, f.load_ts DESC
            )                                                        AS rn
        FROM synth_stage.stg_fx_rates f
        WHERE f.rate_dt >= date_format(date_sub('${hivevar:start_dt}', 10), 'yyyy-MM-dd')
          AND f.rate_dt <= '${hivevar:end_dt}'
          AND f.is_carried_forward = false
          AND f.rate > 0
    ) p
    WHERE p.rn = 1
),

inverted AS (
    -- the opposite leg published the same day, e.g. USD->CAD 1.3440 gives CAD->USD 0.74404762
    SELECT
        b.to_currency_cd                                             AS from_currency_cd,
        b.from_currency_cd                                           AS to_currency_cd,
        b.rate_type,
        CAST(1 / b.rate AS DECIMAL(18,8))                            AS rate,
        b.source_ts,
        b.rate_dt
    FROM published b
    WHERE b.from_currency_cd <> b.to_currency_cd
),

currency_pairs AS (
    SELECT DISTINCT a.from_currency_cd, a.to_currency_cd, a.rate_type FROM published a
    UNION
    SELECT DISTINCT i.from_currency_cd, i.to_currency_cd, i.rate_type FROM inverted i
),

spine AS (
    SELECT
        cp.from_currency_cd,
        cp.to_currency_cd,
        cp.rate_type,
        c.rate_dt
    FROM currency_pairs cp
    CROSS JOIN calendar c
),

resolved AS (
    SELECT
        s.from_currency_cd,
        s.to_currency_cd,
        s.rate_type,
        s.rate_dt,
        pb.rate                                                      AS published_rate,
        pb.source_ts                                                 AS published_source_ts,
        iv.rate                                                      AS inverse_rate,
        iv.source_ts                                                 AS inverse_source_ts,
        last_value(pb.rate, true) OVER (
            PARTITION BY s.from_currency_cd, s.to_currency_cd, s.rate_type
            ORDER BY s.rate_dt
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                                            AS carried_rate,
        last_value(pb.source_ts, true) OVER (
            PARTITION BY s.from_currency_cd, s.to_currency_cd, s.rate_type
            ORDER BY s.rate_dt
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                                            AS carried_source_ts,
        max(CASE WHEN pb.rate IS NOT NULL THEN s.rate_dt END) OVER (
            PARTITION BY s.from_currency_cd, s.to_currency_cd, s.rate_type
            ORDER BY s.rate_dt
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                                            AS last_published_dt
    FROM spine s
    LEFT OUTER JOIN published pb
      ON (pb.from_currency_cd = s.from_currency_cd
          AND pb.to_currency_cd = s.to_currency_cd
          AND pb.rate_type = s.rate_type
          AND pb.rate_dt = s.rate_dt)
    LEFT OUTER JOIN inverted iv
      ON (iv.from_currency_cd = s.from_currency_cd
          AND iv.to_currency_cd = s.to_currency_cd
          AND iv.rate_type = s.rate_type
          AND iv.rate_dt = s.rate_dt)
),

already_present AS (
    -- any row (published or gap-filled) means the day is covered
    SELECT DISTINCT e.from_currency_cd, e.to_currency_cd, e.rate_type, e.rate_dt
    FROM synth_stage.stg_fx_rates e
    WHERE e.rate_dt >= '${hivevar:start_dt}'
      AND e.rate_dt <= '${hivevar:end_dt}'
)

INSERT INTO TABLE synth_stage.stg_fx_rates PARTITION (rate_dt)
SELECT
    r.from_currency_cd,
    r.to_currency_cd,
    CASE WHEN r.inverse_rate IS NOT NULL THEN r.inverse_rate ELSE r.carried_rate END
                                                                     AS rate,
    r.rate_type,
    CASE WHEN r.inverse_rate IS NOT NULL THEN r.inverse_source_ts ELSE r.carried_source_ts END
                                                                     AS source_ts,
    true                                                             AS is_carried_forward,
    current_timestamp()                                              AS load_ts,
    r.rate_dt
FROM resolved r
LEFT OUTER JOIN already_present ap
  ON (ap.from_currency_cd = r.from_currency_cd
      AND ap.to_currency_cd = r.to_currency_cd
      AND ap.rate_type = r.rate_type
      AND ap.rate_dt = r.rate_dt)
WHERE ap.rate_dt IS NULL
  AND r.published_rate IS NULL
  AND r.rate_dt >= '${hivevar:start_dt}'
  AND r.rate_dt <= '${hivevar:end_dt}'
  AND (r.inverse_rate IS NOT NULL
       OR (r.carried_rate IS NOT NULL AND datediff(r.rate_dt, r.last_published_dt) <= 7));


-- -----------------------------------------------------------------------------------------------------
-- Coverage report for the window: one row per pair and day that is still not covered after the fill.
-- An empty result is the normal case. FxRatesJdbcExtractJob raises a WARN alert for any row.
-- -----------------------------------------------------------------------------------------------------
WITH pairs_seen AS (
    SELECT DISTINCT q.from_currency_cd, q.to_currency_cd, q.rate_type
    FROM synth_stage.stg_fx_rates q
    WHERE q.rate_dt >= date_format(date_sub('${hivevar:start_dt}', 10), 'yyyy-MM-dd')
      AND q.rate_dt <= '${hivevar:end_dt}'
),

days AS (
    SELECT date_format(d.calendar_date, 'yyyy-MM-dd') AS rate_dt, d.day_name, d.is_holiday, d.holiday_name
    FROM synth_core.dim_date d
    WHERE d.calendar_date >= CAST('${hivevar:start_dt}' AS DATE)
      AND d.calendar_date <= CAST('${hivevar:end_dt}' AS DATE)
),

covered AS (
    SELECT DISTINCT q.from_currency_cd, q.to_currency_cd, q.rate_type, q.rate_dt
    FROM synth_stage.stg_fx_rates q
    WHERE q.rate_dt >= '${hivevar:start_dt}'
      AND q.rate_dt <= '${hivevar:end_dt}'
)

SELECT
    ps.from_currency_cd,
    ps.to_currency_cd,
    ps.rate_type,
    dy.rate_dt,
    dy.day_name,
    dy.is_holiday,
    dy.holiday_name,
    'NO_RATE_WITHIN_7_DAYS'                                          AS gap_reason
FROM pairs_seen ps
CROSS JOIN days dy
LEFT OUTER JOIN covered cv
  ON (cv.from_currency_cd = ps.from_currency_cd
      AND cv.to_currency_cd = ps.to_currency_cd
      AND cv.rate_type = ps.rate_type
      AND cv.rate_dt = dy.rate_dt)
WHERE cv.rate_dt IS NULL
ORDER BY ps.from_currency_cd, ps.to_currency_cd, dy.rate_dt;
