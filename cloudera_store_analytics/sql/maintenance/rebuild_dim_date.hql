-- =====================================================================================================================
-- sql/maintenance/rebuild_dim_date.hql
--
-- Rebuilds synth_core.dim_date in Hive for a date range. Legacy duplicate of DimDateBuildJob
-- (engineering/core/dim_date_builder.py), kept for disaster recovery and for environments bootstrapped before the
-- Spark job existed. The Python builder is the primary writer and the reference for the calendar rules.
--
-- Parameters (beeline --hivevar NAME=VALUE):
--   start_dt      first calendar date to generate, YYYY-MM-DD (production uses 2015-01-01)
--   end_dt        last calendar date to generate (inclusive), YYYY-MM-DD (production uses 2030-12-31)
--
--   beeline -u <hs2-jdbc-url> --hivevar start_dt=2015-01-01 --hivevar end_dt=2030-12-31 -f rebuild_dim_date.hql
--
-- The table is overwritten completely, run DimDateBuildJob afterwards when holiday flags matter: this script only
-- knows the 2019 holiday list, the SynthMart events added to features/holiday_calendar.py later (Founders Day,
-- Harvest Day) are not reproduced here, and season_cd uses plain calendar seasons.
--
-- How it works (Hive 2.1, no calendar table, no non-equi joins):
--   - space(n) returns n blanks, split on blank gives n + 1 empty strings, posexplode numbers them 0 .. n, so
--     start_dt + pos covers start_dt .. end_dt inclusive with n = datediff(end_dt, start_dt)
--   - day numbers use 1900-01-07, a Sunday: pmod(datediff(d, '1900-01-07'), 7) is 0 on Sundays
--   - fiscal year N starts on the Sunday closest to February 1 of year N: go back to the previous Sunday when
--     February 1 is a Sunday to Wednesday, forward to the next Sunday when it is a Thursday to Saturday
--   - a date before the start of the fiscal year of its calendar year belongs to the previous fiscal year, so
--     the starts of calendar year - 1, year and year + 1 are computed for every date and the right pair is picked
--   - periods follow 4-5-4 weeks per quarter, period 12 takes the 53rd week in 53 week years
-- Check after a run: 2024-01-15 must be FY2023, period 12, fiscal week 51, FY2023P12 ending 2024-02-03.
--
-- Change history
--   2019-06-10  JDO  RDE-188   first version (calendar columns only)
--   2019-07-22  JDO  RDE-236   4-5-4 fiscal calendar, 53 week years
--   2019-11-25  AKT  RDE-404   holiday list for the Black Friday reporting
--   2020-11-09  JDO  RDE-948   replaced by DimDateBuildJob, kept as DR path
--   2021-01-25  DZE  RDE-1015  CDH 6.3: external table, date_sub results cast to DATE (Hive 2.1 return types)
--   2021-02-01  DZE  RDE-1019  DIV results cast to INT, date_add rejects BIGINT day counts on Hive 2.1
-- =====================================================================================================================

SET hive.execution.engine=mr;
SET mapreduce.job.queuename=root.synthmart.etl;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;

INSERT OVERWRITE TABLE synth_core.dim_date
SELECT
    CAST(date_format(c.calendar_date, 'yyyyMMdd') AS INT) AS date_sk,
    c.calendar_date AS calendar_date,
    c.day_of_week AS day_of_week,
    date_format(c.calendar_date, 'EEEE') AS day_name,
    c.day_of_week IN (1, 7) AS is_weekend,
    CAST(date_sub(c.calendar_date, c.day_of_week - 1) AS DATE) AS week_start_date,
    CAST(trunc(c.calendar_date, 'MM') AS DATE) AS month_start_date,
    c.fiscal_year AS fiscal_year,
    CAST((c.fiscal_period - 1) DIV 3 AS INT) + 1 AS fiscal_quarter,
    c.fiscal_period AS fiscal_period,
    c.fiscal_week AS fiscal_week,
    concat('FY', CAST(c.fiscal_year AS STRING), 'P', lpad(CAST(c.fiscal_period AS STRING), 2, '0')) AS fiscal_period_id,
    CAST(date_add(c.fy_start, (c.period_first_week - 1) * 7) AS DATE) AS fiscal_period_start_date,
    CAST(date_add(c.fy_start, (c.period_first_week - 1 + c.period_weeks) * 7 - 1) AS DATE) AS fiscal_period_end_date,
    c.calendar_date = CAST(date_add(c.fy_start, (c.period_first_week - 1 + c.period_weeks) * 7 - 1) AS DATE) AS is_fiscal_period_end,
    c.holiday_name AS holiday_name,
    c.holiday_name IS NOT NULL AS is_holiday,
    CASE
        WHEN month(c.calendar_date) IN (12, 1, 2) THEN 'WINTER'
        WHEN month(c.calendar_date) IN (3, 4, 5) THEN 'SPRING'
        WHEN month(c.calendar_date) IN (6, 7, 8) THEN 'SUMMER'
        ELSE 'FALL'
    END AS season_cd,
    CAST(date_sub(c.calendar_date, 364) AS DATE) AS same_day_ly_date,
    current_timestamp AS load_ts
FROM (
    -- period boundaries and the 2019 holiday list
    SELECT
        p.*,
        CASE p.fiscal_period
            WHEN 1 THEN 1
            WHEN 2 THEN 5
            WHEN 3 THEN 10
            WHEN 4 THEN 14
            WHEN 5 THEN 18
            WHEN 6 THEN 23
            WHEN 7 THEN 27
            WHEN 8 THEN 31
            WHEN 9 THEN 36
            WHEN 10 THEN 40
            WHEN 11 THEN 44
            ELSE 49
        END AS period_first_week,
        CASE
            WHEN p.fiscal_period = 12 THEN p.weeks_in_year - 48
            WHEN p.fiscal_period IN (2, 5, 8, 11) THEN 5
            ELSE 4
        END AS period_weeks,
        CASE
            WHEN date_format(p.calendar_date, 'MM-dd') = '01-01' THEN 'New Year Day'
            WHEN month(p.calendar_date) = 5 AND p.day_of_week = 2 AND day(p.calendar_date) >= 25 THEN 'Memorial Day'
            WHEN date_format(p.calendar_date, 'MM-dd') = '07-04' THEN 'Independence Day'
            WHEN month(p.calendar_date) = 9 AND p.day_of_week = 2 AND day(p.calendar_date) <= 7 THEN 'Labor Day'
            WHEN month(p.calendar_date) = 11 AND p.day_of_week = 5 AND day(p.calendar_date) BETWEEN 22 AND 28 THEN 'Thanksgiving'
            WHEN month(p.calendar_date) = 11 AND p.day_of_week = 6 AND day(p.calendar_date) BETWEEN 23 AND 29 THEN 'Black Friday'
            WHEN date_format(p.calendar_date, 'MM-dd') = '12-24' THEN 'Christmas Eve'
            WHEN date_format(p.calendar_date, 'MM-dd') = '12-25' THEN 'Christmas Day'
            WHEN date_format(p.calendar_date, 'MM-dd') = '12-31' THEN 'New Year Eve'
        END AS holiday_name
    FROM (
        -- fiscal week and period
        SELECT
            w.*,
            CASE
                WHEN w.fiscal_week <= 4 THEN 1
                WHEN w.fiscal_week <= 9 THEN 2
                WHEN w.fiscal_week <= 13 THEN 3
                WHEN w.fiscal_week <= 17 THEN 4
                WHEN w.fiscal_week <= 22 THEN 5
                WHEN w.fiscal_week <= 26 THEN 6
                WHEN w.fiscal_week <= 30 THEN 7
                WHEN w.fiscal_week <= 35 THEN 8
                WHEN w.fiscal_week <= 39 THEN 9
                WHEN w.fiscal_week <= 43 THEN 10
                WHEN w.fiscal_week <= 48 THEN 11
                ELSE 12
            END AS fiscal_period
        FROM (
            SELECT
                f.calendar_date,
                f.day_of_week,
                f.fiscal_year,
                f.fy_start,
                CAST(datediff(f.calendar_date, f.fy_start) DIV 7 AS INT) + 1 AS fiscal_week,
                CAST(datediff(f.next_fy_start, f.fy_start) DIV 7 AS INT) AS weeks_in_year
            FROM (
                -- pick the fiscal year the date belongs to
                SELECT
                    s.calendar_date,
                    s.day_of_week,
                    IF(s.calendar_date >= s.cy_start, s.cal_year, s.cal_year - 1) AS fiscal_year,
                    IF(s.calendar_date >= s.cy_start, s.cy_start, s.py_start) AS fy_start,
                    IF(s.calendar_date >= s.cy_start, s.ny_start, s.cy_start) AS next_fy_start
                FROM (
                    -- Sunday closest to February 1 of the previous, current and next calendar year
                    SELECT
                        b.calendar_date,
                        b.day_of_week,
                        b.cal_year,
                        CAST(IF(b.dow_py <= 3, date_sub(b.feb1_py, b.dow_py), date_add(b.feb1_py, 7 - b.dow_py)) AS DATE) AS py_start,
                        CAST(IF(b.dow_cy <= 3, date_sub(b.feb1_cy, b.dow_cy), date_add(b.feb1_cy, 7 - b.dow_cy)) AS DATE) AS cy_start,
                        CAST(IF(b.dow_ny <= 3, date_sub(b.feb1_ny, b.dow_ny), date_add(b.feb1_ny, 7 - b.dow_ny)) AS DATE) AS ny_start
                    FROM (
                        SELECT
                            a.calendar_date,
                            a.day_of_week,
                            a.cal_year,
                            a.feb1_py,
                            a.feb1_cy,
                            a.feb1_ny,
                            pmod(datediff(a.feb1_py, '1900-01-07'), 7) AS dow_py,
                            pmod(datediff(a.feb1_cy, '1900-01-07'), 7) AS dow_cy,
                            pmod(datediff(a.feb1_ny, '1900-01-07'), 7) AS dow_ny
                        FROM (
                            SELECT
                                g.calendar_date,
                                pmod(datediff(g.calendar_date, '1900-01-07'), 7) + 1 AS day_of_week,
                                year(g.calendar_date) AS cal_year,
                                concat(CAST(year(g.calendar_date) - 1 AS STRING), '-02-01') AS feb1_py,
                                concat(CAST(year(g.calendar_date) AS STRING), '-02-01') AS feb1_cy,
                                concat(CAST(year(g.calendar_date) + 1 AS STRING), '-02-01') AS feb1_ny
                            FROM (
                                -- one row per date between start_dt and end_dt
                                SELECT CAST(date_add('${hivevar:start_dt}', d.pos) AS DATE) AS calendar_date
                                FROM (SELECT 1 AS seed) one_row
                                LATERAL VIEW posexplode(split(space(datediff('${hivevar:end_dt}', '${hivevar:start_dt}')), ' ')) d AS pos, filler
                            ) g
                        ) a
                    ) b
                ) s
            ) f
        ) w
    ) p
) c;

-- spot checks for the run log, compare with the Check line in the header
SELECT date_sk, fiscal_year, fiscal_period, fiscal_week, fiscal_period_id, fiscal_period_end_date
FROM synth_core.dim_date
WHERE calendar_date IN (CAST('2023-01-29' AS DATE), CAST('2024-01-15' AS DATE), CAST('2024-02-03' AS DATE), CAST('2024-02-04' AS DATE));
