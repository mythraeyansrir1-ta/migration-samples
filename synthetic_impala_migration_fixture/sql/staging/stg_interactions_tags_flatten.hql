-- Flatten interaction tags (ARRAY<STRING>) to one row per tag.
-- LATERAL VIEW OUTER keeps interactions with no tags.
-- Variables: ${hivevar:run_date}

SELECT i.event_date,
       i.channel,
       COALESCE(t.tag, '(none)')        AS tag,
       COUNT(*)                         AS interactions,
       AVG(i.sentiment_score)           AS avg_sentiment,
       PERCENTILE_APPROX(CAST(i.duration_seconds AS DOUBLE), 0.9) AS p90_duration_seconds
FROM synth_stage.interactions_stg i
LATERAL VIEW OUTER EXPLODE(i.tags) t AS tag
WHERE i.event_date = '${hivevar:run_date}'
GROUP BY i.event_date, i.channel, COALESCE(t.tag, '(none)');
