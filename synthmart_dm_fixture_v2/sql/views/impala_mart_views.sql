-- Impala view for the RM dashboard: one row per customer with score, top recommendation and insight count.
-- Run: impala-shell -i impala-dev.synthcorp.invalid -f sql/views/impala_mart_views.sql
-- Fully synthetic.

CREATE VIEW IF NOT EXISTS SYNTH_MART.v_rm_customer_overview AS
WITH latest_scores AS (
    SELECT cust_id, score, score_decile, score_band, run_date
    FROM SYNTH_MART.mart_attrition_scores
    WHERE run_date = (SELECT max(run_date) FROM SYNTH_MART.mart_attrition_scores)
),
top_nbs AS (
    SELECT cust_id, a_user_id, product_family AS top_product, propensity
    FROM SYNTH_MART.mart_nbs_recommendations
    WHERE rec_rank = 1
      AND run_date = (SELECT max(run_date) FROM SYNTH_MART.mart_nbs_recommendations)
),
insight_cnt AS (
    SELECT cust_id, count(*) AS insight_cnt, min(priority) AS top_priority
    FROM SYNTH_MART.mart_insights_feed
    WHERE business_date = (SELECT max(business_date) FROM SYNTH_MART.mart_insights_feed)
    GROUP BY cust_id
)
SELECT s.cust_id,
       n.a_user_id,
       s.score,
       s.score_decile,
       s.score_band,
       n.top_product,
       n.propensity,
       coalesce(i.insight_cnt, 0) AS insight_cnt,
       i.top_priority,
       s.run_date
FROM latest_scores s
LEFT JOIN top_nbs n ON n.cust_id = s.cust_id
LEFT JOIN insight_cnt i ON i.cust_id = s.cust_id;
