-- Latest bureau score per customer across delivered batches, with the
-- number of delinquency flags. Variables: ${hivevar:min_batch_id}

SELECT customer_id,
       bureau_score,
       score_band,
       inquiry_count_6m,
       SIZE(delinquency_flags)                         AS delinquency_flag_count,
       ARRAY_CONTAINS(delinquency_flags, 'DPD90')      AS has_dpd90_flag,
       report_date,
       batch_id
FROM (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.customer_id
                              ORDER BY b.report_date DESC, b.batch_id DESC) AS rn
    FROM synth_stage.bureau_scores_stg b
    WHERE b.batch_id >= '${hivevar:min_batch_id}'
) latest
WHERE rn = 1;
