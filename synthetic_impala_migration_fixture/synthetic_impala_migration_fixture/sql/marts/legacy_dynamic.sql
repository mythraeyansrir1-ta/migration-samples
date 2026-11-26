-- Dynamic partition example documented as migration risk.
INSERT OVERWRITE TABLE SYNTH_MART.daily_transaction_summary PARTITION (load_date='${RUN_DATE}')
SELECT customer_id, count(*) AS txn_count, sum(amount) AS total
FROM SYNTH_CORE.fact_transaction GROUP BY customer_id;
