CREATE VIEW SYNTH_MART.v_customer_status_6 AS
SELECT c.customer_id, c.status, a.account_id, a.amount,
       CASE WHEN a.amount > 11000 THEN 'PRIORITY' ELSE 'STANDARD' END tier
FROM SYNTH_CORE.dim_customer c
LEFT JOIN SYNTH_CORE.fact_balance a ON c.customer_id=a.customer_id
WHERE c.status <> 'CLOSED';
