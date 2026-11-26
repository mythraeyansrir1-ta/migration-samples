-- View synth_core.vw_customer_current
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/views/core_vw_customer_current.hql

CREATE VIEW IF NOT EXISTS synth_core.vw_customer_current AS
SELECT c.customer_sk,
       c.customer_id,
       c.full_name,
       c.segment,
       c.address.region AS region,
       c.email_masked
FROM synth_core.dim_customer c
WHERE c.is_current = true;
