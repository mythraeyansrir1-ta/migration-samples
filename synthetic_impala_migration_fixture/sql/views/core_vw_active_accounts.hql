-- View synth_core.vw_active_accounts
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/views/core_vw_active_accounts.hql

CREATE VIEW IF NOT EXISTS synth_core.vw_active_accounts AS
SELECT a.account_sk,
       a.account_id,
       a.customer_id,
       a.product_code,
       a.branch_code,
       a.open_date,
       a.credit_limit,
       a.currency_code
FROM synth_core.dim_account a
WHERE a.is_current = true
  AND a.status = 'ACTIVE';
