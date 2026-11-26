-- Hive views. Run: beeline -u "${BEELINE_URL}" -f sql/views/views.hql

CREATE VIEW IF NOT EXISTS synth_core.v_open_accounts AS
SELECT a.acct_key, a.acct_no, a.cust_no, a.product_cd, a.opened_on, a.limit_amt, a.ccy
FROM synth_core.d_account a
WHERE a.is_current = true
  AND a.acct_status = 'OPEN';

CREATE VIEW IF NOT EXISTS synth_features.v_latest_profile AS
SELECT p.cust_key, p.vendor_score, p.tenure_mths, p.risk_flags, p.feature_map, p.asof_dt
FROM synth_features.ft_customer_profile p
JOIN (SELECT MAX(asof_dt) AS max_dt FROM synth_features.ft_customer_profile) m
  ON p.asof_dt = m.max_dt;
