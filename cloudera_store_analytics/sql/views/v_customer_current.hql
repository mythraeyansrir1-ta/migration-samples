-- =====================================================================================================================
-- sql/views/v_customer_current.hql
--
-- Current, not deleted version of every customer in dim_customer (SCD2). One row per customer_ref.
-- is_deleted was added in 2021 (RDE-1316) and reads NULL in files written before, hence the COALESCE.
--
-- Readers: features/customer_rfm.py, features/customer_behavior.py, features/customer_ltv_history.py,
--          scoring/churn_scoring.py, analytics/customer_360_builder.py, analytics/cohort_analysis.py,
--          sql/marts/mart_customer_360.hql
--
-- Change history
--   2020-03-09  JDO  RDE-570   first version with the move of dim_customer to SCD2
--   2021-08-09  JDO  RDE-1316  deleted customers filtered out
--   2022-11-28  KMB  RDE-1970  contact_channels exposed for the CRM extract
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_core.v_customer_current;

CREATE VIEW synth_core.v_customer_current (
    customer_sk                 COMMENT 'Surrogate key of the current customer version',
    customer_ref                COMMENT 'CRM customer reference, business key',
    loyalty_id                  COMMENT 'SynthRewards member id',
    first_name                  COMMENT 'Given name (PII, restricted)',
    last_name                   COMMENT 'Family name (PII, restricted)',
    email_hash                  COMMENT 'Salted SHA-256 of the e-mail address',
    email_domain                COMMENT 'Domain part of the e-mail address',
    phone_hash                  COMMENT 'Salted SHA-256 of the normalised phone number',
    birth_year                  COMMENT 'Year of birth, null when unknown',
    age_band                    COMMENT 'Age band: 18-24 to 65+ or UNKNOWN',
    gender_cd                   COMMENT 'Self declared gender: F, M, X or U',
    address                     COMMENT 'Home address of the current version',
    enrollment_date             COMMENT 'SynthRewards enrollment date',
    loyalty_tier                COMMENT 'Current loyalty tier',
    marketing_opt_in            COMMENT 'Current marketing consent',
    preferred_store_id          COMMENT 'Home store chosen by the member',
    contact_channels            COMMENT 'Channels the customer can be contacted on',
    scd_hash                    COMMENT 'Hash of the tracked attributes',
    effective_start_ts          COMMENT 'Start of validity of the current version',
    effective_end_ts            COMMENT 'End of validity, 9999-12-31 23:59:59',
    is_current                  COMMENT 'Always true in this view',
    is_deleted                  COMMENT 'Always false in this view',
    load_ts                     COMMENT 'Time the dimension row was written'
)
COMMENT 'Current and not deleted customer versions from dim_customer, one row per customer'
AS
SELECT
    c.customer_sk,
    c.customer_ref,
    c.loyalty_id,
    c.first_name,
    c.last_name,
    c.email_hash,
    c.email_domain,
    c.phone_hash,
    c.birth_year,
    c.age_band,
    c.gender_cd,
    c.address,
    c.enrollment_date,
    c.loyalty_tier,
    c.marketing_opt_in,
    c.preferred_store_id,
    c.contact_channels,
    c.scd_hash,
    c.effective_start_ts,
    c.effective_end_ts,
    c.is_current,
    COALESCE(c.is_deleted, false) AS is_deleted,
    c.load_ts
FROM synth_core.dim_customer c
WHERE c.is_current = true
  AND COALESCE(c.is_deleted, false) = false;
