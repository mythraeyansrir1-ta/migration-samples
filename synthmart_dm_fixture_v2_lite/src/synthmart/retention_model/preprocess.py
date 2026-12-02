import os, sys, time
import datetime
import logging

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import *

from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.utils import get_oracle_reader, to_lowercase_cols, changecase, monthsix, txn_months

logging.basicConfig(level=logging.INFO)

# Creating variables
KUDU_MASTERS = "kudu-m1.synthcorp.invalid:7051,kudu-m2.synthcorp.invalid:7051,kudu-m3.synthcorp.invalid:7051"
KUDU_SNAPSHOT_TABLE = "impala::synth_core.customer_monthly_snapshot"
HOME_PATH = "/home/workbench"

# the two very large sources of the retention model
#   synth_feat.deposit_txn          ~48 billion rows, ~1 TB compressed, partitioned by txn_month (yyyyMM)
#   synth_core.account_fact_profit  ~31 billion rows (every account, every month-end, ~30 amount columns)
# everything else read here is dimension / reference sized (tens of millions of rows at most)

TRANS_CHANNELS = ["ach", "zelle", "wire", "atm"]
TRANS_KINDS = ["credit", "debit"]

# fee columns of account_fact_profit that make up fee_1..fee_6
FEE_COLS = ["deposit_fee_amount", "overdraft_fee_amount", "nsf_fee_amount", "service_charge_amount"]

SNAPSHOT_FLAGS = ["priority_bnk_ind", "wlth_mgmt_ind", "vcc_active_ind", "quality_checking_ind", "mob_active_ind",
                  "olb_active_ind", "bill_pay_active_ind", "direct_deposit_ind", "od_protection_ind",
                  "single_svc_ind", "priority_banking_bus_ind", "rdc_active_ind"]


class preprocess:
    """One method per source read. Every read is a spark.sql f-string against the Hive metastore, except the
    Oracle twin of the customer master (JDBC) and the monthly snapshot (Kudu)."""

    def __init__(self, spark=None):

        if spark is None:
            spark = SparkSession.builder.getOrCreate()
        self.spark = spark
        self.instance = spark_model_config()
        self.data_mart_name = self.instance.data_mart_name

        # per-instance cache of the population tables (customer / customer_account / account are read by
        # several builders for the same date)
        self._cache = {}

        # self.ignore_rcif = ("0000000000000", "2222222222222")
        self.ignore_keys = ("0000000000000", "2222222222222")

        self.logger = logging.getLogger(__name__)

    def _cached(self, key):
        # the same frame is joined back to the population (customer_attribute, customer_revenue); toDF gives fresh
        # column ids, otherwise Spark fails the join with "Column ... are ambiguous" (self join)
        df = self._cache[key]
        return df.toDF(*df.columns)

    # ------------------------------------------------------------------------------------------------------
    # population (sibling dimension tables of the two facts)
    # ------------------------------------------------------------------------------------------------------
    def customer(self, var):
        """Reads synth_core.customer.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: customers with a first account opened at least 180 days before var
        """
        key = "customer_" + str(var)
        if key in self._cache:
            return self._cached(key)

        df = self.spark.sql(f"""
            select cust_key,
                   cust_seq,
                   cust_name,
                   to_date(close_dt) as close_dt,
                   web_banking_nbr,
                   household_id,
                   cust_type,
                   tax_id,
                   cust_id,
                   to_date(first_acct_open_dt) as first_acct_open_dt,
                   priority_banking_bus_ind,
                   cust_tiebreaker,
                   to_date(create_business_dt) as create_business_dt
            from synth_core.customer
            where cust_key not in {self.ignore_keys}
            and to_date(first_acct_open_dt) <= date_sub(to_date('{var}'), 180)
        """)

        self._cache[key] = df
        return df

    # old version (before the 180 day tenure rule and before the ignore list moved to __init__)
    # def customer(self, var):
    #     df = self.spark.sql(f"""
    #         select cust_key, cust_seq, cust_name, close_dt, web_banking_nbr, household_id, cust_type,
    #                tax_id, cust_id, first_acct_open_dt, priority_banking_bus_ind, cust_tiebreaker,
    #                create_business_dt
    #         from synth_core.customer
    #         where cust_key not in ('0000000000000', '2222222222222')
    #         and first_acct_open_dt <= '{var}'
    #     """)
    #     return df

    def customer_account(self):
        """Reads the customer to account bridge (account holders only)."""
        key = "customer_account"
        if key in self._cache:
            return self._cached(key)

        df = self.spark.sql(f"""
            select cust_key,
                   cust_seq,
                   ar_id,
                   acct_holder_ind,
                   prim_cust_ind
            from synth_core.customer_account
            where cust_key not in {self.ignore_keys}
            and acct_holder_ind == 'Y'
        """)

        self._cache[key] = df
        return df

    def account(self):

        key = "account"
        if key in self._cache:
            return self._cached(key)

        df = self.spark.sql("""
            select ar_id,
                   to_date(close_dt) as close_dt,
                   closed_ind,
                   product_cd,
                   business_segment_cd,
                   to_date(open_dt) as open_dt
            from synth_core.account
        """)

        self._cache[key] = df
        return df

    def product(self):

        key = "product"
        if key in self._cache:
            return self._cached(key)

        # small table, broadcast joined in features.cust_account
        df = self.spark.sql("""
            select product_cd,
                   core_product_class_desc,
                   current_product_ind
            from synth_core.product_hier
        """)

        self._cache[key] = df
        return df

    def customer_oracle(self, var):
        """Oracle twin of customer(var) (config.yml use_oracle_population : True).

        Returns:
            DataFrame (upper case column names; features.cust_account lowercases them)
        """
        query = f"""( SELECT CUST_KEY,
                         CUST_SEQ,
                         CUST_NAME,
                         TRUNC(CLOSE_DT) AS CLOSE_DT,
                         WEB_BANKING_NBR,
                         HOUSEHOLD_ID,
                         CUST_TYPE,
                         TAX_ID,
                         CUST_ID,
                         TRUNC(FIRST_ACCT_OPEN_DT) AS FIRST_ACCT_OPEN_DT,
                         PRIORITY_BANKING_BUS_IND,
                         CUST_TIEBREAKER,
                         TRUNC(CREATE_BUSINESS_DT) AS CREATE_BUSINESS_DT
                  FROM SYNTH_ORA.CUSTOMER
                  WHERE CUST_KEY NOT IN ('0000000000000', '2222222222222')
                  AND TRUNC(FIRST_ACCT_OPEN_DT) <= TO_DATE('{var}','YYYY-MM-DD') - 180 ) alias_q"""

        reader = get_oracle_reader(self.spark)
        df = reader.option("dbtable", query).load()
        return df

    # ------------------------------------------------------------------------------------------------------
    # mainframe reference snapshots: customer -> bridge -> account, the only way from cust_key to the
    # (encrypted) account id that deposit_txn is keyed on
    # ------------------------------------------------------------------------------------------------------
    def customer_retail_ref(self, d1):
        """Retail customer reference snapshot renamed to the common names.

        Args:
            d1 (str): ods_business_dt of ref_retail_cust_h

        Returns:
            DataFrame: tax_id, cust_number, unq_id_in_src_sys, alpha, accum, tiebrkr, business_dt
        """
        df = self.spark.sql(f"""
            select rr_tax_id as tax_id,
                   trim(rr_cust_no) as cust_number,
                   unq_id_in_src_sys,
                   rr_alpha as alpha,
                   rr_accum as accum,
                   rr_tiebrkr as tiebrkr,
                   ods_business_dt as business_dt
            from synth_raw_ref.ref_retail_cust_h
            where ods_business_dt = '{d1}'
        """)

        return df

    def acct_bridge_ref(self, d2):

        # relationship numbers 28, 51, 63, 71, 80 are trustee / custodial links, not owners
        df = self.spark.sql(f"""
            select unq_id_in_src_sys,
                   rb_prodcode,
                   rb_acct,
                   rb_prim_flag,
                   rb_rel_nbr,
                   rb_alpha,
                   rb_accum,
                   rb_tiebrkr
            from synth_raw_ref.ref_acct_bridge_h
            where ods_business_dt == '{d2}'
            and rb_rel_nbr not in ('28','51','63','71','80')
        """)

        return df

    def acct_ref(self, d3, var):

        # ar_unq_id_in_src_sys is encrypted here (decrypted in features.cust_account_no, distinct ids only)
        df = self.spark.sql(f"""
            select ra_acct,
                   ra_prodcode,
                   ar_unq_id_in_src_sys,
                   ods_business_dt
            from synth_raw_ref.ref_acct_h
            where ods_business_dt == '{d3}'
            and (ra_dt_closed is null or to_date(ra_dt_closed) > '{var}')
            and ra_type == 'B'
        """)

        return df

    # ------------------------------------------------------------------------------------------------------
    # BIG SOURCE 1: synth_feat.deposit_txn (~48 billion rows)
    # ------------------------------------------------------------------------------------------------------
    def deposit_trans_full_range(self, tw_mon, df1):
        """All six months of deposit transactions in ONE scan.

        deposit_txn is the largest table the model reads (~48 billion rows, ~1 TB), so instead of six scans
        (one per month, the old builder) every row is bucketed into its month with a CASE expression and summed
        once. The account list is pushed into the scan through the _acct_ids view (left semi join).
        Typical run: 3-4 hours on 50 vcpu, most of it in the shuffle of the group by.

        Args:
            tw_mon (list): the 12 month boundaries from monthsix (index 0 = first day of the oldest month)
            df1 (DataFrame): account level population (cust_key, ar_unq_id_in_src_sys, ra_prodcode)

        Returns:
            DataFrame: unq_id_in_src_sys, _period (0 = oldest month ... 5 = most recent), 12 sums
        """
        t0 = time.time()

        # distinct ids only; the view is re-registered on every call
        df1.select("ar_unq_id_in_src_sys").distinct().createOrReplaceTempView("_acct_ids")

        case_parts = []
        for i, (s, e) in enumerate([(0, 1), (2, 3), (4, 5), (6, 7), (8, 9), (10, 11)]):
            case_parts.append(
                f"WHEN ods_trdatetime >= '{tw_mon[s]}' AND ods_trdatetime < date_add('{tw_mon[e]}',1) THEN {i}")
        case_expr = "CASE " + " ".join(case_parts) + " END"

        sums = []
        for ch in TRANS_CHANNELS:
            for kind in TRANS_KINDS:
                sums.append("sum(" + ch + "_" + kind + ") as " + ch + "_" + kind)

        # TODO: deposit_txn is partitioned by txn_month; add it to the where clause so the scan is pruned
        # months = ", ".join(["'" + m + "'" for m in txn_months(tw_mon)])   # and txn_month in ({months})
        query = f"""
            select /*+ BROADCAST(_acct_ids) */ unq_id_in_src_sys,
                   {case_expr} as _period,
                   sum(ods_tramt) as ods_tramt,
                   sum(ods_trcnt) as ods_trcnt,
                   sum(card_purchase_debit + pin_purchase_debit) as card_pin_debit,
                   sum(card_credit) as card_credit,
                   {", ".join(sums)}
            from synth_feat.deposit_txn
            where ods_trdatetime >= '{tw_mon[0]}'
            and ods_trdatetime < date_add('{tw_mon[11]}',1)
            and unq_id_in_src_sys IN (select ar_unq_id_in_src_sys from _acct_ids)
            group by unq_id_in_src_sys, {case_expr}
        """
        print(query)
        df = self.spark.sql(query)

        self.logger.info("deposit_trans_full_range query built in %s", time.time() - t0)

        return df

    # old per-month version: six scans of deposit_txn (one per call), ~14 hours for a scoring run
    # def deposit_trans(self, start, end, df1):
    #     df1.select("ar_unq_id_in_src_sys").distinct().createOrReplaceTempView("_acct_ids")
    #     df = self.spark.sql(f"""
    #         select unq_id_in_src_sys, sum(ods_tramt) as ods_tramt, sum(ods_trcnt) as ods_trcnt
    #         from synth_feat.deposit_txn
    #         where ods_trdatetime >= '{start}' and ods_trdatetime < date_add('{end}', 1)
    #         and unq_id_in_src_sys in (select ar_unq_id_in_src_sys from _acct_ids)
    #         group by unq_id_in_src_sys
    #     """)
    #     return df

    # ------------------------------------------------------------------------------------------------------
    # BIG SOURCE 2: synth_core.account_fact_profit (~31 billion rows)
    # ------------------------------------------------------------------------------------------------------
    def account_profit_revenue(self, dates, ar_ids=None):
        """Month-end revenue, net interest income and fees per account for the given dates.

        account_fact_profit holds ~31 billion rows (every account, every month-end, ~30 amount columns) and is
        not partitioned, so the date list goes into the where clause (parquet row-group pruning on
        business_date) and only seven columns are selected. When ar_ids is given the population accounts are
        pushed in as a semi join (_ar_ids view); without it the whole month-end slice is read (~1.4 bn rows
        per date).

        Args:
            dates (list): month-end dates (the 6 back months for scoring)
            ar_ids (DataFrame): optional, frame with an ar_id column

        Returns:
            DataFrame: ar_id, business_date, revenue_amount, net_interest_income_amount, fee_amount
        """
        date_list = ", ".join(["'" + str(d) + "'" for d in dates])
        fee_expr = " + ".join(["coalesce(" + c + ", 0)" for c in FEE_COLS])

        semi = ""
        if ar_ids is not None:
            ar_ids.select("ar_id").distinct().createOrReplaceTempView("_ar_ids")
            semi = "and ar_id in (select ar_id from _ar_ids)"

        df = self.spark.sql(f"""
            select ar_id,
                   to_date(business_date) as business_date,
                   revenue_amount,
                   net_interest_income_amount,
                   {fee_expr} as fee_amount
            from synth_core.account_fact_profit
            where to_date(business_date) in ({date_list})
            {semi}
        """)

        return df

    # ------------------------------------------------------------------------------------------------------
    # monthly snapshot (Kudu)
    # ------------------------------------------------------------------------------------------------------
    def customer_snapshot(self, var):
        """Customer monthly snapshot from Kudu for the last day of the month before last.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: 12 flag columns, cust_type, lifestyle_segment, value_segment, income, orig_cust_key,
                       orig_cust_seq, cust_tiebreaker
        """
        tw_mon = list(monthsix(var, "none").keys())
        print(tw_mon[9])

        df = self.spark.read.format("org.apache.kudu.spark.kudu") \
            .option("kudu.master", KUDU_MASTERS) \
            .option("kudu.table", KUDU_SNAPSHOT_TABLE) \
            .load()

        # business_dt is a timestamp string in Kudu ("yyyy-MM-dd 00:00:00.0")
        df = df.filter(F.col("business_dt") == str(tw_mon[9]) + " 00:00:00.0")

        cols = SNAPSHOT_FLAGS + ["cust_type", "lifestyle_segment", "value_segment", "income", "orig_cust_key",
                                 "orig_cust_seq", "cust_tiebreaker"]
        df = df.select(cols)

        return df


if __name__ == "__main__":
    p = preprocess()
    p.customer("2025-07-31").show(5)
